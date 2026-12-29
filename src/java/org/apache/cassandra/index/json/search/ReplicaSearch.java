/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.RepairedDataInfo;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.SingletonUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.Closeable;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Future;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * A replica's part of a sorted query: walks the entries of its index and judges each by its own row.
 */
final class ReplicaSearch
{
    /** Of a ranked search, for one place among those of the node, each with {@link SearchLimit#BYTES_OF_AN_OPEN_LIST}. */
    private static final int LISTS_OF_A_PLACE = 1000;
    /** To begin the search for the nearest vectors in a partition, which looks at each sstable. */
    private static final int STEPS_OF_A_PARTITION = 10_000;
    /** A batch ends with the hit that passes this size, as documents can be large. */
    static final long MAX_BATCH_BYTES = DatabaseDescriptor.getInternodeMaxMessageSizeInBytes() / 128;

    private ReplicaSearch()
    {
    }

    /**
     * @return the index of a command, if this node can answer with it
     */
    static AbstractJsonIndex index(PartitionRangeReadCommand command)
    {
        if (command.indexQueryPlan() == null)
            throw new IndexNotAvailableException(command.metadata());
        Keyspace.openAndGetStore(command.metadata()).indexManager.checkQueryability(command.indexQueryPlan());
        return (AbstractJsonIndex) command.indexQueryPlan().getFirst();
    }

    /**
     * @param coordinator this node or another
     */
    static Future<ReplicaAnswer<SearchBatch>> searchRanked(SearchRequest request, InetAddressAndPort coordinator, long createdAtNanos, long expiresAtNanos)
    {
        int places = places(request);
        boolean hasOtherWords = request.rankedText != null && request.rankedText.best() != null;
        PageLimit work;
        if (hasOtherWords)
            work = PageLimit.ofOtherWords(expiresAtNanos, request.usedSteps, places * LISTS_OF_A_PLACE);
        else if (request.rankedText != null && (request.fewRows != NarrowSearch.NOT_FEW || request.rankedText.isOfAllStartedWords()))
            work = PageLimit.ofStartedWords(expiresAtNanos, request.usedSteps, places * LISTS_OF_A_PLACE);
        else
            work = new PageLimit(expiresAtNanos, request.usedSteps);
        MonitoredSearch monitored = new MonitoredSearch(request.command::name, "hits", true, work, coordinator, createdAtNanos);
        boolean isLocal = coordinator.equals(FBUtilities.getBroadcastAddressAndPort());
        Future<ReplicaAnswer<SearchBatch>> search = NodeSearches.instance.submitRanked(coordinator, request.page, work, places, () -> answer(request, work, isLocal));
        search.addListener(monitored::end);
        return search;
    }

    /**
     * @return the places that a ranked search takes: one for each 1,000 lists that it opens
     */
    @VisibleForTesting
    static int places(SearchRequest request)
    {
        RankedText ranked = request.rankedText;
        // without the index the search fails when it begins, as it does with weights of another one
        if (ranked == null || request.command.indexQueryPlan() == null)
            return 1;
        SortOrder sort = AbstractJsonIndex.expression(request.command).query().sort();
        if (sort == null || sort.search() == null)
            return 1;
        // most of the words that may match before the rows of the filter are read never do, and with more lists than it may open a search reads one after the other
        if (request.fewRows != NarrowSearch.NOT_FEW && ranked.best() == null)
            return 1;
        long found = ranked.maxFoundTerms(sort.search());
        // this node can have more words than the ones that have counted
        if (ranked.best() != null)
            found = Math.min(PageLimit.maxOtherWords(), request.foundWords == SearchRequest.UNKNOWN_WORDS ? Long.MAX_VALUE : 2 * request.foundWords);
        return Math.max(1, (ranked.maxLists(found) + LISTS_OF_A_PLACE - 1) / LISTS_OF_A_PLACE);
    }

    static ReplicaAnswer<SearchBatch> searchByPath(SearchRequest request, InetAddressAndPort coordinator, long createdAtNanos, long expiresAtNanos)
    {
        PageLimit work = new PageLimit(expiresAtNanos, request.usedSteps);
        MonitoredSearch monitored = new MonitoredSearch(request.command::name, "hits", true, work, coordinator, createdAtNanos);
        return NodeSearches.instance.run(coordinator, request.page, work, () -> monitored.run(() -> answer(request, work, coordinator.equals(FBUtilities.getBroadcastAddressAndPort()))));
    }

    private static ReplicaAnswer<SearchBatch> answer(SearchRequest request, PageLimit work, boolean isLocal)
    {
        return ReplicaAnswer.of(() -> search(request, work, isLocal), request.command.isTrackingWarnings(), new SearchBatch(Collections.emptyList(), true, request.usedSteps));
    }

    /**
     * @return the read that a search is for the metrics and limits of the table
     */
    private static ReadCommand localRead(SearchRequest request)
    {
        PartitionRangeReadCommand command = request.command;
        if (!NamedPartitions.areNamed(request.ranges))
            return command;
        DecoratedKey key = NamedPartitions.key(request.ranges.get(0));
        return trackingAs(command, SinglePartitionReadCommand.create(command.metadata(), command.nowInSec(), key, command.columnFilter(), command.clusteringIndexFilter(key)));
    }

    private static SinglePartitionReadCommand trackingAs(ReadCommand command, SinglePartitionReadCommand read)
    {
        if (command.isTrackingWarnings())
            read.trackWarnings();
        return read;
    }

    private static SearchBatch search(SearchRequest request, PageLimit work, boolean isLocal)
    {
        long started = nanoTime();
        AbstractJsonIndex index = index(request.command);
        try
        {
            SearchBatch batch = search(index, request, work, isLocal);
            work.countRowsFound(batch.hits.size());
            return batch;
        }
        finally
        {
            index.onSearchEnd(work.counts(started));
        }
    }

    private static SearchBatch search(AbstractJsonIndex index, SearchRequest request, PageLimit work, boolean isLocal)
    {
        PartitionRangeReadCommand command = request.command;
        JsonExpression expression = AbstractJsonIndex.expression(command);
        if (request.rankedText != null)
            expression = expression.withRankedText(request.rankedText);
        boolean hasAllRows = request.maxRowBytes == SearchRequest.ALL_ROWS;
        List<SearchBatch.Hit> hits = new ArrayList<>();
        Set<RowKey> hitKeys = new HashSet<>();
        long bytes = 0;
        boolean areRowsOver = false;
        int rejected = 0;
        int limit = command.limits().count();
        // the entries are of a moment before any row is read, so a row that moves meanwhile was at the place of its entry
        try (CountedRows counted = new CountedRows(localRead(request));
             SortedEntries entries = entries(index, expression, request, work);
             EntryRows rows = new EntryRows(command, expression, entries, hitKeys, work))
        {
            while (rows.next(hasAllRows ? wanted(limit, hits.size(), bytes) : limit - hits.size()))
            {
                SortedEntries.Entry entry = rows.entry;
                RowKey key = entry.place.key;
                // it can have been asked for before the hit was known
                if (hitKeys.contains(key))
                    continue;

                ImmutableBTreePartition partition = rows.partition;
                // A narrow filter charges the words of each row even when the lists find it first.
                if (!rows.matches(request.fewRows == NarrowSearch.NOT_FEW))
                {
                    entries.rejected(entry, partition.partitionLevelDeletion(), rows.row);
                    rejected++;
                    continue;
                }

                hitKeys.add(key);
                counted.countHit(partition);
                boolean isWanted = hasAllRows || !areRowsOver && request.wantsRow(key);
                long size = isWanted ? rows.row.dataSize() : 0;
                areRowsOver |= !hasAllRows && bytes + size > request.maxRowBytes;
                boolean hasRow = isWanted && !areRowsOver;
                ReadResponse data = hasRow ? response(partition, rows.read, isLocal, hasAllRows) : null;
                ByteBuffer digest = hasRow && !request.needsDigests ? null
                                    : ReadResponse.createDigestResponse(new SingletonUnfilteredPartitionIterator(partition.unfilteredIterator()), rows.read).digest(rows.read);
                hits.add(new SearchBatch.Hit(entry.place, digest, data));
                bytes += hasRow ? size : 0;
                if (hits.size() == limit || hasAllRows && bytes >= MAX_BATCH_BYTES)
                {
                    Tracing.trace("Found {} hits, rejected {} entries", hits.size(), rejected);
                    return new SearchBatch(hits, false, work.usedSteps(), isLocal ? bytes : 0);
                }
            }
        }
        catch (IOException e)
        {
            throw new FSReadError("Failed to read index " + index.getIndexMetadata().name, e);
        }
        Tracing.trace("Found the last {} hits, rejected {} entries", hits.size(), rejected);
        return new SearchBatch(hits, true, work.usedSteps(), isLocal ? bytes : 0);
    }

    private static SortedEntries entries(AbstractJsonIndex index, JsonExpression expression, SearchRequest request, PageLimit work) throws IOException
    {
        NarrowSearch narrow = new NarrowSearch(index, request.command, expression, work);
        int limit = request.command.limits().count();
        if (expression.query().sort().vector() != null)
        {
            SortedEntries few = narrow.nearestOfFewRows(request.ranges, request.after, limit);
            if (few != null)
                return few;
            if (request.ranges.size() == 1 || !NamedPartitions.areNamed(request.ranges))
                return index.vectorEntries(request.command, request.ranges, request.after, work);
            return new NearestInPartitions(request.ranges, request.after, limit, NodeSearches.instance, (partition, after) -> {
                work.spend(STEPS_OF_A_PARTITION);
                return index.vectorEntries(request.command, Collections.singletonList(partition), after, request.ranges.size(), work);
            });
        }
        List<AbstractBounds<PartitionPosition>> ranges = NamedPartitions.ofFilter(expression, request.command.metadata().partitioner, request.ranges);
        if (ranges.isEmpty())
            return SortedEntries.of(Collections.emptyIterator());
        boolean isFiltered = request.fewRows != NarrowSearch.NOT_FEW;
        int fewRows = isFiltered ? request.fewRows : narrow.fewRowsOfPartitions(request.ranges);
        if (fewRows != NarrowSearch.NOT_FEW)
            return narrow.entries(fewRows, ranges, request.after, limit, isFiltered);
        return index.sortedEntries(expression, ranges, request.after, limit, work);
    }

    static ReplicaAnswer<RowsBatch> rows(RowsRequest request, InetAddressAndPort coordinator, long createdAtNanos, long expiresAtNanos)
    {
        PageLimit work = new PageLimit(expiresAtNanos, request.usedSteps);
        MonitoredSearch monitored = new MonitoredSearch(() -> "SELECT * FROM " + request.table + " WHERE ...", "rows", true, work, coordinator, createdAtNanos);
        boolean isLocal = coordinator.equals(FBUtilities.getBroadcastAddressAndPort());
        return NodeSearches.instance.run(coordinator, request.page, work, () -> monitored.run(() -> ReplicaAnswer.of(() -> rows(request, work, isLocal), request.isTrackingWarnings(),
                                                                                                                                 new RowsBatch(Collections.emptyList(), request.usedSteps))));
    }

    private static RowsBatch rows(RowsRequest request, PageLimit work, boolean isLocal)
    {
        List<ReadResponse> rows = new ArrayList<>(request.keys.size());
        int found = 0;
        long bytes = 0;
        TableMetadata table = request.table;
        Iterator<RowKey> keys = request.keys.iterator();
        RowReads.Source source = () -> {
            if (!keys.hasNext())
                return null;
            work.readRows(1);
            return request.read(keys.next());
        };
        try (CountedRows counted = new CountedRows(request.read(request.keys.get(0)));
             RowReads.Rows reads = RowReads.instance.rows(table.id, source, ReplicaSearch::read, work::isOver))
        {
            for (RowKey key : request.keys)
            {
                if (bytes >= MAX_BATCH_BYTES)
                    break;
                ImmutableBTreePartition partition = reads.next(wanted(request.keys.size(), rows.size(), bytes));
                counted.count(partition);
                Row row = partition.getRow(key.clustering(table.comparator));
                bytes += row == null ? 0 : row.dataSize();
                found += row == null ? 0 : 1;
                rows.add(response(partition, reads.command(), isLocal, false));
            }
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        work.countRowsFound(found);
        return new RowsBatch(rows, work.usedSteps());
    }

    /**
     * @param bytes of the rows that were found
     * @return how many more a batch probably takes until it has as many as it can or is too large
     */
    private static int wanted(int limit, int found, long bytes)
    {
        int missing = limit - found;
        return bytes == 0 ? missing : (int) Math.min(missing, 1 + Math.max(0, MAX_BATCH_BYTES - bytes) * found / bytes);
    }

    /**
     * @return the command that reads the row of a key as the hits have it
     */
    static SinglePartitionReadCommand readByKey(PartitionRangeReadCommand command, RowKey key)
    {
        // the digest of the row doesn't depend on others
        return trackingAs(command, SinglePartitionReadCommand.create(command.metadata(), command.nowInSec(), key.partitionKey, command.columnFilter(), key.filter(command.metadata().comparator)));
    }

    /**
     * Reads a row that a request looks at. In the metrics and limits of the table are only its {@link CountedRows}.
     */
    static ImmutableBTreePartition read(SinglePartitionReadCommand read)
    {
        try (ReadExecutionController controller = read.executionController();
             UnfilteredRowIterator partition = UnfilteredPartitionIterators.getOnlyElement(read.executePartLocally(controller), read))
        {
            return ImmutableBTreePartition.create(partition);
        }
    }

    private static ReadResponse response(ImmutableBTreePartition partition, SinglePartitionReadCommand read, boolean isLocal, boolean onlyReplica)
    {
        SingletonUnfilteredPartitionIterator data = new SingletonUnfilteredPartitionIterator(partition.unfilteredIterator());
        return isLocal ? read.createLocalObjectResponse(data, RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO, onlyReplica)
                       : ReadResponse.createDataResponse(data, read, RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO);
    }

    /**
     * The entries of a search with their rows, which are read together when that takes long. Entries of one row that follow
     * each other have one read.
     */
    private static final class EntryRows implements RowReads.Source, Closeable
    {
        private static final class Asked
        {
            private final SortedEntries.Entry entry;
            private final SinglePartitionReadCommand read;

            private Asked(SortedEntries.Entry entry, @Nullable SinglePartitionReadCommand read)
            {
                this.entry = entry;
                this.read = read;
            }
        }

        private final PartitionRangeReadCommand command;
        private final JsonExpression expression;
        private final SortedEntries entries;
        private final Set<RowKey> hitKeys;
        private final PageLimit work;
        private final RowReads.Rows rows;
        private final Queue<Asked> asked = new ArrayDeque<>();
        /** Of the last entry that was asked for. */
        @Nullable
        private RowKey lastKey;
        /** Of the next entry with a read, when there are others before it. */
        @Nullable
        private ImmutableBTreePartition nextPartition;
        private SortedEntries.Entry entry;
        private ImmutableBTreePartition partition;
        private SinglePartitionReadCommand read;
        private Row row;
        private boolean evaluated;
        private SortedPlace place;
        private int steps;

        private boolean matches(boolean usePlace)
        {
            if (row == null)
                return false;
            if (evaluated)
                work.spendOnRows(steps);
            else
            {
                if (usePlace && expression.matches(entry, row, command.nowInSec()))
                    return true;
                steps = 0;
                place = expression.place(entry.place.key, row, command.nowInSec(), count -> steps = count);
                evaluated = true;
                work.spendOnRows(steps);
            }
            return entry.place.equals(place);
        }

        /**
         * @param hitKeys of the rows that the search has already. Their entries are left out if that is known in time
         */
        private EntryRows(PartitionRangeReadCommand command, JsonExpression expression, SortedEntries entries, Set<RowKey> hitKeys, PageLimit work)
        {
            this.command = command;
            this.expression = expression;
            this.entries = entries;
            this.hitKeys = hitKeys;
            this.work = work;
            this.rows = RowReads.instance.rows(command.metadata().id, this, ReplicaSearch::read, work::isOver);
        }

        @Override
        public SinglePartitionReadCommand next() throws IOException
        {
            SortedEntries.Entry next;
            while ((next = entries.next()) != null)
            {
                RowKey key = next.place.key;
                if (hitKeys.contains(key))
                    continue;
                // the index doesn't know the conditions on the key
                if (!expression.mayMatch(key.partitionKey))
                {
                    work.spendOnRows(SearchSteps.ROW_TESTED);
                    continue;
                }
                work.spendOnRows(SearchSteps.ROW_READ);
                SinglePartitionReadCommand read = key.equals(lastKey) ? null : readByKey(command, key);
                lastKey = key;
                asked.add(new Asked(next, read));
                if (read != null)
                {
                    work.countRowsRead(1);
                    return read;
                }
            }
            return null;
        }

        /**
         * @param wanted how many hits are missing
         * @return whether there is another entry
         */
        private boolean next(int wanted) throws IOException
        {
            if (nextPartition == null && (asked.isEmpty() || asked.peek().read != null))
                nextPartition = rows.next(wanted);
            Asked next = asked.poll();
            if (next == null)
                return false;
            entry = next.entry;
            if (next.read != null)
            {
                partition = nextPartition;
                nextPartition = null;
                read = next.read;
                row = partition.getRow(entry.place.key.clustering(command.metadata().comparator));
                evaluated = false;
            }
            return true;
        }

        @Override
        public void close()
        {
            rows.close();
        }
    }
}
