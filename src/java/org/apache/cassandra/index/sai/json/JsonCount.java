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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.ToLongFunction;
import javax.annotation.Nullable;

import org.agrona.collections.IntArrayList;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.RowPurger;
import org.apache.cassandra.index.json.query.ArrayWays;
import org.apache.cassandra.index.sai.disk.json.PatternMatches;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.lucene.util.BitSet;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.query.Filter;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.search.RefusedSearchException;
import org.apache.cassandra.index.json.search.SearchCounts;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.json.search.StatisticsRound;
import org.apache.cassandra.index.json.search.UnorderedRows;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.RowSet;
import org.apache.cassandra.index.sai.disk.json.RowTests;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.json.JsonIndexView.Segment;
import org.apache.cassandra.index.sai.json.JsonIndexView.Shard;
import org.apache.cassandra.index.sai.json.JsonIndexView.Source;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/** Counts each matching document either in one list search or in one read of its key. */
final class JsonCount extends StorageAttachedIndexQueryPlan.IndexCount
{
    /** Of a key that is held for a read, without its own bytes. */
    static final int BYTES_OF_A_KEY = 200;
    private final JsonIndexGroup group;
    private final TableMetadata table;
    private final PartitionRangeReadCommand command;
    private final JsonExpression expression;
    @Nullable
    private final ReadExecutionController local;
    private final List<AbstractBounds<PartitionPosition>> ranges;
    @Nullable
    private final PageLimit supplied;
    /** That a search has open, which counts for the metrics, {@code null} for one of its own. */
    @Nullable
    private final JsonIndexView given;
    /** Gets the rows that match, {@code null} if nobody needs them. */
    @Nullable
    private final MarkedMatches marked;
    private final int[] batch = new int[1024];
    private OptionalLong result = OptionalLong.empty();
    private int read;
    private boolean noCandidates;
    /** Of the keys of {@link #countMerged}, and what is counted for them ahead. */
    private long bytesOfKeys;
    private long bytesHeld;

    private JsonCount(JsonIndexGroup group, TableMetadata table, PartitionRangeReadCommand command, JsonExpression expression,
                      @Nullable ReadExecutionController local, List<AbstractBounds<PartitionPosition>> ranges, @Nullable PageLimit supplied, @Nullable JsonIndexView given,
                      @Nullable MarkedMatches marked)
    {
        this.group = group;
        this.table = table;
        this.command = command;
        this.expression = expression;
        this.local = local;
        this.ranges = ranges;
        this.supplied = supplied;
        this.given = given;
        this.marked = marked;
    }

    static OptionalLong tryCount(JsonIndexGroup group, PartitionRangeReadCommand command, JsonExpression expression,
                                 @Nullable ReadExecutionController local, @Nullable ConsistencyLevel consistency, Dispatcher.RequestTime requestTime,
                                 ToLongFunction<PartitionRangeReadCommand> read)
    {
        // A prepared statement can outlive a change to the table options.
        TableMetadata table = group.cfs.metadata();
        String reason = reasonToRead(group, table, command, expression);
        if (reason != null)
            return readInstead(group, reason);
        if (consistency != null && consistency != ConsistencyLevel.ONE && consistency != ConsistencyLevel.LOCAL_ONE && consistency != ConsistencyLevel.NODE_LOCAL)
            return readInstead(group, "the consistency level needs ordinary reads");
        // The pager still needs the original command if the view cannot be counted.
        PartitionRangeReadCommand copy = command.copy();
        if (consistency == ConsistencyLevel.ONE || consistency == ConsistencyLevel.LOCAL_ONE)
        {
            if (DatabaseDescriptor.getPartitionDenylistEnabled() || StorageProxy.queryTracker() != QueryInfoTracker.NOOP)
                return readInstead(group, "the range read needs denylist checks or tracking");
            StorageProxy.checkRangeReadGates(command);
            return StatisticsRound.count(copy, consistency, requestTime, read);
        }
        JsonCount count = new JsonCount(group, table, copy, expression, local, List.of(command.dataRange().keyRange()), null, null, null);
        StorageAttachedIndexQueryPlan.runCount(count, group.cfs, null, copy, consistency, requestTime);
        return count.result;
    }

    static OptionalLong countRanges(JsonIndexGroup group, PartitionRangeReadCommand command, JsonExpression expression,
                                    List<AbstractBounds<PartitionPosition>> ranges, PageLimit work)
    {
        return countRanges(group, command, expression, ranges, work, null, null);
    }

    /**
     * @param given the view of a search of the same ranges, {@code null} for a new one
     * @param marked gets the rows that match if there is a number, {@code null} if nobody needs them. None of them may be in several sources
     */
    static OptionalLong countRanges(JsonIndexGroup group, PartitionRangeReadCommand command, JsonExpression expression,
                                    List<AbstractBounds<PartitionPosition>> ranges, PageLimit work, @Nullable JsonIndexView given,
                                    @Nullable MarkedMatches marked)
    {
        TableMetadata table = group.cfs.metadata();
        String reason = reasonToRead(group, table, command, expression);
        if (reason != null)
            return readInstead(group, reason);
        JsonCount count = new JsonCount(group, table, command, expression, null, ranges, work, given, marked);
        StorageAttachedIndexQueryPlan.runCount(count, group.cfs, null, command, null, Dispatcher.RequestTime.forImmediateExecution());
        return count.result;
    }

    @Nullable
    private static String reasonToRead(JsonIndexGroup group, TableMetadata table, PartitionRangeReadCommand command, JsonExpression expression)
    {
        if (!CassandraRelevantProperties.JSON_INDEX_COUNT_FROM_LISTS.getBoolean())
            return "index counts are disabled";
        RowFilter.FilterElement filter = command.rowFilter().root;
        if (filter.isDisjunction() || !filter.children().isEmpty() || filter.expressions().size() != 1 ||
            expression.isOrdered() || expression.query().usesId() || !command.limits().isUnlimited() ||
            command.dataRange().isPaging() || !command.dataRange().isUnrestricted(table))
            return "the query has other restrictions, ordering or limits";
        if (table.comparator.size() != 0 || table.hasStaticColumns() || table.rowPurger() != RowPurger.PURGE_EMPTY_ROWS)
            return "the table has clustering columns, static columns or strict liveness";
        if (!group.index.documents().areMerged() && table.getDroppedColumn(group.index.column().name.bytes) != null)
            return "the indexed column was dropped";
        return null;
    }

    /**
     * Only the documents of whole rows have the times when something of them expires.
     */
    @Nullable
    private String reasonToRead(JsonIndexView view)
    {
        return !group.index.documents().areMerged() && view.canHaveExpired(command.nowInSec()) ? "some data can have expired" : view.reasonToRead();
    }

    private static OptionalLong readInstead(JsonIndexGroup group, String reason)
    {
        Tracing.trace("Counting JSON documents by reading rows because {}", reason);
        group.onCount(false);
        return OptionalLong.empty();
    }

    @Override
    protected boolean isComplete()
    {
        return result.isPresent();
    }

    /**
     * As {@link JsonIndexGroup#viewForComparison} tests it, which would wait.
     */
    private boolean canCompareMemtables(JsonIndexView view)
    {
        return group.cfs.getTracker().getView().liveMemtables.size() <= 1 && view.canCompareMemtables();
    }

    private boolean isQueryable()
    {
        return group.cfs.metadata() == table &&
               group.cfs.indexManager.getIndex(group.index.getIndexMetadata()) == group.index && group.cfs.indexManager.isIndexQueryable(group.index);
    }

    @Override
    protected void run(QueryContext context) throws IOException
    {
        long start = nanoTime();
        int sstables = 0;
        boolean failed = false;
        PageLimit limit = supplied == null ? PageLimit.ofSteps(command) : supplied;
        try (ReadExecutionController created = local == null ? command.executionController() : null)
        {
            SearchLimit work = limit.withCheck(context::checkpoint);
            List<SegmentCondition> cut = new ArrayList<>();
            Filter filter = expression.query().filter();
            boolean areMerged = group.index.documents().areMerged();
            // the documents of the view tell the ways through arrays
            boolean needsView = !areMerged && ArrayWays.areIn(filter);
            FilterConditions conditions = needsView ? null : new FilterConditions(areMerged ? group.index.withWays(filter, null, work) : filter, group.index.patternPaths(),
                                                                                  areMerged ? group.index : null, work, cut);
            if (!needsView && !(areMerged ? conditions.canBeCounted() : conditions.isExact()))
            {
                readInstead(group, "the lists cannot decide the filter");
                return;
            }
            if (!isQueryable())
            {
                readInstead(group, "the index is not queryable");
                return;
            }
            // The number of hits is not known before the view. Leave almost all the time for a read.
            long wait = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.NANOSECONDS) / 200;
            JsonIndexView opened;
            try
            {
                opened = given == null ? group.viewForComparison(ranges, true, work, wait) : canCompareMemtables(given) ? given : null;
            }
            catch (IllegalStateException | IndexNotAvailableException e)
            {
                readInstead(group, "the index view is unavailable");
                return;
            }
            try (JsonIndexView own = given == null ? opened : null)
            {
                JsonIndexView view = opened;
                if (view == null)
                {
                    readInstead(group, "a memtable switch is waiting for writes");
                    return;
                }
                sstables = view.segments().size();
                work.countSSTables(sstables);
                String reason = reasonToRead(view);
                if (reason != null)
                {
                    readInstead(group, reason);
                    return;
                }
                if (needsView)
                {
                    conditions = new FilterConditions(group.index.withWays(filter, view, work), group.index.patternPaths(), null, work, cut);
                    if (!conditions.isExact())
                    {
                        readInstead(group, "the lists cannot decide the filter");
                        return;
                    }
                }
                if (areMerged && hasAny(view, cut, work))
                {
                    readInstead(group, "the lists alone cannot decide the filter");
                    return;
                }
                List<SegmentCondition> wanted = FilterConditions.orAnyDocument(conditions.conditions);
                // otherwise the search has used them
                if (given == null)
                    conditions.use();
                ComparedRows compared = areMerged ? null : compare(view, wanted, cut.isEmpty(), work, limit);
                long count = 0;
                if (areMerged)
                    count = countMerged(view, wanted, local == null ? created : local, work, limit);
                else if (compared != null)
                {
                    ComparedRows.RowsToRead excluded = exclusions(view, compared, cut, work);
                    count = count(view, wanted, excluded, local == null ? created : local, work);
                }
                else if (!noCandidates)
                    return;
                if (count < 0 || !(areMerged ? conditions.canBeCounted() : conditions.isExact()))
                {
                    readInstead(group, areMerged ? "too many rows would have to be read, or a condition was left to them" : "a condition was left to the documents");
                    return;
                }
                if (!isQueryable() || reasonToRead(view) != null)
                {
                    readInstead(group, "the index or the memtable changed during the count");
                    return;
                }
                work.spend(0);
                result = OptionalLong.of(count);
                group.onCount(true);
                Tracing.trace("Counted {} JSON documents from lists and {} row reads", count, read);
            }
        }
        catch (RefusedSearchException e)
        {
            readInstead(group, "the index count reached a search limit");
        }
        catch (Throwable t)
        {
            failed = true;
            throw t;
        }
        finally
        {
            if (given != null)
                Tracing.trace("The count took {} steps", limit.stepsOfSearch());
            else if (failed || result.isPresent() || command.isAborted())
                group.index.onSearchEnd(new SearchCounts(nanoTime() - start, sstables, read, result.orElse(0), limit.stepsOfSearch(), command.isAborted()));
            else
                group.onCountGivenUp(limit.stepsOfSearch());
        }
    }

    /**
     * @return whether a row, or a part of one, matches one of the conditions
     */
    private boolean hasAny(JsonIndexView view, List<SegmentCondition> conditions, SearchLimit work) throws IOException
    {
        if (conditions.isEmpty())
            return false;
        List<SegmentCondition> any = List.of(conditions.size() == 1 ? conditions.get(0) : SegmentCondition.union(conditions));
        for (Segment segment : view.segments())
        {
            int[] runs = segment.rowsIn(group.cfs, work);
            if (runs.length == 0)
                continue;
            try (RowSearch search = RowSearch.open(segment.reader, segment, any, runs, true, work))
            {
                if (search.nextMatches(batch) > 0)
                    return true;
            }
        }
        for (int i = 0; i < view.shards().size(); i++)
        {
            if (view.shards().get(i).end > 0 && !view.searchedShard(i).rows(any, true, work).isEmpty())
                return true;
        }
        return false;
    }

    /** A warm count needs no estimate. Otherwise begin with a few lookups and spend up to half the estimated read cost. */
    @Nullable
    private ComparedRows compare(JsonIndexView view, List<SegmentCondition> filter, boolean noCutKeys, SearchLimit work, PageLimit limit) throws IOException
    {
        long first = SearchSteps.ROW_READ + (long) view.segments().size() * SearchSteps.LOOKUP_IN_ORDER;
        first = Math.min(first, limit.remainingSteps() / 2);
        VersionPairs.Budget budget = new VersionPairs.Budget(work, first, false);
        ComparedRows compared = view.compare(budget);
        if (compared == null && (budget.end > 0 || budget.busy))
        {
            long rows = 0;
            for (Segment segment : view.segments())
            {
                double estimate = RowTests.estimate(segment.reader, segment, filter, segment.rowsIn(group.cfs, work), work);
                rows += (long) Math.ceil(estimate) + segment.segment.notWhole.length;
            }
            for (int i = 0; i < view.shards().size(); i++)
            {
                Shard shard = view.shards().get(i);
                if (shard.end > 0)
                    rows += view.searchedShard(i).rows(filter, true, work).size() + shard.notWhole.length;
            }
            // Every segment and shard is empty for this filter. Reconciliation can only remove hits.
            if (rows == 0 && noCutKeys)
            {
                noCandidates = true;
                return null;
            }
            long left = Math.min(rows * SearchSteps.ROW_READ / 2 - first, limit.remainingSteps() / 2);
            if (left > 0)
            {
                budget = new VersionPairs.Budget(work, left);
                compared = view.compare(budget);
            }
        }
        if (compared == null)
        {
            if (budget.busy)
                readInstead(group, "another search is comparing the versions");
            else if (budget.end > 0)
            {
                Tracing.trace("Compared up to row {} of {} in the current pair of JSON segments", budget.next, budget.end);
                readInstead(group, "the comparison reached its share of the read budget");
            }
            else
                readInstead(group, "the versions of the rows cannot be compared");
        }
        return compared;
    }

    private ComparedRows.RowsToRead exclusions(JsonIndexView view, ComparedRows compared, List<SegmentCondition> cut, SearchLimit work) throws IOException
    {
        Map<Source, IntArrayList> extra = new IdentityHashMap<>();
        if (!cut.isEmpty())
        {
            List<SegmentCondition> doubtful = List.of(cut.size() == 1 ? cut.get(0) : SegmentCondition.union(cut));
            scan(view, doubtful, null, (source, row) -> {
                IntArrayList rows = extra.computeIfAbsent(source, ignored -> new IntArrayList());
                if ((rows.size() & 1023) == 0)
                    work.hold(extra, source, 12L * (rows.size() + 1024));
                rows.addInt(row);
            }, work);
        }
        ComparedRows.RowsToRead excluded = compared.forMatches(source -> {
            int[] partial = source instanceof Segment ? ((Segment) source).segment.notWhole : ((Shard) source).notWhole;
            IntArrayList rows = extra.get(source);
            if (rows == null)
                return partial;
            for (int row : partial)
                rows.addInt(row);
            return rows.toIntArray();
        }, work);
        work.release(extra);
        view.spendOnKeyPages(work);
        return excluded;
    }

    long count(JsonIndexView view, List<SegmentCondition> filter, ComparedRows.RowsToRead excluded, ReadExecutionController controller,
               SearchLimit work) throws IOException
    {
        long found = scan(view, filter, excluded, null, work);
        if (found < 0)
            return found;
        view.spendOnKeyPages(work);
        return found + countMatching(excluded.keys(), controller, work);
    }

    /**
     * Counts the rows that one source has all of from the lists, and reads the others that may match. Those of which something that the filter asks for can have
     * expired are read, too.
     *
     * @return -1 if more divided rows can match than can be read, or if a condition was left to the documents
     */
    private long countMerged(JsonIndexView view, List<SegmentCondition> filter, ReadExecutionController controller, SearchLimit work, PageLimit limit) throws IOException
    {
        TreeSet<RowKey> keys = new TreeSet<>();
        List<SegmentCondition> wanted = new ArrayList<>(filter);
        long found = 0;
        List<SegmentCondition> conditions = expression.query().filter().kind() == Filter.Kind.EVERY_DOCUMENT ? Collections.emptyList() : filter;
        boolean canChangeInMemory = view.canHaveExpiredInMemory(command.nowInSec());
        boolean canHaveExpired = canChangeInMemory || view.canHaveExpiredOnDisk(command.nowInSec());
        if (view.dividedRows() != null)
        {
            DividedRows divided = new DividedRows(view, canHaveExpired ? orExpired(conditions, work) : conditions, Collections.emptyList(), null, 0, work);
            if (!divided.isEmpty())
            {
                long nowInSec = canHaveExpired ? command.nowInSec() : DividedRows.NOTHING_EXPIRES;
                long most = limit.remainingSteps() / SearchSteps.ROW_READ;
                found = divided.count(conditions, columns(), nowInSec, most, (source, row) -> add(view, source, row, keys, work, limit));
                if (found < 0)
                    return -1;
                wanted.add(divided.notCandidates());
            }
        }
        // what the index has of these can match or not
        for (Segment segment : view.segments())
        {
            int[] runs = segment.segment.notWhole.length == 0 ? new int[0] : segment.rowsIn(group.cfs, work);
            for (int row : segment.segment.notWhole)
            {
                if (isIn(runs, row))
                    add(view, segment, row, keys, work, limit);
            }
        }
        for (Shard shard : view.shards())
        {
            if (!view.canHaveRowsIn(shard.documents.bounds))
                continue;
            shard.documents.waitForMarks();
            for (int row : shard.notWhole())
            {
                if (shard.isLast(row))
                    add(view, shard, row, keys, work, limit);
            }
        }

        List<SegmentCondition> lasting = wanted;
        List<SegmentCondition> changing = Collections.emptyList();
        if (canHaveExpired)
        {
            SegmentCondition canChange = canChange(conditions, work);
            lasting = new ArrayList<>(wanted);
            lasting.add(SegmentCondition.not(canChange));
            changing = orExpired(wanted, work);
            changing.add(canChange);
            changing.add(SegmentCondition.not(SegmentCondition.isGone(command.nowInSec(), true, work)));
        }

        view.askForEdges(work);
        List<SegmentReader> readers = new ArrayList<>(view.segments().size());
        List<int[]> runsCounted = new ArrayList<>(view.segments().size());
        for (Segment segment : view.segments())
        {
            readers.add(segment.reader);
            runsCounted.add(segment.rowsIn(group.cfs, work));
        }
        PatternMatches.findInAll(readers, runsCounted, wanted, work);
        for (Segment segment : view.segments())
        {
            int[] runs = segment.rowsIn(group.cfs, work);
            if (runs.length == 0)
                continue;
            // they are read
            int[] notWhole = segment.segment.notWhole;
            boolean canChange = JsonIndexView.canHaveExpired(segment, command.nowInSec());
            found += RowSearch.count(segment.reader, canChange ? lasting : wanted, runs, notWhole, row -> add(view, segment, row, keys, work, limit), marked, work);
            if (!canBeCounted(wanted))
                return -1;
            if (canChange)
                addChanging(view, segment, changing, runs, keys, work, limit);
        }
        for (int i = 0; i < view.shards().size(); i++)
        {
            Shard shard = view.shards().get(i);
            if (shard.end == 0 || !view.canHaveRowsIn(shard.documents.bounds))
                continue;
            RowSet matches = view.searchedShard(i).rows(canChangeInMemory ? lasting : wanted, true, work);
            if (!canBeCounted(wanted))
                return -1;
            RowSet others = canChangeInMemory ? view.searchedShard(i).rows(changing, true, work) : RowSet.empty();
            if (marked != null)
                marked.add(view.searchedShard(i), matches, others);
            RowIterator toRead = others.iterator();
            for (int row = toRead.next(); row != RowIterator.END; row = toRead.next())
            {
                if (shard.isLast(row))
                    add(view, shard, row, keys, work, limit);
            }
            RowIterator rows = matches.iterator();
            boolean isExact = isExact(wanted);
            // a row whose only cells are deletions has a document, but isn't there
            RowSet withoutValue = view.searchedShard(i).rows(List.of(SegmentCondition.hasNoValue()), true, work);
            for (int row = rows.next(); row != RowIterator.END; row = rows.next())
            {
                work.spend(SearchSteps.ROW_TESTED);
                if (!view.isInRanges(shard.documents.key(row)) || !shard.isLast(row))
                    continue;
                if (isExact && !withoutValue.contains(row))
                    found++;
                else
                    add(view, shard, row, keys, work, limit);
            }
        }
        view.spendOnKeyPages(work);
        return found + countMatching(keys.iterator(), controller, work);
    }

    /**
     * @param conditions of the filter
     * @return that something of the columns of the conditions can have expired, or all of the row
     */
    private SegmentCondition canChange(List<SegmentCondition> conditions, SearchLimit work)
    {
        Set<String> columns = new HashSet<>();
        for (SegmentCondition condition : conditions)
        {
            Set<String> ofCondition = condition.columns(group.index.textPaths());
            columns.addAll(ofCondition == null ? columns() : ofCondition);
        }
        // what is left of a row after its marker has expired can have been in a column that was dropped
        columns.remove(group.index.documents().pathOfMarker());
        if (!table.droppedColumns.isEmpty())
        {
            columns.addAll(columns());
            columns.add(group.index.documents().pathOfMarker());
        }
        return SegmentCondition.canHaveExpired(columns, command.nowInSec(), work);
    }

    private List<SegmentCondition> orExpired(List<SegmentCondition> conditions, SearchLimit work)
    {
        List<SegmentCondition> others = new ArrayList<>(conditions);
        others.replaceAll(condition -> condition.orExpired(group.index.textPaths(), command.nowInSec(), work));
        return others;
    }

    private void addChanging(JsonIndexView view, Segment segment, List<SegmentCondition> changing, int[] runs, TreeSet<RowKey> keys, SearchLimit work,
                             PageLimit limit) throws IOException
    {
        long[] marks = null;
        try (RowSearch search = RowSearch.open(segment.reader, segment, changing, runs, true, work))
        {
            for (int size = search.next(batch); size > 0; size = search.next(batch))
            {
                if (marks == null && marked != null)
                    marks = marked.marksOf(segment.reader);
                for (int i = 0; i < size; i++)
                {
                    if (marks != null)
                        marks[batch[i] >> 6] |= 1L << batch[i];
                    add(view, segment, batch[i], keys, work, limit);
                }
            }
        }
    }

    /**
     * @return the paths of the columns that aren't part of the key
     */
    private Set<String> columns()
    {
        Set<String> columns = new HashSet<>();
        for (ColumnMetadata column : table.regularColumns())
            columns.add(EscapedPaths.join(List.of(column.name.toString())));
        return columns;
    }

    /**
     * @param runs for each the first row and the one after the last
     */
    private static boolean isIn(int[] runs, int row)
    {
        int place = Arrays.binarySearch(runs, row);
        return place < 0 ? (~place & 1) == 1 : (place & 1) == 0;
    }

    private void add(JsonIndexView view, Source source, int row, TreeSet<RowKey> keys, SearchLimit work, PageLimit limit) throws IOException
    {
        RowKey key = source.rowKey(row);
        if (!view.isInRanges(key.partitionKey))
            return;
        if (!keys.add(key))
            return;
        if ((long) keys.size() * SearchSteps.ROW_READ > limit.remainingSteps())
            throw new SearchTooExpensiveException("The rows that have to be read one by one take too long");
        bytesOfKeys += BYTES_OF_A_KEY + key.partitionKey.getKey().remaining();
        if (bytesOfKeys > bytesHeld)
        {
            bytesHeld = bytesOfKeys + 1024 * BYTES_OF_A_KEY;
            work.hold(keys, keys, bytesHeld);
        }
    }

    private long countMatching(Iterator<RowKey> keys, ReadExecutionController controller, SearchLimit work)
    {
        long found = 0;
        if (!keys.hasNext())
            return found;

        UnorderedRows rows = new UnorderedRows(group.cfs, command, controller)
        {
            @Override
            @Nullable
            protected Entry nextEntry()
            {
                if (!keys.hasNext())
                    return null;
                work.spend(SearchSteps.ROW_READ);
                return new Entry(keys.next(), null);
            }

            @Override
            @Nullable
            protected ImmutableBTreePartition readCounted(SinglePartitionReadCommand read)
            {
                return given == null ? null : supplied.read(read);
            }
        };
        UnfilteredPartitionIterator counted = given != null ? rows : command.countAsRead(rows, merged -> command.withoutPurgeableTombstones(merged, group.cfs, controller));
        try (PartitionIterator partitions = UnfilteredPartitionIterators.filter(counted, command.nowInSec()))
        {
            while (partitions.hasNext())
            {
                try (org.apache.cassandra.db.rows.RowIterator partition = partitions.next())
                {
                    while (partition.hasNext())
                    {
                        if (expression.isSatisfiedBy(partition.partitionKey(), partition.next(), command.nowInSec(), null, work))
                            found++;
                    }
                }
            }
        }
        finally
        {
            read += rows.rowsRead();
            if (given == null)
                work.countRowsRead(rows.rowsRead());
        }
        return found;
    }

    private interface Hit
    {
        void add(Source source, int row) throws IOException;
    }

    private static boolean isExact(List<SegmentCondition> filter)
    {
        for (SegmentCondition condition : filter)
            if (!condition.isExact())
                return false;
        return true;
    }

    private static boolean canBeCounted(List<SegmentCondition> filter)
    {
        for (SegmentCondition condition : filter)
        {
            if (!condition.canBeCounted())
                return false;
        }
        return true;
    }

    private long scan(JsonIndexView view, List<SegmentCondition> filter, @Nullable ComparedRows.RowsToRead excluded,
                      @Nullable Hit doubtful, SearchLimit work) throws IOException
    {
        long found = 0;
        view.askForEdges(work);
        for (Segment segment : view.segments())
        {
            int[] runs = segment.rowsIn(group.cfs, work);
            if (runs.length == 0)
                continue;
            // Negation and unrestricted searches start with documentRows(), which omits invalid documents and deletions.
            try (RowSearch search = RowSearch.open(segment.reader, segment, filter, runs, true, work))
            {
                if (doubtful == null && !isExact(filter))
                    return -1;
                boolean divided = excluded != null && excluded.hasDivisions(segment);
                if (doubtful == null && !divided && !excluded.useLookups(segment, search.estimatedRows()))
                {
                    int all = search.coversSegment() ? excluded.countAll(segment, work) : -1;
                    if (all >= 0)
                        found += all;
                    else
                        found += search.count(excluded.maskFor(segment, work), batch);
                }
                else
                {
                    for (int size = search.nextMatches(batch); size > 0; size = search.nextMatches(batch))
                    {
                        for (int i = 0; i < size; i++)
                        {
                            int row = batch[i];
                            if (doubtful != null)
                                doubtful.add(segment, row);
                            else if (!excluded.excludes(segment, row) && (!divided || !excluded.readIfDivided(segment, row, work)))
                                found++;
                        }
                    }
                }
            }
            finally
            {
                if (excluded != null)
                    work.release(segment, excluded);
            }
        }
        for (int i = 0; i < view.shards().size(); i++)
        {
            Shard shard = view.shards().get(i);
            if (shard.end == 0)
                continue;
            RowSet matches = view.searchedShard(i).rows(filter, true, work);
            if (doubtful == null && !isExact(filter))
                return -1;
            if (matches.isEmpty())
                continue;
            boolean divided = excluded != null && excluded.hasDivisions(shard);
            boolean lookup = excluded != null && excluded.useLookups(shard, matches.size());
            try
            {
                BitSet mask = excluded == null || lookup ? null : excluded.maskFor(shard, work);
                if (doubtful == null && !lookup && mask == null && !divided &&
                    ranges.size() == 1 && ranges.get(0).left.isMinimum() && ranges.get(0).right.isMinimum())
                {
                    found += matches.size();
                    continue;
                }
                RowIterator rows = matches.iterator();
                for (int row = rows.next(); row != RowIterator.END; row = rows.next())
                {
                    work.spend(SearchSteps.ROW_TESTED);
                    if (!view.isInRanges(shard.documents.key(row)))
                        continue;
                    if (doubtful != null)
                        doubtful.add(shard, row);
                    else if (lookup ? excluded.excludes(shard, row) : mask != null && mask.get(row))
                        continue;
                    else if (!divided || !excluded.readIfDivided(shard, row, work))
                        found++;
                }
            }
            finally
            {
                if (excluded != null)
                    work.release(shard, excluded);
            }
        }
        return found;
    }
}
