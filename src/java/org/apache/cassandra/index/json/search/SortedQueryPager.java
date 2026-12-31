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
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.index.json.text.InvalidTextQueryException;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.sai.plan.TopKProcessor;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.service.reads.range.ReplicaPlanIterator;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * Pages a sorted query on a JSON index. Its state is the place of the last row, what remains of the limit, and for a sort
 * by score the weights of the words, so that a row has the same score on all pages. No node keeps anything between two
 * pages.
 */
public final class SortedQueryPager implements QueryPager
{
    /** "JSON" */
    private static final int STATE_MAGIC = 0x4A534F4E;
    /** Version 3 of the native protocol refuses one above 32 KB when it comes back. */
    private static final int MAX_STATE_BYTES = Short.MAX_VALUE;
    @VisibleForTesting
    static final int STATE_HEADER_BYTES = Integer.BYTES + Long.BYTES;
    private static final int MAX_RANKED_ROWS = 1000;
    /** The rows that are read for a page in bytes, which can end before the last of them, and at once for a page that is too large. */
    private static final int ROWS_READ_AT_ONCE = 1000;
    /** Those of a larger page are read while they are asked for, so that they aren't in memory together. */
    private static final int MAX_ROWS_IN_MEMORY = 5000;

    private static final String NOT_ALL_WORDS = "Not all words that begin with '%s' could be looked at, so usual ones can be missing. " +
                                                "Give more letters, or add another condition.";
    private static final String MISSING_ROWS = "Not all words that match %s were searched, so rows can be missing. " +
                                               "Give more letters, correct the word, or add another condition.";

    /** The words of a search have at most {@link RankedText#MAX_BYTES} of it, so there is no other reason. */
    private static final String LONG_KEY = "The query can't go on after this page, as the key of its last row has %d bytes. The paging state would have %d bytes, and " +
                                           "the limit is %d. Use a page that ends with another row, or none after this one.";

    /**
     * The words that match but aren't among the best ones. Rows that have only these follow all others, with an order of their own.
     */
    private enum OtherWords
    {
        /** All words are searched, or the client knows that they aren't. */
        NONE,
        LATER,
        /** The client learns that when there are too few rows. */
        TOO_MANY,
        SEARCHED
    }

    private final PartitionRangeReadCommand command;
    /** The query over named partitions, {@code null} for one over token ranges. */
    @Nullable
    private final SinglePartitionReadCommand.Group group;
    /** Those of the {@link #group}. */
    @Nullable
    private final NamedPartitions partitions;
    /** {@code null} for another sort. */
    @Nullable
    private final TextQuery search;
    /** {@code null} if the query doesn't select the score. */
    @Nullable
    private final ColumnMetadata scoreColumn;
    /** Without the weights of the words until the first page of a sort by score. */
    private JsonExpression expression;
    /** That the filter of a search lets through on a node, if they are so few that all words count. */
    private int fewRows = NarrowSearch.NOT_FEW;
    private OtherWords otherWords = OtherWords.NONE;
    /** Known on the first page only and not kept in the paging state. */
    private long foundWords = SearchRequest.UNKNOWN_WORDS;
    @Nullable
    private SortedPlace last;
    private int remaining;
    private boolean isExhausted;

    public SortedQueryPager(PartitionRangeReadCommand command, @Nullable PagingState state)
    {
        this(command, null, null, state);
    }

    public SortedQueryPager(SinglePartitionReadCommand.Group group, @Nullable PagingState state)
    {
        this(group, NamedPartitions.of(group), state);
    }

    private SortedQueryPager(SinglePartitionReadCommand.Group group, NamedPartitions partitions, @Nullable PagingState state)
    {
        this(partitions.command(group), group, partitions, state);
    }

    private SortedQueryPager(PartitionRangeReadCommand command, @Nullable SinglePartitionReadCommand.Group group, @Nullable NamedPartitions partitions, @Nullable PagingState state)
    {
        this(command, group, partitions, AbstractJsonIndex.expression(command));
        if (partitions == null && expression.keyColumns() != null && expression.keyColumns().first() != null && expression.conditions().restriction() == null)
        {
            if (expression.keyColumns().first().isPartitionKey())
                throw new InvalidRequestException("This release does not support a sort that starts with a partition key column over unnamed partitions");
            throw new InvalidRequestException("A sort that starts with a clustering column needs named partitions");
        }
        if (command.limits().isGroupByLimit())
            throw new InvalidRequestException("GROUP BY is not supported by a sorted query on a JSON index");
        if (search != null && command.limits().count() == DataLimits.NO_LIMIT)
            throw new InvalidRequestException("A sort by the score of a text needs a LIMIT of at most " + MAX_RANKED_ROWS + " rows. It can't be used with an " +
                                              "aggregate that depends on the order of the rows, as that reads all rows whatever the LIMIT of the query is");
        if (search != null && command.limits().count() > MAX_RANKED_ROWS)
            throw new InvalidRequestException("A sort by the score of a text needs a LIMIT of at most " + MAX_RANKED_ROWS + " rows");
        if (state != null)
        {
            restore(state);
            remaining = Math.min(remaining, state.remaining);
        }
    }

    private SortedQueryPager(PartitionRangeReadCommand command, @Nullable SinglePartitionReadCommand.Group group, @Nullable NamedPartitions partitions, JsonExpression expression)
    {
        this.command = command;
        this.group = group;
        this.partitions = partitions;
        this.expression = expression;
        this.search = expression.query().sort().search();
        this.scoreColumn = expression.isScoreSelected() ? ColumnMetadata.syntheticScoreColumn(command.metadata(), FloatType.instance) : null;
        this.remaining = command.limits().count();
    }

    @Override
    public PartitionIterator fetchPage(PageSize pageSize, ConsistencyLevel consistency, ClientState clientState, Dispatcher.RequestTime requestTime)
    {
        // a read of one partition at such a level would be linearizable
        if (partitions != null && consistency.isSerialConsistency())
            throw new InvalidRequestException("A sorted query on a JSON index can't be read at " + consistency);
        if (isExhausted())
            return PartitionIterators.concat(Collections.emptyList());

        Function<QueryInfoTracker.ReadTracker, PartitionIterator> read = readTracker -> {
            List<ReplicaPlan.ForRangeRead> plans = partitions == null ? allReplicaPlans(command, consistency) : partitions.plans(command, consistency);
            PageRequests requests = prepare(consistency, requestTime, readTracker, false, plans);
            return fetchPage(pageSize, consistency, plans, requests, requestTime, false);
        };
        return group == null ? StorageProxy.getRangeSlice(command, consistency, requestTime, clientState, read)
                             : StorageProxy.read(group, consistency, clientState, requestTime, read);
    }

    /**
     * The parts of the range of a command with the replicas to read, for a read that needs all of them at once because
     * its rows aren't in token order. Adjacent parts are one if they have the same replicas, so none has fewer
     * candidates than its tokens.
     */
    static List<ReplicaPlan.ForRangeRead> allReplicaPlans(PartitionRangeReadCommand command, ConsistencyLevel consistencyLevel)
    {
        Keyspace keyspace = Keyspace.open(command.metadata().keyspace);
        ReplicaPlanIterator replicaPlans = new ReplicaPlanIterator(command.dataRange().keyRange(),
                                                                   command.indexQueryPlan(),
                                                                   keyspace,
                                                                   consistencyLevel);
        List<ReplicaPlan.ForRangeRead> merged = new ArrayList<>();
        while (replicaPlans.hasNext())
        {
            ReplicaPlan.ForRangeRead next = replicaPlans.next();
            ReplicaPlan.ForRangeRead last = merged.isEmpty() ? null : merged.get(merged.size() - 1);
            ReplicaPlan.ForRangeRead both = last != null
                                            && !last.range().right.isMinimum()
                                            && last.readCandidates().endpoints().equals(next.readCandidates().endpoints())
                                            ? ReplicaPlans.maybeMerge(keyspace, consistencyLevel, last, next)
                                            : null;
            if (both == null)
                merged.add(next);
            else
                merged.set(merged.size() - 1, both);
        }
        return merged;
    }

    @Override
    public PartitionIterator fetchPageInternal(PageSize pageSize, ReadExecutionController executionController)
    {
        Replica self = Replica.fullReplica(FBUtilities.getBroadcastAddressAndPort(), wholeRing());
        List<ReplicaPlan.ForRangeRead> plans = partitions == null
                                               ? Collections.singletonList(ReplicaPlans.forSingleReplicaRead(Keyspace.open(command.metadata().keyspace),
                                                                                                             command.dataRange().keyRange(), self, 1))
                                               : partitions.plansOf(self, command);
        Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
        PageRequests requests = prepare(ConsistencyLevel.ONE, requestTime, QueryInfoTracker.ReadTracker.NOOP, true, plans);
        return fetchPage(pageSize, ConsistencyLevel.ONE, plans, requests, requestTime, true);
    }

    private StatisticsRound round(ConsistencyLevel consistency, PageRequests requests, Dispatcher.RequestTime requestTime, boolean isLocal)
    {
        return partitions == null
               ? new StatisticsRound(command, search, consistency, requests, requestTime, isLocal)
               : new PartitionStatisticsRound(command, partitions, search, consistency, requests, requestTime, isLocal);
    }

    /**
     * Gets the weights of the words of a search for the first page, and for a later one the words that its state can't show.
     */
    private PageRequests prepare(ConsistencyLevel consistency, Dispatcher.RequestTime requestTime, QueryInfoTracker.ReadTracker readTracker,
                                 boolean isLocal, List<ReplicaPlan.ForRangeRead> plans)
    {
        PageRequests requests = new PageRequests(group == null ? command : group.queries.get(0), requestTime, readTracker);
        // Even a search over part of the ring asks for the statistics of the whole ring.
        if (search != null && !isLocal && (partitions != null || command.dataRange().startKey().isMinimum() && command.dataRange().stopKey().isMinimum()))
            requests.checkSpare(plans);
        // a search without a word finds nothing
        if (search != null && search.words().isEmpty())
            isExhausted = true;
        RankedText known = expression.rankedText();
        if (search == null || isExhausted() || known != null && !known.needsWords())
            return requests;

        StatisticsRound round = round(consistency, requests, requestTime, isLocal);
        if (known != null)
        {
            expression = expression.withRankedText(round.withWords(known));
            return round.requests();
        }

        TextStatistics statistics = round.statistics();
        boolean countsAll = search.countsAllWords(statistics, PageLimit.maxStepsOnStartedWords());
        weigh(statistics, countsAll);
        // all words that match count unless they are too many, and then as well if the filter lets a few rows through, which can be read for less than the lists of many words
        boolean hasManyWords = expression.rankedText().hasChosenWords() || countsAll && statistics.needsChoice(search);
        if (hasManyWords && NarrowSearch.isPossible(expression, partitions != null))
        {
            fewRows = round.fewRows();
            if (fewRows != NarrowSearch.NOT_FEW && !countsAll)
                weigh(statistics, true);
        }
        if (expression.rankedText().hasChosenWords())
            otherWords = otherWords(statistics, round);
        return round.requests();
    }

    private OtherWords otherWords(TextStatistics statistics, StatisticsRound round)
    {
        RankedText ranked = expression.rankedText();
        String stopped = null;
        boolean isCutPrefix = false;
        boolean isCutFuzzy = false;
        for (int i = 0; i < search.words().size(); i++)
        {
            if (!ranked.hasChosenWords(i))
                continue;
            TextQuery.Word word = search.words().get(i);
            boolean isPrefix = word.pattern().isPrefix();
            isCutPrefix |= isPrefix;
            isCutFuzzy |= !isPrefix;
            // the words are in the order of their letters, which says nothing about how near they are to a fuzzy one, and those of named partitions can come last
            if (statistics.isStopped(i) && (!isPrefix || partitions != null))
                throw round.tooExpensive();
            if (statistics.isStopped(i))
                stopped = text(word);
        }
        if (isCutPrefix)
            JsonSearchMetrics.bestWordsOfPrefix.inc();
        if (isCutFuzzy)
            JsonSearchMetrics.bestWordsOfFuzzy.inc();
        // a usual word can be among those that weren't looked at, so rows can be missing on a full page as well
        if (stopped != null)
        {
            ClientWarn.instance.warn(String.format(NOT_ALL_WORDS, stopped));
            return OtherWords.NONE;
        }
        foundWords = statistics.foundWords();
        return foundWords > PageLimit.maxOtherWords() ? OtherWords.TOO_MANY : OtherWords.LATER;
    }

    private static String text(TextQuery.Word word)
    {
        return word.text();
    }

    private void tellOfMissingRows()
    {
        RankedText ranked = expression.rankedText().best() == null ? expression.rankedText() : expression.rankedText().best();
        List<String> words = new ArrayList<>();
        for (int i = 0; i < search.words().size(); i++)
        {
            if (ranked.hasChosenWords(i))
                words.add('\'' + text(search.words().get(i)) + '\'');
        }
        ClientWarn.instance.warn(String.format(MISSING_ROWS, String.join(", ", words)));
    }

    private void weigh(TextStatistics statistics, boolean allWords)
    {
        try
        {
            expression = expression.withRankedText(RankedText.of(search, statistics, allWords));
        }
        catch (InvalidTextQueryException e)
        {
            throw new InvalidRequestException(e.getMessage());
        }
    }

    private Range<Token> wholeRing()
    {
        return new Range<>(command.metadata().partitioner.getMinimumToken(), command.metadata().partitioner.getMinimumToken());
    }

    private PartitionIterator fetchPage(PageSize pageSize, ConsistencyLevel consistency, List<ReplicaPlan.ForRangeRead> plans, PageRequests requests,
                                        Dispatcher.RequestTime requestTime, boolean isLocal)
    {
        if (isExhausted())
            return PartitionIterators.concat(Collections.emptyList());

        int limit = Math.min(remaining, command.limits().count());
        if (pageSize.isDefined())
            limit = Math.min(limit, pageSize.getUnit() == PageSize.PageUnit.ROWS ? pageSize.rows() : ROWS_READ_AT_ONCE);
        PageReader reader = new PageReader(consistency, plans, requests, requestTime, isLocal);
        reader.bytes = command.limits().bytes();
        // only some of the rows can fit then
        boolean hasByteLimit = reader.bytes != DataLimits.NO_LIMIT;
        if (limit > (hasByteLimit ? ROWS_READ_AT_ONCE : MAX_ROWS_IN_MEMORY))
            return new LargePage(reader, limit);

        if (pageSize.isDefined() && pageSize.getUnit() == PageSize.PageUnit.BYTES)
            reader.bytes = Math.min(reader.bytes, pageSize.bytes());
        if (otherWords != OtherWords.SEARCHED)
            reader.read(limit);
        int rowsOfBest = reader.rows.size();
        boolean isFull = rowsOfBest == limit || reader.bytes <= 0;
        if (!isFull && otherWords != OtherWords.NONE && !reader.readRowsOfOtherWords(limit))
            tellOfMissingRows();

        int fitting = reader.fitting;
        // a full page can be the end of the rows of the best words
        isExhausted = reader.rows.size() < limit && fitting == reader.rows.size() && (!isFull || otherWords == OtherWords.NONE);
        if (fitting > 0)
            last = reader.places.get(fitting - 1);
        if (fitting > rowsOfBest && otherWords == OtherWords.LATER)
        {
            otherWords = OtherWords.SEARCHED;
            expression = expression.withRankedText(expression.rankedText().withOtherWords());
        }
        remaining -= fitting;

        Iterator<FilteredPartition> rows = reader.rows.subList(0, fitting).iterator();
        return new PartitionIterator()
        {
            @Override
            public boolean hasNext()
            {
                return rows.hasNext();
            }

            @Override
            public RowIterator next()
            {
                return rows.next().rowIterator();
            }

            @Override
            public void close()
            {
            }
        };
    }

    /**
     * Reads the rows of a page that the client gets, all together with the time and the steps of one.
     */
    private final class PageReader
    {
        private final ConsistencyLevel consistency;
        /** With the nearest replicas of each range. */
        private final List<ReplicaPlan.ForRangeRead> nearest;
        private List<ReplicaPlan.ForRangeRead> plans;
        private PageRequests requests;
        private final Dispatcher.RequestTime requestTime;
        private final boolean isLocal;
        private final long timeoutNanos = DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS);
        private final long deadline;
        private final List<FilteredPartition> rows = new ArrayList<>();
        private final List<SortedPlace> places = new ArrayList<>();
        private int bytes = Integer.MAX_VALUE;
        private int fitting;

        private PageReader(ConsistencyLevel consistency, List<ReplicaPlan.ForRangeRead> plans, PageRequests requests, Dispatcher.RequestTime requestTime,
                           boolean isLocal)
        {
            this.consistency = consistency;
            this.nearest = requests.startPage(plans, !isLocal);
            this.requests = requests;
            setPlans(isLocal ? nearest : RackPlans.of(nearest, consistency));
            this.requestTime = requestTime;
            this.isLocal = isLocal;
            this.deadline = requestTime.computeDeadline(timeoutNanos);
        }

        private void setPlans(List<ReplicaPlan.ForRangeRead> plans)
        {
            this.plans = plans;
            for (ReplicaPlan.ForRangeRead plan : plans)
                requests.readTracker.onReplicaPlan(plan);
        }

        /**
         * Reads the rows after the last one.
         */
        private void read(int limit)
        {
            try
            {
                read(expression, last, Collections.emptySet(), limit, deadline);
            }
            catch (ReadFailureException e)
            {
                throw ExpensiveSearch.explain(e, command, fewRows != NarrowSearch.NOT_FEW, last != null);
            }
        }

        private void add(SortedPlace place, FilteredPartition row)
        {
            rows.add(scoreColumn == null ? row : withScore(row, SortedPlace.score(place.sortKey)));
            places.add(place);
            if (bytes > 0)
            {
                fitting++;
                if (bytes != Integer.MAX_VALUE)
                    bytes -= row.rowIterator().next().dataSize() + (command.columnFilter().queriedColumns().statics.isEmpty() ? 0 : RowReads.staticRowBytes(row));
            }
        }

        private FilteredPartition withScore(FilteredPartition partition, float score)
        {
            return FilteredPartition.create(Transformation.apply(partition.rowIterator(), new Transformation<RowIterator>()
            {
                @Override
                protected Row applyToRow(Row row)
                {
                    return TopKProcessor.withScore(row, scoreColumn, score);
                }
            }));
        }

        /**
         * Leaves enough of the time of the page for the answer.
         *
         * @return whether the page has all rows then that it can have
         */
        private boolean readRowsOfOtherWords(int limit)
        {
            if (otherWords == OtherWords.TOO_MANY || approxTime.now() > deadline - timeoutNanos / 2)
                return false;
            boolean isFirst = otherWords == OtherWords.LATER;
            JsonExpression ofOthers = isFirst ? expression.withRankedText(expression.rankedText().withOtherWords()) : expression;
            Set<RowKey> given = new HashSet<>();
            for (SortedPlace place : places)
                given.add(place.key);
            Tracing.trace("The best words have too few rows, searching for those with other words");
            try
            {
                read(ofOthers, isFirst ? null : last, given, limit - rows.size(), deadline - timeoutNanos / 5);
                return true;
            }
            catch (ReadTimeoutException e)
            {
                return false;
            }
            catch (ReadFailureException e)
            {
                if (ExpensiveSearch.isTooExpensive(e) || PageRequests.isTurnedAway(e))
                    return false;
                throw e;
            }
        }

        private void read(JsonExpression expression, @Nullable SortedPlace after, Set<RowKey> given, int limit, long deadline)
        {
            SortedPage page = new SortedPage(command, expression, fewRows, foundWords, after, given, limit, consistency, plans, requests, deadline);
            int before = places.size();
            try
            {
                page.read(this::add);
                if (partitions != null && !isLocal)
                    page.checkReplicas();
            }
            catch (ReadFailureException e)
            {
                if (!isLocal && requests.canAskOthers())
                {
                    Tracing.trace("A node can't search now, asking others for the page");
                    requests = requests.again();
                    setPlans(RackPlans.of(requests.withoutRefusal(nearest), consistency));
                    int added = places.size() - before;
                    read(expression, added == 0 ? after : places.get(places.size() - 1), given, limit - added, deadline);
                    return;
                }
                throw e;
            }
        }
    }

    /**
     * The next rows are read when those before have been given out. The pager is always at the last one of these.
     */
    private final class LargePage implements PartitionIterator
    {
        private final PageReader reader;
        private int left;
        private Iterator<FilteredPartition> rows = Collections.emptyIterator();
        private Iterator<SortedPlace> places = Collections.emptyIterator();
        /** Whether there are no more rows after these. */
        private boolean isEnd;

        private LargePage(PageReader reader, int limit)
        {
            this.reader = reader;
            this.left = limit;
        }

        @Override
        public boolean hasNext()
        {
            if (!rows.hasNext() && !isEnd && left > 0)
            {
                int limit = Math.min(left, ROWS_READ_AT_ONCE);
                reader.rows.clear();
                reader.places.clear();
                reader.fitting = 0;
                reader.read(limit);
                rows = reader.rows.subList(0, reader.fitting).iterator();
                places = reader.places.iterator();
                isEnd = reader.rows.size() < limit && reader.fitting == reader.rows.size();
                if (reader.bytes <= 0)
                    left = reader.fitting;
            }
            if (rows.hasNext())
                return true;
            isExhausted |= isEnd;
            return false;
        }

        @Override
        public RowIterator next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            last = places.next();
            left--;
            remaining--;
            return rows.next().rowIterator();
        }

        @Override
        public void close()
        {
            rows = Collections.emptyIterator();
            left = 0;
        }
    }

    @Override
    public ReadExecutionController executionController()
    {
        return command.executionController();
    }

    @Override
    public boolean isExhausted()
    {
        return isExhausted || remaining == 0;
    }

    @Override
    public int maxRemaining()
    {
        return remaining;
    }

    @Override
    public QueryPager withUpdatedLimit(DataLimits newLimits)
    {
        SortedQueryPager pager = new SortedQueryPager(command.withUpdatedLimit(newLimits), group, partitions, expression);
        pager.fewRows = fewRows;
        pager.otherWords = otherWords;
        pager.last = last;
        pager.remaining = remaining;
        pager.foundWords = foundWords;
        pager.isExhausted = isExhausted;
        return pager;
    }

    /**
     * The state is where other pagers have the key of the last partition, after a hash of it and of the query.
     */
    @Override
    public PagingState state()
    {
        if (last == null)
            return null;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            if (search != null)
            {
                NarrowSearch.writeFewRows(fewRows, out);
                out.writeByte(otherWords.ordinal());
                RankedText.stateSerializer.serialize(expression.rankedText(), out, MessagingService.current_version);
            }
            SearchBatch.writePlaceOfState(last, command.metadata().comparator, out);
            ByteBuffer content = out.buffer(false);
            if (content.remaining() > MAX_STATE_BYTES - STATE_HEADER_BYTES)
                throw new InvalidRequestException(String.format(LONG_KEY, last.key.partitionKey.getKey().remaining() + last.key.clusteringBytes().remaining(), content.remaining() + STATE_HEADER_BYTES, MAX_STATE_BYTES));

            ByteBuffer state = ByteBuffer.allocate(STATE_HEADER_BYTES + content.remaining());
            state.putInt(STATE_MAGIC).putLong(hash(content)).put(content.duplicate());
            state.flip();
            return new PagingState(state, null, remaining, 0);
        }
        catch (IOException e)
        {
            // written to memory
            throw new AssertionError(e);
        }
    }

    private void restore(PagingState state)
    {
        ByteBuffer content = state.partitionKey == null ? ByteBufferUtil.EMPTY_BYTE_BUFFER : state.partitionKey.duplicate();
        if (state.rowMark != null || content.remaining() < STATE_HEADER_BYTES || content.remaining() > MAX_STATE_BYTES
            || content.getInt() != STATE_MAGIC || content.getLong() != hash(content))
            throw invalidState();
        // check the restored fields against the query and table
        try (DataInputBuffer in = new DataInputBuffer(content, true))
        {
            if (search != null)
            {
                fewRows = NarrowSearch.readFewRows(in);
                otherWords = OtherWords.values()[in.readByte()];
                expression = expression.withRankedText(RankedText.stateSerializer.deserialize(in, MessagingService.current_version));
                // all words count in a narrow search
                if (fewRows != NarrowSearch.NOT_FEW && (!NarrowSearch.isPossible(expression, partitions != null) || expression.rankedText().needsWords()))
                    throw invalidState();
                RankedText ranked = expression.rankedText();
                boolean isSearched = ranked.best() != null;
                if (isSearched != (otherWords == OtherWords.SEARCHED) || otherWords != OtherWords.NONE && !isSearched && !ranked.hasChosenWords())
                    throw invalidState();
            }
            last = SearchBatch.readPlaceOfState(in, command.metadata().comparator);
            if (expression.query().sort().isCompound())
                expression.query().sort().split(last.sortKey);
            if (in.available() > 0 || last.sortKey.length == 0 || (search != null && !isScore(last.sortKey)))
                throw invalidState();
        }
        catch (IOException | RuntimeException e)
        {
            throw invalidState();
        }
    }

    private static boolean isScore(byte[] sortKey)
    {
        if (sortKey.length != Float.BYTES)
            return false;
        float score = SortedPlace.score(sortKey);
        return score >= 0 && score < Float.POSITIVE_INFINITY;
    }

    private static InvalidRequestException invalidState()
    {
        return new InvalidRequestException("The paging state is not of this query");
    }

    @VisibleForTesting
    long hash(ByteBuffer content)
    {
        IndexMetadata index = expression.getTargetIndex();
        Hasher hasher = Hashing.murmur3_128()
                               .newHasher()
                               .putString(command.metadata().id.toString(), StandardCharsets.UTF_8)
                               .putString(index.name, StandardCharsets.UTF_8);
        // a path has its number in the weights
        for (Map.Entry<String, String> option : new TreeMap<>(index.options).entrySet())
            hasher.putString(option.getKey() + '=' + option.getValue() + ';', StandardCharsets.UTF_8);
        // a place in the order of other partitions would leave out rows of these
        if (partitions != null)
        {
            for (DecoratedKey key : partitions.keys)
                hasher.putInt(key.getKey().remaining()).putBytes(key.getKey().duplicate());
        }
        return hasher.putBytes(expression.getValue().duplicate())
                     .putBytes(content.duplicate())
                     .hash()
                     .asLong();
    }
}
