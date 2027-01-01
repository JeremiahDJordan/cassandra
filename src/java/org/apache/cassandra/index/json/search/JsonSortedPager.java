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
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.text.InvalidTextQueryException;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.service.reads.sorted.SortedReadPager;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * Pages a sorted query on a JSON index. For a sort by score, the state has the weights of the words, so that a row has
 * the same score on all pages.
 */
public final class JsonSortedPager extends SortedReadPager
{
    private static final int MAX_RANKED_ROWS = 1000;
    private static final String NOT_ALL_WORDS = "Not all words that begin with '%s' could be looked at, so usual ones can be missing. " +
                                                "Give more letters, or add another condition.";
    private static final String MISSING_ROWS = "Not all words that match %s were searched, so rows can be missing. " +
                                               "Give more letters, correct the word, or add another condition.";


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

    /** The query for the counts of a search, which has the named partitions beside it. */
    private final PartitionRangeReadCommand ofCounts;
    /** Those of the query, {@code null} if it is over token ranges. */
    @Nullable
    private final NamedPartitions partitions;
    /** {@code null} for another sort. */
    @Nullable
    private final TextQuery search;
    /** Without the weights of the words until the first page of a sort by score. */
    private JsonExpression expression;
    /** That the filter of a search lets through on a node, if they are so few that all words count. */
    private int fewRows = NarrowSearch.NOT_FEW;
    private OtherWords otherWords = OtherWords.NONE;
    /** Known on the first page only and not kept in the paging state. */
    private long foundWords = JsonOrder.UNKNOWN_WORDS;

    public JsonSortedPager(PartitionRangeReadCommand query, @Nullable PagingState state)
    {
        this(query, query.limits(), null, query, state);
    }

    public JsonSortedPager(SinglePartitionReadCommand.Group query, @Nullable PagingState state)
    {
        this(query, NamedPartitions.of(query), state);
    }

    private JsonSortedPager(SinglePartitionReadCommand.Group query, NamedPartitions partitions, @Nullable PagingState state)
    {
        this(query, query.limits(), partitions, partitions.command(query), state);
    }

    private JsonSortedPager(ReadQuery query, DataLimits limits, @Nullable NamedPartitions partitions, PartitionRangeReadCommand ofCounts, @Nullable PagingState state)
    {
        super(query, limits, false);
        this.ofCounts = ofCounts;
        this.partitions = partitions;
        this.expression = AbstractJsonIndex.expression(ofCounts);
        this.search = expression.query().sort() == null ? null : expression.query().sort().search();
        if (partitions == null && expression.keyColumns() != null && expression.keyColumns().first() != null && expression.conditions().restriction() == null)
        {
            if (expression.keyColumns().first().isPartitionKey())
                throw new InvalidRequestException("This release does not support a sort that starts with a partition key column over unnamed partitions");
            throw new InvalidRequestException("A sort that starts with a clustering column needs named partitions");
        }
        if (limits.isGroupByLimit())
            throw new InvalidRequestException("GROUP BY is not supported by a sorted query on a JSON index");
        if (search != null && limits.count() == DataLimits.NO_LIMIT)
            throw new InvalidRequestException("A sort by the score of a text needs a LIMIT of at most " + MAX_RANKED_ROWS + " rows, and no aggregate that depends on their order");
        if (search != null && limits.count() > MAX_RANKED_ROWS)
            throw new InvalidRequestException("A sort by the score of a text needs a LIMIT of at most " + MAX_RANKED_ROWS + " rows");
        if (state != null)
            restore(state);
    }

    @Override
    public PartitionIterator fetchPage(PageSize pageSize, ConsistencyLevel consistency, ClientState clientState, Dispatcher.RequestTime requestTime)
    {
        // a read of one partition at such a level would be linearizable
        if (partitions != null && consistency.isSerialConsistency())
            throw new InvalidRequestException("A sorted query on a JSON index can't be read at " + consistency);
        return super.fetchPage(pageSize, consistency, clientState, requestTime);
    }

    private StatisticsRound round(ConsistencyLevel consistency, PageRequests requests, Dispatcher.RequestTime requestTime, boolean isLocal)
    {
        return partitions == null
               ? new StatisticsRound(ofCounts, search, consistency, requests, requestTime, isLocal)
               : new PartitionStatisticsRound(ofCounts, partitions, search, consistency, requests, requestTime, isLocal);
    }

    private List<ReplicaPlan.ForRangeRead> plans(Page page)
    {
        if (page.self == null)
            return partitions == null ? RangeCommands.allReplicaPlans(ofCounts, page.consistency) : partitions.plans(ofCounts, page.consistency);
        return partitions != null ? partitions.plansOf(page.self, ofCounts)
                                  : Collections.singletonList(ReplicaPlans.forSingleReplicaRead(Keyspace.open(ofCounts.metadata().keyspace), ofCounts.dataRange().keyRange(), page.self, 1));
    }

    /**
     * Gets the weights of the words of a search for the first page, and for a later one the words that its state can't show.
     */
    @Override
    protected long timeoutNanos()
    {
        // the counts before the hits have the time of a range read, also for named partitions
        return wantsTotal() ? DatabaseDescriptor.getAggregationRpcTimeout(NANOSECONDS) : ofCounts.getTimeout(NANOSECONDS);
    }

    @Override
    protected boolean wantsTotal()
    {
        return expression.query().tracksTotal();
    }

    @Override
    protected void prepare(Page page)
    {
        if (search == null)
            return;
        // a search without a word finds nothing
        if (search.words().isEmpty())
            isExhausted = true;
        RankedText known = expression.rankedText();
        if (isExhausted())
            return;
        if (known != null && !known.needsWords())
        {
            // rows written since the first page can have words that weren't found for it
            updateOrder();
            return;
        }

        boolean isLocal = page.self != null;
        PageRequests requests = new PageRequests(command, page.requestTime, page.readTracker);
        if (!isLocal && (partitions != null || ofCounts.dataRange().startKey().isMinimum() && ofCounts.dataRange().stopKey().isMinimum()))
            requests.checkSpare(plans(page));
        StatisticsRound round = round(page.consistency, requests, page.requestTime, isLocal);
        if (known != null)
        {
            expression = expression.withRankedText(round.withWords(known));
            updateOrder();
            return;
        }

        TextStatistics statistics = round.statistics();
        // other nodes can answer the next question
        Map<InetAddressAndPort, ReplicatedRanges> countedRanges = round.countedRanges();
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
        updateOrder();
        if (!countedRanges.isEmpty())
        {
            JsonExpression withFoundWords = expression.withRankedText(expression.rankedText().withFoundWords(search, statistics, wantsTotal()));
            order = new JsonOrder(expression, fewRows, foundWords, new JsonOrder(withFoundWords, fewRows, foundWords), countedRanges);
        }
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

    private void updateOrder()
    {
        order = new JsonOrder(expression, fewRows, foundWords);
    }

    @Override
    protected boolean read(Page page, int rows)
    {
        boolean isEnd = otherWords == OtherWords.SEARCHED || super.read(page, rows);
        int rowsOfBest = page.rows.size();
        boolean isFull = rowsOfBest == rows || !page.hasBytesLeft();
        // a full page can be the end of the rows of the best words
        if (isFull || otherWords == OtherWords.NONE)
            return isEnd && otherWords == OtherWords.NONE;

        Boolean isEndOfOthers = readRowsOfOtherWords(page, rows);
        if (isEndOfOthers == null)
            tellOfMissingRows();
        if (page.rows.size() > rowsOfBest && otherWords == OtherWords.LATER)
        {
            otherWords = OtherWords.SEARCHED;
            expression = expression.withRankedText(expression.rankedText().withOtherWords());
            updateOrder();
        }
        return isEndOfOthers == null || isEndOfOthers;
    }

    /**
     * Leaves enough of the time of the page for the answer.
     *
     * @return whether there are no more rows after them, or {@code null} if the page can't have all rows that match
     */
    @Nullable
    private Boolean readRowsOfOtherWords(Page page, int rows)
    {
        // that of the page can be longer than the client waits
        long timeoutNanos = ofCounts.getTimeout(NANOSECONDS);
        if (otherWords == OtherWords.TOO_MANY || approxTime.now() > page.deadline - timeoutNanos / 2)
            return null;
        boolean isFirst = otherWords == OtherWords.LATER;
        JsonOrder ofOthers = isFirst ? new JsonOrder(expression.withRankedText(expression.rankedText().withOtherWords()), fewRows, foundWords) : (JsonOrder) order;
        Set<RowKey> given = new HashSet<>();
        for (SortedPlace place : page.places)
            given.add(place.key);
        Tracing.trace("The best words have too few rows, searching for those with other words");
        try
        {
            return page.read(ofOthers, isFirst ? null : last, given, rows - page.rows.size(), page.deadline - timeoutNanos / 5);
        }
        catch (ReadTimeoutException e)
        {
            return null;
        }
        catch (ReadFailureException e)
        {
            if (ExpensiveSearch.isTooExpensive(e) || PageRequests.isTurnedAway(e))
                return null;
            throw e;
        }
    }

    @Override
    protected SortedReadPager copy(DataLimits newLimits)
    {
        JsonSortedPager pager = new JsonSortedPager(group == null ? command : group, newLimits, partitions, ofCounts, null);
        pager.expression = expression;
        pager.fewRows = fewRows;
        pager.otherWords = otherWords;
        pager.foundWords = foundWords;
        return pager;
    }

    @Override
    protected RuntimeException explain(ReadFailureException failure)
    {
        return ExpensiveSearch.explain(failure, command, fewRows != NarrowSearch.NOT_FEW, last != null);
    }

    @Override
    protected void writeState(DataOutputPlus out) throws IOException
    {
        if (search == null)
            return;
        NarrowSearch.writeFewRows(fewRows, out);
        out.writeByte(otherWords.ordinal());
        RankedText.stateSerializer.serialize(expression.rankedText(), out, MessagingService.current_version);
    }

    @Override
    protected void readState(DataInputPlus in) throws IOException
    {
        if (search == null)
            return;
        fewRows = NarrowSearch.readFewRows(in);
        otherWords = OtherWords.values()[in.readByte()];
        expression = expression.withRankedText(RankedText.stateSerializer.deserialize(in, MessagingService.current_version));
        RankedText ranked = expression.rankedText();
        // all words count in a narrow search
        boolean isPossible = fewRows == NarrowSearch.NOT_FEW || NarrowSearch.isPossible(expression, partitions != null) && !ranked.needsWords();
        boolean isSearched = ranked.best() != null;
        if (!isPossible || isSearched != (otherWords == OtherWords.SEARCHED) || otherWords != OtherWords.NONE && !isSearched && !ranked.hasChosenWords())
            throw new IOException("The words of a paging state don't fit to the query");
        updateOrder();
    }
}
