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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.SortedMap;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;
import javax.annotation.Nullable;

import com.google.common.hash.Hashing;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.CassandraException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.gms.IFailureDetector;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.search.StatisticsRequest.Question;
import org.apache.cassandra.index.json.text.InvalidTextQueryException;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.RingReplicas;
import org.apache.cassandra.metrics.ClientRangeRequestMetrics;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.CostCalculator;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.pager.AggregationQueryPager;
import org.apache.cassandra.service.reads.range.RangeCommandIterator;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.service.reads.sorted.SearchScores;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.concurrent.Future;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The questions before a page of a search, to a few nodes that together have every row, such as how frequent its words are.
 * The ring gives their order, except for slow or unavailable nodes, so equal searches ask the same nodes and get the same weights as
 * long as nothing is written, flushed or compacted.
 * <p>
 * Only an index can tell which words match a pattern, and that of a replica can lack the last writes. So a search with a
 * pattern asks as many replicas of each row as its consistency level reads. The counts are still those of one replica of
 * each row, as a word that counts twice isn't as rare. The others give the words that these don't have.
 */
public class StatisticsRound
{
    /** In place of the name of a datacenter. */
    private static final String OTHER_DATACENTERS = "";

    final PartitionRangeReadCommand command;
    private final TextQuery query;
    final ConsistencyLevel consistency;
    private PageRequests requests;
    private final long deadline;
    /** Those that have answered the last question. */
    @Nullable
    private Set<InetAddressAndPort> nodes;
    /** Of these, the ones that have each row, once if possible. */
    private Set<InetAddressAndPort> counting;
    /** As this node has seen it at the first question. */
    @Nullable
    private RingReplicas ring;
    /** The token ranges of each node that was asked. */
    private final Map<InetAddressAndPort, ReplicatedRanges> replicated = new HashMap<>();
    /** Whether there were enough live replicas of each range. */
    boolean isComplete = true;
    final Map<InetAddressAndPort, RequestFailureReason> failures = new HashMap<>();
    /** Whether only this node answers the query. */
    final boolean isLocal;
    /** That are asked for each row. */
    final int replicas;
    /** Whether each datacenter has its own number of them. */
    final boolean isInEachDatacenter;
    /** {@code null} until {@link #hashOfSearch} is asked for, which is for each partition that a query names. */
    @Nullable
    private Integer hashOfSearch;
    private boolean countRows;
    private boolean hasOldCounts;
    @Nullable
    private StatisticsAnswer knownRows;
    /** Counts included with the statistics. The same node can answer for two different sets of partitions. */
    private final Map<Pair<InetAddressAndPort, List<DecoratedKey>>, Long> counted = new HashMap<>();

    StatisticsRound(PartitionRangeReadCommand command, @Nullable TextQuery query, ConsistencyLevel consistency, PageRequests requests,
                    Dispatcher.RequestTime requestTime, boolean isLocal)
    {
        this.command = command;
        this.query = query;
        this.consistency = consistency;
        this.requests = requests;
        this.isLocal = isLocal;
        AbstractReplicationStrategy replication = replication();
        boolean hasPatterns = !isLocal && query != null && query.hasPatterns();
        this.replicas = hasPatterns ? consistency.blockFor(replication) : 1;
        this.isInEachDatacenter = hasPatterns && consistency == ConsistencyLevel.EACH_QUORUM && replication instanceof NetworkTopologyStrategy;
        this.deadline = requestTime.computeDeadline(DatabaseDescriptor.getRangeRpcTimeout(NANOSECONDS));
    }

    /**
     * @return those for the page after this, with what the nodes have used
     */
    PageRequests requests()
    {
        return requests;
    }

    /**
     * @return the most rows that the filter lets through on one of the nodes, or {@link NarrowSearch#NOT_FEW}
     */
    int fewRows()
    {
        return NarrowSearch.fewRows(answer(Question.FILTERED_ROWS, null));
    }

    /**
     * @return what the nodes have together. A row can count more than once, as a node is asked for all its rows
     */
    TextStatistics statistics()
    {
        if (query.hasStoredCounts() && !namesPartitions())
        {
            TextStatistics ofBestWords = answer(Question.COUNTS_OF_START, null).statistics;
            // the choice of words needs more of them
            if (ofBestWords.isBestKnown(!query.isCrossFields()) && query.countsAllWords(ofBestWords, PageLimit.maxStepsOnStartedWords()))
                return ofBestWords;
        }
        return answer(Question.STATISTICS, null).statistics;
    }

    /**
     * To be called before the next question.
     *
     * @return the nodes whose words are all in the statistics unless these say that some are left out, with the token ranges for which that is so. There are
     * none for an earlier answer, as rows written since then can have other words
     */
    Map<InetAddressAndPort, ReplicatedRanges> countedRanges()
    {
        Map<InetAddressAndPort, ReplicatedRanges> counted = new HashMap<>();
        if (hasOldCounts || nodes == null || namesPartitions())
            return counted;
        for (InetAddressAndPort node : nodes)
        {
            ReplicatedRanges ranges = isLocal ? ReplicatedRanges.ofWholeRing(command.metadata().partitioner) : replicated.get(node);
            if (ranges != null)
                counted.put(node, ranges);
        }
        return counted;
    }

    /**
     * @param ranked from a paging state
     * @return the words whose hashes it has
     */
    RankedText withWords(RankedText ranked)
    {
        RankedText best = ranked.best() == null ? ranked : ranked.best();
        if (canCache())
        {
            RecentAnswers.Key words = key(Question.WORDS, best);
            StatisticsAnswer known = RecentAnswers.instance.get(words);
            if (known != null)
                return ranked.withWords(known.words);
            StatisticsAnswer counts = RecentAnswers.instance.get(key(Question.STATISTICS, null));
            if (counts != null)
            {
                try
                {
                    RankedText weighted = RankedText.of(query, counts.statistics, false);
                    if (key(Question.WORDS, weighted).equals(words))
                        return ranked.best() == null ? weighted : weighted.withOtherWords();
                }
                catch (InvalidTextQueryException e)
                {
                    // the counts can be of another page
                }
            }
        }
        return ranked.withWords(answer(Question.WORDS, best).words);
    }

    /** Each range contributes one answer, either from the index of one full replica or from the ordinary pager. */
    public static OptionalLong count(PartitionRangeReadCommand command, ConsistencyLevel consistency, Dispatcher.RequestTime requestTime,
                                     ToLongFunction<PartitionRangeReadCommand> read)
    {
        ClientRangeRequestMetrics metrics = ClientRequestsMetricsProvider.instance.metrics(command.metadata().keyspace).rangeMetrics;
        List<AbstractBounds<PartitionPosition>> joined = new ArrayList<>();
        RequestSensors sensors;
        OptionalLong counted;
        try
        {
            List<ReplicaPlan.ForRangeRead> plans = RangeCommands.allReplicaPlans(command, consistency);
            if (plans.isEmpty())
                return OptionalLong.empty();
            for (ReplicaPlan.ForRangeRead plan : plans)
                if (plan.contacts().size() != 1 || !plan.contacts().get(0).isFull())
                    return OptionalLong.empty();

            sensors = StorageProxy.startRangeReadSensors(command);
            PageRequests requests = new PageRequests(command, requestTime, QueryInfoTracker.ReadTracker.NOOP);
            StatisticsRound round = new StatisticsRound(command, null, consistency, requests, requestTime, false);
            counted = round.count(plans, joined);
            AggregationQueryPager.checkTimeout(requestTime.baseTimeNanos(), DatabaseDescriptor.getAggregationRpcTimeout(NANOSECONDS), consistency);
        }
        catch (RequestExecutionException e)
        {
            RangeCommandIterator.recordFailure(metrics, command, e);
            throw e;
        }
        if (counted.isEmpty())
            return counted;

        // The ordinary pager records the latency and sensors of each page it reads.
        if (joined.isEmpty())
        {
            RangeCommandIterator.recordLatency(metrics, command, requestTime);
            CostCalculator.populateCostSensors(sensors);
            return counted;
        }

        long total = counted.getAsLong();
        for (AbstractBounds<PartitionPosition> range : joined)
            total += read.applyAsLong(command.forSubRange(range, false));
        return OptionalLong.of(total);
    }

    private OptionalLong count(List<ReplicaPlan.ForRangeRead> plans, List<AbstractBounds<PartitionPosition>> joined)
    {
        long total = 0;
        Set<AbstractBounds<PartitionPosition>> toRead = new HashSet<>();
        for (int attempt = 0; attempt < 2; attempt++)
        {
            Map<InetAddressAndPort, List<AbstractBounds<PartitionPosition>>> ranges = new LinkedHashMap<>();
            for (ReplicaPlan.ForRangeRead plan : plans)
            {
                Replica replica = plan.contacts().get(0);
                if (attempt > 0)
                {
                    if (!failures.containsKey(replica.endpoint()))
                        continue;
                    replica = plan.firstUncontactedCandidate(candidate -> candidate.isFull() && canAnswer(candidate));
                    if (replica == null)
                        throw failure();
                }
                ranges.computeIfAbsent(replica.endpoint(), key -> new ArrayList<>()).add(plan.range());
            }
            List<InetAddressAndPort> asked = new ArrayList<>(ranges.keySet());
            List<StatisticsAnswer> answers = ask(Question.EXACT_COUNT, null, asked, null, ranges);
            for (int i = 0; i < asked.size(); i++)
            {
                StatisticsAnswer answer = answers.get(i);
                if (answer == null)
                {
                    if (attempt > 0)
                        throw failure();
                    continue;
                }
                if (answer.filteredRows == StatisticsAnswer.NOT_COUNTED)
                    toRead.addAll(ranges.get(asked.get(i)));
                else
                    total += answer.filteredRows;
            }
            if (failures.isEmpty())
                break;
        }
        if (toRead.isEmpty())
            return OptionalLong.of(total);
        if (toRead.size() == plans.size())
            return OptionalLong.empty();

        // A pager can read adjacent ranges concurrently, but each gap costs another pager.
        for (int i = 0; i < plans.size(); i++)
        {
            AbstractBounds<PartitionPosition> first = plans.get(i).range();
            if (!toRead.contains(first))
                continue;
            if (joined.size() == FBUtilities.getAvailableProcessors())
            {
                Tracing.trace("Counting JSON documents by reading the whole ring because too many separate ranges need rows");
                return OptionalLong.empty();
            }
            AbstractBounds<PartitionPosition> last = first;
            while (!last.right.isMinimum() && i + 1 < plans.size() && toRead.contains(plans.get(i + 1).range()))
                last = plans.get(++i).range();
            joined.add(first == last ? first : first.withNewRight(last.right));
        }
        return OptionalLong.of(total);
    }

    private boolean canCache()
    {
        return !isLocal && RecentAnswers.validityNanos() > 0;
    }

    boolean namesPartitions()
    {
        return false;
    }

    final StatisticsAnswer answer(Question question, @Nullable RankedText ranked)
    {
        if (question == Question.FILTERED_ROWS && knownRows != null)
            return knownRows;
        RecentAnswers.Key key = canCache() ? key(question, ranked) : null;
        StatisticsAnswer known = key == null ? null : RecentAnswers.instance.get(key);
        if (known != null)
        {
            hasOldCounts |= question.isAboutCounts();
            return known;
        }
        if (question.isAboutCounts() && NarrowSearch.isPossible(AbstractJsonIndex.expression(command), namesPartitions()))
        {
            knownRows = key == null ? null : RecentAnswers.instance.get(key(Question.FILTERED_ROWS, null));
            countRows = knownRows == null && counted.isEmpty();
        }
        StatisticsAnswer sum;
        try
        {
            sum = ask(question, ranked);
        }
        catch (ReadFailureException e)
        {
            if (!requests.canAskOthers())
                throw e;
            Tracing.trace("A node can't search now, asking others for the {}", question);
            failures.putAll(e.failureReasonByEndpoint);
            requests = requests.again();
            nodes = null;
            sum = ask(question, ranked);
        }
        if (key != null && isComplete && (question != Question.WORDS || ranked.areKnown(sum.words)))
            RecentAnswers.instance.put(key, sum);
        return sum;
    }

    private RecentAnswers.Key key(Question question, @Nullable RankedText ranked)
    {
        JsonExpression expression = AbstractJsonIndex.expression(command);
        ByteBuffer content;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeUnsignedVInt32(consistency.code);
            writePartitions(out);
            // searches with other filters have the same counts
            if (question.isAboutCounts())
            {
                int start = out.getLength();
                TextQuery.serializer.serialize(query, out, MessagingService.current_version);
                hashOfSearch = Hashing.murmur3_128().hashBytes(out.buffer().position(start)).asInt();
            }
            else if (question == Question.WORDS)
                RankedText.stateSerializer.serialize(ranked, out, MessagingService.current_version);
            else
                AbstractBounds.rowPositionSerializer.serialize(command.dataRange().keyRange(), out, MessagingService.current_version);
            if (question == Question.FILTERED_ROWS)
                out.write(expression.filterKey());
            content = out.asNewBuffer();
        }
        catch (IOException e)
        {
            // written to memory
            throw new AssertionError(e);
        }
        return new RecentAnswers.Key(command.metadata().id, expression.getTargetIndex(), question, content);
    }

    /**
     * Writes the partitions that the query names to the key of an answer that is kept.
     */
    void writePartitions(DataOutputBuffer out) throws IOException
    {
        out.writeUnsignedVInt32(0);
    }

    StatisticsAnswer ask(Question question, @Nullable RankedText ranked)
    {
        if (nodes == null)
            chooseNodes();
        Map<InetAddressAndPort, StatisticsAnswer> answers = new LinkedHashMap<>();
        Set<InetAddressAndPort> asked = nodes;
        while (true)
        {
            ask(question, ranked, asked, answers);
            if (answers.keySet().containsAll(asked))
                break;
            if (isLocal)
                throw failure();
            asked = new LinkedHashSet<>(answers.keySet());
            addReplicas(asked);
            asked.removeAll(answers.keySet());
        }
        nodes = new LinkedHashSet<>(answers.keySet());
        if (!nodes.containsAll(counting))
            counting = oneOfEachRange(replica -> nodes.contains(replica.endpoint()));

        StatisticsAnswer sum = sum(answers);
        if (question != Question.WORDS || isLocal || ranked.areKnown(sum.words))
            return sum;
        // a replica that was asked for the page before can have the others
        answers.clear();
        ask(question, ranked, otherReplicas(), answers);
        for (StatisticsAnswer answer : answers.values())
            sum = sum.plusUnknownWords(answer);
        // a node that hasn't answered can have rows with the word
        if (!failures.isEmpty() && !ranked.areKnown(sum.words))
            throw failure();
        return sum;
    }

    private StatisticsAnswer sum(Map<InetAddressAndPort, StatisticsAnswer> answers)
    {
        StatisticsSum sum = new StatisticsSum();
        for (InetAddressAndPort node : counting)
            sum.add(answers.get(node));
        for (Map.Entry<InetAddressAndPort, StatisticsAnswer> answer : answers.entrySet())
        {
            if (!counting.contains(answer.getKey()))
                sum.addUnknownWords(answer.getValue());
        }
        return sum.get();
    }

    private void chooseNodes()
    {
        counting = isLocal ? Collections.singleton(FBUtilities.getBroadcastAddressAndPort()) : oneOfEachRange(this::canAnswer);
        nodes = new LinkedHashSet<>(counting);
        if (replicas > 1)
            addReplicas(nodes);
    }

    /**
     * Adds as many nodes as are missing for the replicas that are asked for each row.
     */
    private void addReplicas(Set<InetAddressAndPort> chosen)
    {
        RackPlans choice = new RackPlans();
        for (List<RangeCover.Range<InetAddressAndPort>> ranges : ranges(replicas, isInEachDatacenter, this::canAnswer))
            RangeCover.complete(ranges, chosen, nodes -> SearchScores.byScore(nodes, choice::score));
    }

    /**
     * @return those of racks that have each row once, so that all rows count equally often, or else a few that have every row
     */
    private Set<InetAddressAndPort> oneOfEachRange(Predicate<Replica> isEligible)
    {
        Set<InetAddressAndPort> chosen = new LinkedHashSet<>();
        for (List<RangeCover.Range<InetAddressAndPort>> ranges : ranges(1, false, isEligible))
        {
            RackPlans choice = new RackPlans();
            SortedMap<String, Set<InetAddressAndPort>> racks = RangeCover.wholeGroups(ranges, RackPlans::rack);
            if (racks.isEmpty())
                RangeCover.complete(ranges, chosen, nodes -> SearchScores.byScore(nodes, choice::score));
            else
                chosen.addAll(choice.countingRack(racks.values(), hashOfSearch()));
        }
        return chosen;
    }

    /**
     * By which a rack is chosen, so that all of them count for some searches. It isn't the coordinator's own rack, because equal searches through different
     * coordinators have to get the same weights. The racks can have different counts, and rows with nearly the same score would change places. That can only
     * happen when a rack is slow or full and another one counts in its place, whose answer is then kept as others are. All pages of a query keep the
     * weights of the first.
     *
     * @return the same for equal words on all nodes, whatever the filter, as searches with other filters share the counts
     */
    final int hashOfSearch()
    {
        if (query == null)
            return 0;
        if (hashOfSearch != null)
            return hashOfSearch;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TextQuery.serializer.serialize(query, out, MessagingService.current_version);
            hashOfSearch = Hashing.murmur3_128().hashBytes(out.buffer(false)).asInt();
            return hashOfSearch;
        }
        catch (IOException e)
        {
            // written to memory
            throw new AssertionError(e);
        }
    }

    /**
     * @return all replicas that can answer and haven't, of the local datacenter if the search reads only there
     */
    private Set<InetAddressAndPort> otherReplicas()
    {
        Set<InetAddressAndPort> others = new LinkedHashSet<>();
        for (Replica replica : ring().nodes())
        {
            if (nodes.contains(replica.endpoint()))
                continue;
            if (consistency.isDatacenterLocal() && !datacenter(replica).equals(DatabaseDescriptor.getLocalDataCenter()))
                continue;
            if (canAnswer(replica))
                others.add(replica.endpoint());
        }
        return others;
    }

    final boolean canAnswer(Replica replica)
    {
        return IFailureDetector.isReplicaAlive.test(replica) && !failures.containsKey(replica.endpoint()) && hasIndex(replica);
    }

    static String datacenter(Replica replica)
    {
        return DatabaseDescriptor.getEndpointSnitch().getDatacenter(replica);
    }

    /**
     * @return the same error for the client as if a node had refused the search
     */
    CassandraException tooExpensive()
    {
        // no node has refused it, as each has only ended its walk through the words
        new SearchTooExpensiveException("A node has too many words to look for those that are near to one of the search").report();
        ReadFailureException failure = new ReadFailureException(consistency, 0, 1, false, Collections.singletonMap(FBUtilities.getBroadcastAddressAndPort(),
                                                                                                                   RequestFailureReason.INDEX_SEARCH_TOO_EXPENSIVE));
        return ExpensiveSearch.explainWords(failure, command, true);
    }

    final ReadFailureException failure()
    {
        return new ReadFailureException(consistency, 0, 1, false, failures);
    }

    /**
     * @param replicas that are wanted for each row
     * @param isInEachDatacenter whether each datacenter has its own number of them
     * @return the token ranges in the order of the ring, each with the nodes that can answer for it, in the order of the ring, and how many of them are wanted.
     * The ranges of the local datacenter come first, and then those for which others have to give the replicas that it lacks. For a quorum in each datacenter
     * each one has its own
     */
    private Collection<List<RangeCover.Range<InetAddressAndPort>>> ranges(int replicas, boolean isInEachDatacenter, Predicate<Replica> isEligible)
    {
        RingReplicas ring = ring();
        List<Replica> nodes = ring.nodes();
        List<String> datacenters = new ArrayList<>();
        datacenters.add(DatabaseDescriptor.getLocalDataCenter());
        // of each node the place of its datacenter, or -1 if it can't answer
        int[] datacenterOf = new int[nodes.size()];
        boolean[] hasFailed = new boolean[nodes.size()];
        for (int node = 0; node < datacenterOf.length; node++)
        {
            Replica replica = nodes.get(node);
            hasFailed[node] = failures.containsKey(replica.endpoint());
            if (!isEligible.test(replica))
            {
                datacenterOf[node] = -1;
                continue;
            }
            String datacenter = datacenter(replica);
            if (!isInEachDatacenter && !datacenter.equals(datacenters.get(0)))
                datacenter = OTHER_DATACENTERS;
            if (!datacenters.contains(datacenter))
                datacenters.add(datacenter);
            datacenterOf[node] = datacenters.indexOf(datacenter);
        }
        if (consistency.isDatacenterLocal())
            datacenters = datacenters.subList(0, 1);
        int[] wantedOf = new int[datacenters.size()];
        List<List<RangeCover.Range<InetAddressAndPort>>> ranges = new ArrayList<>(wantedOf.length);
        for (int datacenter = 0; datacenter < wantedOf.length; datacenter++)
        {
            wantedOf[datacenter] = isInEachDatacenter ? ConsistencyLevel.localQuorumFor(replication(), datacenters.get(datacenter)) : replicas;
            ranges.add(new ArrayList<>());
        }

        int[] ofRange = new int[ring.maxReplicas()];
        for (int range = 0; range < ring.size(); range++)
        {
            int count = ring.copyReplicas(range, ofRange);
            int missing = replicas;
            for (int datacenter = 0; datacenter < wantedOf.length; datacenter++)
            {
                List<InetAddressAndPort> ofDatacenter = new ArrayList<>(count);
                for (int i = 0; i < count; i++)
                {
                    if (datacenterOf[ofRange[i]] == datacenter)
                        ofDatacenter.add(nodes.get(ofRange[i]).endpoint());
                }
                int wanted = Math.min(isInEachDatacenter ? wantedOf[datacenter] : missing, ofDatacenter.size());
                if (wanted == 0)
                    continue;
                missing -= wanted;
                ranges.get(datacenter).add(new RangeCover.Range<>(ofDatacenter, wanted));
            }
            if (missing > 0)
            {
                // the search itself fails if too few replicas are alive, but it can ask one that has failed here, whose words nobody would know
                for (int i = 0; i < count; i++)
                {
                    if (hasFailed[ofRange[i]])
                        throw failure();
                }
                isComplete = false;
            }
            if (missing == replicas)
                throw noReplica("the token range that ends at " + ring.end(range));
        }
        ranges.removeIf(List::isEmpty);
        return ranges;
    }

    private AbstractReplicationStrategy replication()
    {
        return Keyspace.open(command.metadata().keyspace).getReplicationStrategy();
    }

    /**
     * @return the same one for all questions, so that the nodes that are chosen for a range are also asked about it
     */
    private RingReplicas ring()
    {
        if (ring == null)
            ring = replication().getOrCreateRingReplicas();
        if (ring == null)
            throw noReplica("the ring");
        return ring;
    }

    final UnavailableException noReplica(String part)
    {
        return new UnavailableException("No live replica of " + part + " has the index, so the words of a search have no weights", consistency, 1, 0);
    }

    private boolean hasIndex(Replica replica)
    {
        Index index = command.indexQueryPlan().getFirst();
        return index.isQueryable(IndexStatusManager.instance.getIndexStatus(replica.endpoint(), command.metadata().keyspace, index.getIndexMetadata().name));
    }

    private void ask(Question question, @Nullable RankedText ranked, Set<InetAddressAndPort> nodes,
                     Map<InetAddressAndPort, StatisticsAnswer> answers)
    {
        List<InetAddressAndPort> asked = new ArrayList<>(nodes);
        if (!isLocal && !replicated.keySet().containsAll(nodes))
            addReplicatedRanges(nodes);
        List<StatisticsAnswer> given = ask(question, ranked, asked, null);
        for (int i = 0; i < given.size(); i++)
        {
            if (given.get(i) != null)
                answers.put(asked.get(i), given.get(i));
        }
    }

    /**
     * Each node is told which ranges it has, as it can know another ring. It leaves out the SSTables outside of them, as the search does.
     */
    private void addReplicatedRanges(Set<InetAddressAndPort> nodes)
    {
        List<Replica> ofRing = ring().nodes();
        boolean[] isAsked = new boolean[ofRing.size()];
        for (int node = 0; node < isAsked.length; node++)
            isAsked[node] = nodes.contains(ofRing.get(node).endpoint());
        ReplicatedRanges[] ranges = ring().replicatedRanges(isAsked);
        for (int node = 0; node < isAsked.length; node++)
        {
            if (isAsked[node])
                replicated.put(ofRing.get(node).endpoint(), ranges[node]);
        }
    }

    /**
     * @param nodes in which one can be several times
     * @param partitions that each of them is asked for, {@code null} for everything that they have
     * @return an answer for each of the nodes, {@code null} for one that has failed
     */
    final List<StatisticsAnswer> ask(Question question, @Nullable RankedText ranked, List<InetAddressAndPort> nodes,
                                     @Nullable List<NamedPartitions> partitions)
    {
        return ask(question, ranked, nodes, partitions, null);
    }

    private List<StatisticsAnswer> ask(Question question, @Nullable RankedText ranked, List<InetAddressAndPort> nodes,
                                       @Nullable List<NamedPartitions> partitions,
                                       @Nullable Map<InetAddressAndPort, List<AbstractBounds<PartitionPosition>>> ranges)
    {
        if (nodes.isEmpty())
            return Collections.emptyList();
        try
        {
            // Only one node may know a word of the paging state. Failures in earlier rounds can have used up the spare.
            if (question == Question.WORDS || !failures.isEmpty())
                requests.clearSpare();
            long[] before = new long[nodes.size()];
            List<Future<StatisticsAnswer>> asked = new ArrayList<>(nodes.size());
            List<StatisticsAnswer> answers = new ArrayList<>(nodes.size());
            int sent = 0;
            for (int i = 0; i < nodes.size(); i++)
            {
                InetAddressAndPort node = nodes.get(i);
                NamedPartitions named = partitions == null ? null : partitions.get(i);
                Long rows = question == Question.FILTERED_ROWS ? counted.get(Pair.create(node, named == null ? List.of() : named.keys)) : null;
                if (rows != null)
                {
                    if (rows == StatisticsAnswer.FILTER_TOO_EXPENSIVE)
                        throw new ReadFailureException(consistency, 0, 1, false, Collections.singletonMap(node, RequestFailureReason.INDEX_SEARCH_TOO_EXPENSIVE));
                    answers.add(new StatisticsAnswer(0, rows, null, null));
                    asked.add(null);
                    continue;
                }
                before[i] = requests.usedSteps(node);
                StatisticsRequest request = new StatisticsRequest(command, countRows, question, ranked, named, ranges == null ? null : ranges.get(node),
                                                                   named != null || ranges != null ? null : replicated.get(node),
                                                                   requests.page, before[i], requests.mayRefuse(deadline));
                answers.add(null);
                asked.add(requests.send(node, Verb.JSON_STATISTICS_REQ, request, () -> request.execute(node, approxTime.now(), deadline)));
                sent++;
            }
            if (sent == 0)
                return answers;
            Tracing.trace("Asking {} nodes for the {} of a search", sent, question);
            for (int i = 0; i < nodes.size(); i++)
            {
                Future<StatisticsAnswer> answer = asked.get(i);
                if (answer == null)
                    continue;
                if (!answer.awaitUntilThrowUncheckedOnInterrupt(deadline))
                    throw new ReadTimeoutException(consistency, 0, 1, false);
                if (answer.isSuccess())
                {
                    StatisticsAnswer received = answer.getNow();
                    requests.countSteps(nodes.get(i), received.usedSteps, before[i]);
                    if (question.isAboutCounts() && received.filteredRows != StatisticsAnswer.NOT_COUNTED)
                        counted.put(Pair.create(nodes.get(i), partitions == null ? List.of() : partitions.get(i).keys), received.filteredRows);
                    answers.set(i, question.isAboutCounts() ? new StatisticsAnswer(received.usedSteps, 0, received.statistics, null) : received);
                    continue;
                }
                requests.checkRefusal(consistency, 0, 1);
                RequestFailureReason reason = PageRequests.reason(answer.cause());
                if (reason == RequestFailureReason.TIMEOUT)
                    throw new ReadTimeoutException(consistency, 0, 1, false);
                failures.put(nodes.get(i), reason);
            }
            requests.finishRound(true);
            return answers;
        }
        catch (ReadFailureException e)
        {
            requests.stop(false);
            if (question == Question.EXACT_COUNT)
                throw e;
            throw question == Question.FILTERED_ROWS ? ExpensiveSearch.explainFilter(e, command) : ExpensiveSearch.explainWords(e, command, false);
        }
        catch (Throwable t)
        {
            requests.stop(t instanceof ReadTimeoutException);
            throw t;
        }
    }
}
