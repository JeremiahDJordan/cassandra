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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.reads.DataResolver;
import org.apache.cassandra.service.reads.ReadTrackingTransformation;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.service.reads.repair.ReadRepair;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.MonotonicClock;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * The coordinator's part of one page of a sorted query. It merges the lists of the nodes, each for all the token ranges
 * that the node answers for, by place. A key is decided on once every list has passed its place, and only then its row is
 * needed. One replica of each range sends it with the hit, as long as the rows aren't too large together. It is the one of
 * the page if all replicas of the range list the same row there. Otherwise the row is read from all of them, to be
 * reconciled and put at the place that the reconciled row has. Used by one thread.
 */
final class SortedPage
{
    private static final int MIN_BATCH_HITS = 10;
    private static final int MAX_BATCH_HITS = 1000;

    /** A token range with the replicas that answer for it. */
    private static final class TokenRange
    {
        ReplicaPlan.ForRangeRead plan;
        /** The contact that sends the rows with its hits: the nearest one, as messages to another rack can cross the zones of a cloud. */
        InetAddressAndPort sender;
        final Set<InetAddressAndPort> contacted = new HashSet<>();
        /** One for each contact of the plan, in the same order. */
        final List<NodeList> lists = new ArrayList<>();
        final Map<RowKey, Candidate> candidates = new HashMap<>();
        /** The keys that have been decided on, which happens once in a page. */
        final Set<RowKey> judged = new HashSet<>();
        /** The rows that a replica didn't list, since the range was started. */
        int differences;
        /** How often a replica had another row than the reconciled one. */
        final Map<InetAddressAndPort, Integer> behind = new HashMap<>();

        TokenRange(ReplicaPlan.ForRangeRead plan)
        {
            this.plan = plan;
        }
    }

    /** What a node has listed for its ranges together. */
    private static final class NodeList
    {
        final InetAddressAndPort node;
        /** In the order of the ring. */
        final List<TokenRange> ranges = new ArrayList<>();
        List<AbstractBounds<PartitionPosition>> bounds;
        /** Every hit up to here has arrived; {@code null} before the first batch. */
        @Nullable
        SortedPlace passed;
        boolean isComplete;
        int batchHits;
        /** Of the rows that the node can still send with its hits. */
        long rowBytes;

        NodeList(InetAddressAndPort node)
        {
            this.node = node;
        }

        /**
         * @return {@code null} for a range that has been given to other lists since the hit was asked for
         */
        @Nullable
        TokenRange rangeOf(RowKey key)
        {
            int index = RowKey.rangeOf(bounds, key.partitionKey);
            return index < 0 ? null : ranges.get(index);
        }
    }

    /** A key that at least one replica has listed. */
    private static final class Candidate
    {
        final TokenRange range;
        /** The earliest listing determines when to judge the key. A later listing can replace it on one contact. */
        SortedPlace place;
        final SearchBatch.Hit[] hits;
        SinglePartitionReadCommand read;
        ReadResponse[] rows;
        SearchBatch.Hit agreed;

        Candidate(TokenRange range, SortedPlace place)
        {
            this.range = range;
            this.place = place;
            this.hits = new SearchBatch.Hit[range.lists.size()];
        }

        RowKey key()
        {
            return place.key;
        }

        int missing()
        {
            int missing = 0;
            agreed = hits[0];
            for (SearchBatch.Hit hit : hits)
            {
                if (hit == null)
                {
                    missing++;
                    agreed = null;
                }
                else if (agreed != null && agreed != hit)
                {
                    if (!hit.place.equals(agreed.place) || !hit.digest.equals(agreed.digest))
                        agreed = null;
                    else if (hit.row != null)
                        agreed = hit;
                }
            }
            return missing;
        }
    }

    /** The first failure of a node, and what is asked for the ranges that need another one. */
    private static final class NodeFailure
    {
        final ReadFailureException exception;
        final Set<TokenRange> ranges = new LinkedHashSet<>();

        NodeFailure(ReadFailureException exception)
        {
            this.exception = exception;
        }
    }

    private static final class Result
    {
        final TokenRange range;
        final FilteredPartition row;

        Result(TokenRange range, FilteredPartition row)
        {
            this.range = range;
            this.row = row;
        }
    }

    private final PartitionRangeReadCommand command;
    private final JsonExpression expression;
    private final int fewRows;
    private final long foundWords;
    @Nullable
    private final SortedPlace start;
    /** The keys of rows that the page has already, which a change can have moved. They are left out. */
    private final Set<RowKey> given;
    private final int limit;
    private final ConsistencyLevel consistency;
    private final long deadline;
    private final PageRequests requests;
    /** What each node was asked for at last. */
    private final Map<InetAddressAndPort, Future<?>> lastAsked = new HashMap<>();
    private final int maxDifferences = CassandraRelevantProperties.JSON_INDEX_MAX_READS_OF_DIFFERENCES.getInt();
    /** Whether one node has everything, so that it can send the rows with their places. */
    private final boolean isOneReplica;
    /** A replacement can start several lists on the same node, one for each range. */
    private long unassignedRowBytes = ReplicaSearch.MAX_BATCH_BYTES;
    private final Comparator<SortedPlace> order;
    private final List<TokenRange> ranges = new ArrayList<>();
    private final Set<NodeList> lists = new LinkedHashSet<>();
    private final TreeMap<SortedPlace, Candidate> candidates;
    /** Also rows after places that aren't decided on yet. */
    private final TreeMap<SortedPlace, Result> results;

    /**
     * @param expression of the command, with the weights of the words if the order is that of a search
     * @param fewRows that the filter lets through on a node, or {@link NarrowSearch#NOT_FEW}
     * @param foundWords or {@link SearchRequest#UNKNOWN_WORDS}
     * @param start the place of the last row of the page before, {@code null} for the first page
     * @param limit the rows of the page
     */
    SortedPage(PartitionRangeReadCommand command, JsonExpression expression, int fewRows, long foundWords, @Nullable SortedPlace start, Set<RowKey> given, int limit,
               ConsistencyLevel consistency, List<ReplicaPlan.ForRangeRead> plans, PageRequests requests, long deadline)
    {
        this.command = command;
        this.expression = expression;
        this.fewRows = fewRows;
        this.foundWords = foundWords;
        this.start = start;
        this.given = given;
        this.limit = limit;
        this.consistency = consistency;
        this.deadline = deadline;
        this.requests = requests;
        this.order = SortedPlace.comparator(expression.query().sort().isDescending());
        this.candidates = new TreeMap<>(order);
        this.results = new TreeMap<>(order);
        this.isOneReplica = plans.size() == 1 && plans.get(0).contacts().size() == 1;
        for (ReplicaPlan.ForRangeRead plan : plans)
            ranges.add(new TokenRange(plan));
        startLists(ranges);
    }

    /**
     * Gives each contact of the ranges one list for all those of them that it answers for.
     */
    private void startLists(List<TokenRange> started)
    {
        Map<InetAddressAndPort, NodeList> byNode = new LinkedHashMap<>();
        for (TokenRange range : started)
        {
            range.lists.clear();
            range.sender = range.plan.contacts().get(0).endpoint();
            for (InetAddressAndPort node : range.plan.contacts().endpointList())
            {
                NodeList list = byNode.computeIfAbsent(node, NodeList::new);
                list.ranges.add(range);
                range.lists.add(list);
                range.contacted.add(node);
            }
        }
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Set<InetAddressAndPort> senders = new HashSet<>();
        for (TokenRange range : started)
        {
            if (!range.sender.equals(self))
                senders.add(range.sender);
        }
        long shareOfRows = Math.min(OutboundConnections.LARGE_MESSAGE_THRESHOLD, ReplicaSearch.MAX_BATCH_BYTES / Math.max(1, senders.size()));
        for (NodeList list : byNode.values())
        {
            if (list.node.equals(self))
                list.rowBytes = ReplicaSearch.MAX_BATCH_BYTES;
            else if (senders.contains(list.node))
            {
                list.rowBytes = Math.min(shareOfRows, unassignedRowBytes);
                unassignedRowBytes -= list.rowBytes;
            }
            // twice its share, as the hits aren't spread evenly; a node that reads the few rows of a filter reads all of them for each batch
            long share = fewRows != NarrowSearch.NOT_FEW ? limit : (2L * limit * list.ranges.size() + ranges.size() - 1) / ranges.size();
            list.batchHits = (int) Math.min(Math.min(limit, MAX_BATCH_HITS), Math.max(MIN_BATCH_HITS, share));
            lists.add(list);
        }
    }

    /**
     * @param add gets the rows of the page in order, fewer than the limit only if there are no more
     */
    void read(BiConsumer<SortedPlace, FilteredPartition> add)
    {
        try
        {
            readHits();
        }
        catch (Throwable t)
        {
            requests.stop(t instanceof ReadTimeoutException);
            throw t;
        }

        int left = limit;
        for (Map.Entry<SortedPlace, Result> entry : results.entrySet())
        {
            if (left-- == 0)
                break;
            add.accept(entry.getKey(), entry.getValue().row);
        }
    }

    private void readHits()
    {
        while (true)
        {
            List<Candidate> next = nextCandidates();
            if (!next.isEmpty())
            {
                judge(next);
                continue;
            }

            List<NodeList> behind = listsToContinue();
            if (behind.isEmpty())
                return;
            request(behind);
        }
    }

    /**
     * To be called once the rows have been read, if each range has one partition.
     */
    void checkReplicas()
    {
        for (TokenRange range : ranges)
            NamedPartitions.checkReplicas(command.metadata().keyspace, range.plan.range().right.getToken(), range.plan.contacts().endpoints(), consistency);
    }

    /**
     * @return the place of a row of the page, once it has been read
     */
    SortedPlace place(int position)
    {
        Iterator<SortedPlace> places = results.keySet().iterator();
        for (int i = 0; i < position; i++)
            places.next();
        return places.next();
    }

    /**
     * @return the candidates that every list has passed and that can still be in the page
     */
    private List<Candidate> nextCandidates()
    {
        SortedPlace passed = null;
        for (NodeList list : lists)
        {
            if (list.isComplete)
                continue;
            if (list.passed == null)
                return Collections.emptyList();
            if (passed == null || order.compare(list.passed, passed) < 0)
                passed = list.passed;
        }

        List<Candidate> next = new ArrayList<>();
        int rowsBefore = 0;
        Iterator<SortedPlace> resultPlaces = results.keySet().iterator();
        SortedPlace result = resultPlaces.hasNext() ? resultPlaces.next() : null;
        for (Candidate candidate : candidates.values())
        {
            while (result != null && order.compare(result, candidate.place) < 0)
            {
                rowsBefore++;
                result = resultPlaces.hasNext() ? resultPlaces.next() : null;
            }
            if (rowsBefore + next.size() >= limit || (passed != null && order.compare(candidate.place, passed) > 0))
                break;

            TokenRange range = candidate.range;
            int missing = candidate.missing();
            if (range.differences + missing > maxDifferences)
            {
                if (next.isEmpty())
                    replace(range, mostBehind(range),
                            new TooManyDifferencesException(consistency, range.lists.size(), range.plan.range().toString(), maxDifferences));
                break;
            }
            range.differences += missing;
            next.add(candidate);
        }
        return next;
    }

    /**
     * @return the lists that can still have a row of the page, after the candidates that all lists have passed are decided on
     */
    private List<NodeList> listsToContinue()
    {
        SortedPlace needed = candidates.isEmpty() ? null : candidates.firstKey();
        if (results.size() >= limit)
        {
            SortedPlace lastOfPage = place(limit - 1);
            if (needed == null || order.compare(lastOfPage, needed) < 0)
                needed = lastOfPage;
        }

        List<NodeList> behind = new ArrayList<>();
        for (NodeList list : lists)
        {
            if (list.isComplete || (list.passed != null && needed != null && order.compare(list.passed, needed) >= 0))
                continue;
            behind.add(list);
            if (behind.size() == RangeCommands.MAX_CONCURRENT_RANGE_REQUESTS)
                break;
        }
        return behind;
    }

    /**
     * @return the time from which a read repair that starts now has its timeout, so that it ends with the page at the latest
     */
    private Dispatcher.RequestTime timeOfReadRepair()
    {
        long latest = deadline - DatabaseDescriptor.getReadRpcTimeout(NANOSECONDS);
        return new Dispatcher.RequestTime(Math.min(MonotonicClock.Global.preciseTime.now(), latest));
    }

    private void request(List<NodeList> behind)
    {
        Tracing.trace("Requesting the next hits of a sorted query from {} nodes", behind.size());
        List<Future<SearchBatch>> batches = new ArrayList<>(behind.size());
        long[] before = new long[behind.size()];
        for (NodeList list : behind)
        {
            List<AbstractBounds<PartitionPosition>> bounds = new ArrayList<>(list.ranges.size());
            BitSet withRows = new BitSet(list.ranges.size());
            boolean needsDigests = false;
            for (TokenRange range : list.ranges)
            {
                needsDigests |= range.lists.size() > 1;
                withRows.set(bounds.size(), range.sender.equals(list.node) && list.rowBytes > 0);
                bounds.add(range.plan.range());
            }
            list.bounds = bounds;
            before[batches.size()] = requests.usedSteps(list.node);
            SearchRequest request = new SearchRequest(command.withUpdatedLimit(DataLimits.cqlLimits(list.batchHits)), bounds,
                                                      list.passed == null ? start : list.passed, expression.rankedText(), fewRows, foundWords, requests.page, before[batches.size()],
                                                      withRows, isOneReplica ? SearchRequest.ALL_ROWS : list.rowBytes, needsDigests, requests.mayRefuse(deadline));
            list.batchHits = Math.min(2 * list.batchHits, MAX_BATCH_HITS);
            Future<SearchBatch> batch = requests.send(list.node, Verb.JSON_SEARCH_REQ, request, () -> search(request, deadline));
            batches.add(batch);
            lastAsked.put(list.node, batch);
        }

        Map<InetAddressAndPort, NodeFailure> failures = new LinkedHashMap<>();
        for (int i = 0; i < behind.size(); i++)
        {
            NodeList list = behind.get(i);
            SearchBatch batch = await(batches.get(i), list.node, list.ranges, deadline, failures);
            if (batch == null)
                continue;
            requests.countSteps(list.node, batch.usedSteps, before[i]);
            add(list, batch);
        }
        requests.finishRound(true);
        replaceFailed(failures);
    }

    private static Future<ReplicaAnswer<SearchBatch>> search(SearchRequest request, long deadline)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        long now = approxTime.now();
        return request.rankedText != null ? ReplicaSearch.searchRanked(request, self, now, deadline) : read(() -> ReplicaSearch.searchByPath(request, self, now, deadline));
    }

    private static <T> Future<T> read(Supplier<T> local)
    {
        AsyncPromise<T> promise = new AsyncPromise<>();
        Stage.READ.execute(() -> NodeSearches.complete(promise, local));
        return promise;
    }

    /**
     * @return how many of the nodes have answered what they were asked for at last
     */
    private int countAnswers(List<NodeList> nodes)
    {
        int answers = 0;
        for (NodeList list : nodes)
        {
            Future<?> last = lastAsked.get(list.node);
            if (last != null && last.isSuccess())
                answers++;
        }
        return answers;
    }

    /**
     * @param asked the ranges that the answer is for
     * @param failures gets the node if it has failed, with these ranges
     * @return {@code null} if the node has failed
     */
    @Nullable
    private <T> T await(Future<T> answer, InetAddressAndPort node, Collection<TokenRange> asked, long deadline, Map<InetAddressAndPort, NodeFailure> failures)
    {
        List<NodeList> needed = asked.iterator().next().lists;
        int blockFor = needed.size();
        if (!answer.awaitUntilThrowUncheckedOnInterrupt(deadline))
            throw new ReadTimeoutException(consistency, countAnswers(needed), blockFor, false);
        if (answer.isSuccess())
            return answer.getNow();

        requests.checkRefusal(consistency, countAnswers(needed), blockFor);
        RequestFailureReason reason = PageRequests.reason(answer.cause());
        if (reason == RequestFailureReason.TIMEOUT)
            throw new ReadTimeoutException(consistency, countAnswers(needed), blockFor, false);
        ReadFailureException exception = new ReadFailureException(consistency, countAnswers(needed), blockFor, false, Collections.singletonMap(node, reason));
        exception.initCause(answer.cause());
        failures.computeIfAbsent(node, key -> new NodeFailure(exception)).ranges.addAll(asked);
        return null;
    }

    private void replaceFailed(Map<InetAddressAndPort, NodeFailure> failures)
    {
        for (Map.Entry<InetAddressAndPort, NodeFailure> failure : failures.entrySet())
        {
            for (TokenRange range : failure.getValue().ranges)
            {
                if (range.plan.contacts().endpoints().contains(failure.getKey()))
                    replace(range, failure.getKey(), failure.getValue().exception);
            }
        }
    }

    private void add(NodeList list, SearchBatch batch)
    {
        boolean local = list.node.equals(FBUtilities.getBroadcastAddressAndPort());
        if (local)
            list.rowBytes = Math.max(0, list.rowBytes - batch.localRowBytes);
        for (SearchBatch.Hit hit : batch.hits)
        {
            if (hit.row != null && !isOneReplica && !local)
                list.rowBytes = Math.max(0, list.rowBytes - ReadResponse.serializer.serializedSize(hit.row, MessagingService.current_version));
            TokenRange range = list.rangeOf(hit.place.key);
            if (range == null || range.judged.contains(hit.place.key))
                continue;

            Candidate candidate = range.candidates.get(hit.place.key);
            if (candidate == null)
            {
                candidate = new Candidate(range, hit.place);
                range.candidates.put(candidate.key(), candidate);
                candidates.put(candidate.place, candidate);
            }
            else if (order.compare(hit.place, candidate.place) < 0)
            {
                candidates.remove(candidate.place);
                candidate.place = hit.place;
                candidates.put(candidate.place, candidate);
            }
            candidate.hits[range.lists.indexOf(list)] = hit;
        }
        if (!batch.hits.isEmpty())
            list.passed = batch.hits.get(batch.hits.size() - 1).place;
        list.isComplete = batch.isLast;
    }

    private void judge(List<Candidate> next)
    {
        Map<InetAddressAndPort, List<Candidate>> reads = new LinkedHashMap<>();
        for (Candidate candidate : next)
        {
            candidates.remove(candidate.place);
            candidate.range.candidates.remove(candidate.key());
            candidate.range.judged.add(candidate.key());
            candidate.read = ReplicaSearch.readByKey(command, candidate.key());
            if (candidate.agreed != null && candidate.agreed.row != null)
            {
                put(candidate, candidate.agreed.place, trackedRow(candidate.agreed.row, candidate.read));
                continue;
            }
            candidate.rows = new ReadResponse[candidate.hits.length];
            if (candidate.agreed == null)
                readEverywhere(candidate, reads);
            else
                reads.computeIfAbsent(leastAsked(candidate.range, reads), node -> new ArrayList<>()).add(candidate);
        }
        Map<InetAddressAndPort, NodeFailure> failures = new LinkedHashMap<>();
        readRows(reads, failures);

        // one that has changed since it was listed is on one replica only, as far as is known
        reads.clear();
        List<Candidate> differing = new ArrayList<>();
        for (Candidate candidate : next)
        {
            if (candidate.agreed != null)
            {
                if (candidate.agreed.row != null)
                    continue;
                ReadResponse received = null;
                for (ReadResponse row : candidate.rows)
                {
                    if (row != null)
                        received = row;
                }
                if (received == null)
                    continue;
                if (received.digest(candidate.read).equals(candidate.agreed.digest))
                {
                    put(candidate, candidate.agreed.place, trackedRow(received, candidate.read));
                    continue;
                }
                readEverywhere(candidate, reads);
            }
            differing.add(candidate);
        }
        readRows(reads, failures);
        reconcile(differing);
        replaceFailed(failures);
    }

    private static void readEverywhere(Candidate candidate, Map<InetAddressAndPort, List<Candidate>> reads)
    {
        for (int i = 0; i < candidate.rows.length; i++)
        {
            if (candidate.rows[i] == null)
                reads.computeIfAbsent(candidate.range.lists.get(i).node, node -> new ArrayList<>()).add(candidate);
        }
    }

    private static InetAddressAndPort leastAsked(TokenRange range, Map<InetAddressAndPort, List<Candidate>> reads)
    {
        InetAddressAndPort least = null;
        int fewest = Integer.MAX_VALUE;
        for (NodeList list : range.lists)
        {
            int count = reads.getOrDefault(list.node, Collections.emptyList()).size();
            if (count < fewest)
            {
                least = list.node;
                fewest = count;
            }
        }
        return least;
    }

    /**
     * Reads the rows from the nodes, in one request for each node as long as the answers aren't too large.
     *
     * @param failures gets the nodes that have failed, whose candidates then lack the row
     */
    private void readRows(Map<InetAddressAndPort, List<Candidate>> reads, Map<InetAddressAndPort, NodeFailure> failures)
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Map<InetAddressAndPort, List<Candidate>> open = new LinkedHashMap<>(reads);
        Map<InetAddressAndPort, Integer> sizes = new HashMap<>();
        while (!open.isEmpty())
        {
            Tracing.trace("Requesting the rows of a sorted query from {} nodes", open.size());
            Map<InetAddressAndPort, Future<RowsBatch>> answers = new LinkedHashMap<>();
            long now = approxTime.now();
            for (Map.Entry<InetAddressAndPort, List<Candidate>> read : open.entrySet())
            {
                int size = Math.min(read.getValue().size(), sizes.getOrDefault(read.getKey(), Integer.MAX_VALUE));
                List<RowKey> keys = new ArrayList<>(size);
                for (int i = 0; i < size; i++)
                    keys.add(read.getValue().get(i).key());
                RowsRequest request = new RowsRequest(command, keys, requests.page, requests.usedSteps(read.getKey()));
                answers.put(read.getKey(), requests.send(read.getKey(), Verb.JSON_ROWS_REQ, request, () -> read(() -> ReplicaSearch.rows(request, self, now, deadline))));
            }

            lastAsked.putAll(answers);

            for (Map.Entry<InetAddressAndPort, Future<RowsBatch>> answer : answers.entrySet())
            {
                InetAddressAndPort node = answer.getKey();
                List<Candidate> asked = open.remove(node);
                Set<TokenRange> askedRanges = new LinkedHashSet<>();
                for (Candidate candidate : asked)
                    askedRanges.add(candidate.range);
                RowsBatch batch = await(answer.getValue(), node, askedRanges, deadline, failures);
                if (batch == null)
                    continue;
                requests.countSteps(node, batch.usedSteps, requests.usedSteps(node));
                for (int i = 0; i < batch.rows.size(); i++)
                {
                    Candidate candidate = asked.get(i);
                    for (int position = 0; position < candidate.range.lists.size(); position++)
                    {
                        if (candidate.range.lists.get(position).node.equals(node))
                        {
                            candidate.rows[position] = batch.rows.get(i);
                            break;
                        }
                    }
                }
                int received = batch.rows.size();
                if (received < asked.size())
                {
                    int sent = sizes.getOrDefault(node, asked.size());
                    sizes.put(node, received < sent ? received : 2 * received);
                    open.put(node, asked.subList(received, asked.size()));
                }
            }
            requests.finishRound(false);
        }
    }

    /**
     * Reconciles rows as any read by key does it, with the repair of the replicas. One that lacks the row of a node is
     * left out, as its range starts again.
     */
    private void reconcile(List<Candidate> differing)
    {
        List<ReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead>> repairs = new ArrayList<>(differing.size());
        for (Candidate candidate : differing)
        {
            ReplicaPlan.ForRangeRead plan = candidate.range.plan;
            if (Arrays.asList(candidate.rows).contains(null))
                continue;
            EndpointsForToken replicas = EndpointsForToken.natural(plan.replicationStrategy(), candidate.key().partitionKey.getToken())
                                                          .keep(plan.contacts().endpoints());
            // the ring has changed while the page was read
            if (replicas.size() < candidate.rows.length)
                throw UnavailableException.create(consistency, candidate.rows.length, replicas.size());

            ReplicaPlan.SharedForTokenRead tokenPlan = ReplicaPlan.shared(new ReplicaPlan.ForTokenRead(plan.keyspace(), plan.replicationStrategy(),
                                                                                                       consistency, replicas, replicas));
            Dispatcher.RequestTime repairTime = timeOfReadRepair();
            ReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead> repair = ReadRepair.create(candidate.read, tokenPlan, repairTime);
            repairs.add(repair);
            DataResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> resolver = new DataResolver<>(candidate.read, tokenPlan, repair, repairTime,
                                                                                                    requests.readTracker);
            for (int i = 0; i < candidate.rows.length; i++)
                resolver.preprocess(Message.remoteResponse(candidate.range.lists.get(i).node, Verb.READ_RSP, Collections.emptyMap(), candidate.rows[i]));

            FilteredPartition reconciled;
            try (PartitionIterator partitions = resolver.resolve())
            {
                reconciled = liveRow(partitions);
            }
            countBehind(candidate, reconciled);
            if (reconciled != null)
            {
                Row row = reconciled.getRow(candidate.key().clustering(command.metadata().comparator));
                put(candidate, expression.place(candidate.key(), row, command.nowInSec()), reconciled);
            }
        }
        for (ReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead> repair : repairs)
            repair.maybeSendAdditionalWrites();
        for (ReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead> repair : repairs)
            repair.awaitWrites();
    }

    private static void countBehind(Candidate candidate, @Nullable FilteredPartition reconciled)
    {
        Clustering<?> clustering = candidate.key().clustering(candidate.read.metadata().comparator);
        Row row = reconciled == null ? null : reconciled.getRow(clustering);
        for (int i = 0; i < candidate.rows.length; i++)
        {
            FilteredPartition own = liveRow(candidate.rows[i], candidate.read);
            if (own == null ? row != null : !own.getRow(clustering).equals(row))
                candidate.range.behind.merge(candidate.range.lists.get(i).node, 1, Integer::sum);
        }
    }

    /**
     * Puts a row at the place that it has, if that is after the start of the page.
     */
    private void put(Candidate candidate, @Nullable SortedPlace place, @Nullable FilteredPartition row)
    {
        if (row != null && place != null && (start == null || order.compare(place, start) > 0) && !given.contains(place.key))
            results.put(place, new Result(candidate.range, row));
    }

    /**
     * @param response the one that all replicas agree on
     */
    @Nullable
    private FilteredPartition trackedRow(ReadResponse response, SinglePartitionReadCommand read)
    {
        if (requests.readTracker == QueryInfoTracker.ReadTracker.NOOP)
            return liveRow(response, read);
        try (PartitionIterator partitions = UnfilteredPartitionIterators.filter(Transformation.apply(response.makeIterator(read), new ReadTrackingTransformation(requests.readTracker)), read.nowInSec()))
        {
            return liveRow(partitions);
        }
    }

    /**
     * @return what a client sees of a row, {@code null} for nothing
     */
    @Nullable
    private static FilteredPartition liveRow(ReadResponse response, SinglePartitionReadCommand read)
    {
        try (PartitionIterator partitions = UnfilteredPartitionIterators.filter(response.makeIterator(read), read.nowInSec()))
        {
            return liveRow(partitions);
        }
    }

    @Nullable
    private static FilteredPartition liveRow(PartitionIterator partitions)
    {
        if (!partitions.hasNext())
            return null;
        try (RowIterator partition = partitions.next())
        {
            FilteredPartition row = FilteredPartition.create(partition);
            return row.hasRows() ? row : null;
        }
    }

    private static InetAddressAndPort mostBehind(TokenRange range)
    {
        InetAddressAndPort most = null;
        for (InetAddressAndPort endpoint : range.plan.contacts().endpoints())
        {
            if (most == null || range.behind.getOrDefault(endpoint, 0) > range.behind.getOrDefault(most, 0))
                most = endpoint;
        }
        return most;
    }

    /**
     * Reads a range from the start of the page with another replica in the place of one, and drops what the range has
     * given so far.
     *
     * @param otherwise thrown when there is no replica that this page hasn't used
     */
    private void replace(TokenRange range, InetAddressAndPort endpoint, RuntimeException otherwise)
    {
        // each datacenter has its own quorum, so a replica of another one can't stand in
        Replica spare = null;
        if (consistency != ConsistencyLevel.EACH_QUORUM)
            spare = range.plan.firstUncontactedCandidate(replica -> !range.contacted.contains(replica.endpoint()));
        if (spare == null)
        {
            if (otherwise instanceof TooManyDifferencesException)
                ((TooManyDifferencesException) otherwise).report(command.metadata());
            throw otherwise;
        }

        Tracing.trace("Reading {} from {} instead of {}", range.plan.range(), spare, endpoint);
        Set<InetAddressAndPort> contacts = new HashSet<>(range.plan.contacts().endpoints());
        contacts.remove(endpoint);
        contacts.add(spare.endpoint());
        requests.clearSpare();
        range.plan = range.plan.withContacts(range.plan.readCandidates().keep(contacts));
        requests.readTracker.onReplicaPlan(range.plan);
        for (Candidate candidate : range.candidates.values())
            candidates.remove(candidate.place);
        results.values().removeIf(result -> result.range == range);
        range.candidates.clear();
        range.judged.clear();
        range.behind.clear();
        range.differences = 0;
        for (NodeList list : range.lists)
        {
            list.ranges.remove(range);
            if (list.ranges.isEmpty())
                lists.remove(list);
        }
        startLists(Collections.singletonList(range));
    }
}
