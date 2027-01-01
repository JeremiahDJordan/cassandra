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
package org.apache.cassandra.service.reads.sorted;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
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
import javax.annotation.Nullable;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.SortedReadResponse;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.AlwaysSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.DataResolver;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.ReadTrackingTransformation;
import org.apache.cassandra.service.reads.SpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.repair.ReadRepair;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.preciseTime;

/**
 * Reads a page of a query that an index orders from several replicas. Each replica lists its next hits for the token
 * ranges that it is asked for, and this merges the lists by the places of the hits. A row is decided on once every list
 * has passed its place. If all replicas of its range list it with the same digest, it is a row of the page. Otherwise it
 * is read from all of them by its key, reconciled as any other read, and put at the place that it has then.
 * <p>
 * Used by one thread.
 */
public final class SortedRead
{
    /** A replica is asked for this many times its part of the page, as the hits aren't spread evenly. */
    private static final int SHARE_FACTOR = 5;
    private static final int MIN_SHARE = 30;
    private static final long UNKNOWN_TOTAL = -1;

    /** Another replica would have as much to do. */
    private static final Set<RequestFailureReason> PASSED_LIMITS = EnumSet.of(RequestFailureReason.READ_TOO_MANY_TOMBSTONES,
                                                                              RequestFailureReason.READ_SIZE,
                                                                              RequestFailureReason.READ_TOO_MANY_INDEXES,
                                                                              RequestFailureReason.INDEX_SEARCH_TOO_EXPENSIVE);

    /** A node can't search now, which says nothing about the others. */
    private static final Set<RequestFailureReason> BUSY = EnumSet.of(RequestFailureReason.INDEX_TOO_MANY_SEARCHES,
                                                                     RequestFailureReason.INDEX_COMPARING_SSTABLES,
                                                                     RequestFailureReason.TIMEOUT);

    /** What the page knows of a token range once one of its rows was listed. */
    private static final class Progress
    {
        private final Map<RowKey, Candidate> candidates = new HashMap<>();
        /** The keys that were decided on, which happens once in a page. */
        private final Set<RowKey> judged = new HashSet<>();
        /** The rows that were read by key because a replica hadn't listed them. */
        private int differences;
        /** How often a replica had another row than the reconciled one. */
        private final Map<InetAddressAndPort, Integer> behind = new HashMap<>();
    }

    /** A token range or a named partition, with the replicas that answer for it. They come from the plan alone, as the ring can change during the read. */
    private static final class TokenRange
    {
        /** In the order of the ring. */
        private final int position;
        private final SortedReadPlan.Range plan;
        /** In the order of the plan, and then those that took the place of others. */
        private List<Replica> contacts;
        /** How many of the candidates of the plan were asked. */
        private int contacted;
        /** One for each contact, in the same order. The first one sends the rows with its hits, as it is the nearest. */
        private final List<NodeList> lists;
        /** One more than are needed, asked because others are slow. It takes the place of one that hasn't answered when it has. */
        @Nullable
        private NodeList extra;
        /** That of the list, and after an answer that wasn't needed the next one to ask. */
        @Nullable
        private Replica extraReplica;
        /** {@code null} until a row was listed, as most of the ranges of a large ring have none in the page. */
        @Nullable
        private Progress progress;
        /** Of a named partition, by the replica that has given its hits. */
        private long total = UNKNOWN_TOTAL;
        /** The bytes of its rows, which the page gets back if the range is read again. */
        private long rowBytes;

        private TokenRange(int position, SortedReadPlan.Range plan)
        {
            this.position = position;
            this.plan = plan;
            this.contacted = plan.replicas.contacts;
            this.contacts = plan.replicas.candidates.subList(0, contacted);
            this.lists = new ArrayList<>(contacted);
        }

        private Progress progress()
        {
            if (progress == null)
                progress = new Progress();
            return progress;
        }

        private boolean isReadingRows()
        {
            for (Candidate candidate : progress().candidates.values())
            {
                if (candidate.isRead)
                    return true;
            }
            return false;
        }

        private AbstractBounds<PartitionPosition> bounds()
        {
            return plan.bounds;
        }
    }

    /** What a replica has listed for its ranges together. */
    private final class NodeList
    {
        private final InetAddressAndPort node;
        /** In the order of the ring. */
        private final List<TokenRange> ranges = new ArrayList<>();
        private final List<AbstractBounds<PartitionPosition>> bounds = new ArrayList<>();
        /** Every hit up to here has arrived, {@code null} before the first ones. */
        @Nullable
        private SortedPlace passed;
        private boolean isComplete;
        private boolean isAsked;
        /** How many hits the last request wanted. */
        private int asked;
        /** Of its token ranges together, which are that many. */
        private long total = UNKNOWN_TOTAL;
        private int rangesInTotal;
        /** For the rows of the open request, which the page can't use for others. */
        private long rowBytes;
        /** Those that it was asked for as one more replica than are needed. They aren't among its ranges. */
        private final List<TokenRange> extraRanges = new ArrayList<>();

        private NodeList(InetAddressAndPort node)
        {
            this.node = node;
        }

        /**
         * @return {@code null} for a range that was given to another replica since the hit was asked for
         */
        @Nullable
        private TokenRange rangeOf(DecoratedKey key)
        {
            int index = RowKey.rangeOf(bounds, key);
            return index < 0 ? null : ranges.get(index);
        }

        private boolean hasAnswered()
        {
            return passed != null || isComplete;
        }

        private void add(TokenRange range)
        {
            int place = 0;
            while (place < ranges.size() && ranges.get(place).position < range.position)
                place++;
            ranges.add(place, range);
            bounds.add(place, range.bounds());
        }

        private void remove(TokenRange range)
        {
            bounds.remove(ranges.indexOf(range));
            ranges.remove(range);
        }
    }

    /** A row that at least one replica has listed. */
    private static final class Candidate
    {
        private final TokenRange range;
        private final RowKey key;
        /** The first one of the lists. */
        private SortedPlace place;
        /** In the order of the lists of the range. */
        private final SortedReadResponse.Hit[] hits;
        /** By key, in the same order, once the row is asked for. */
        private final ReadResponse[] rows;
        private boolean isRead;

        private Candidate(TokenRange range, SortedPlace place)
        {
            this.range = range;
            this.key = place.key;
            this.place = place;
            this.hits = new SortedReadResponse.Hit[range.lists.size()];
            this.rows = new ReadResponse[range.lists.size()];
        }

        private boolean isMissing()
        {
            return Arrays.asList(hits).contains(null);
        }

        /**
         * @return whether all replicas have the same row, whose place is that of the first one
         */
        private boolean isCertain()
        {
            for (SortedReadResponse.Hit hit : hits)
            {
                if (hit == null || hits.length > 1 && !hit.digest.equals(hits[0].digest))
                    return false;
            }
            return true;
        }
    }

    private static final class Result
    {
        private final TokenRange range;
        private final FilteredPartition row;

        private Result(TokenRange range, FilteredPartition row)
        {
            this.range = range;
            this.row = row;
        }
    }

    /** Counts rows in their order, of each partition only as many as the query wants. */
    private final class PageRows
    {
        private final Map<DecoratedKey, Integer> ofPartitions = new HashMap<>();
        private int count;

        private boolean hasRoom(RowKey key)
        {
            return perPartitionLimit >= limit || ofPartitions.getOrDefault(key.partitionKey, 0) < perPartitionLimit;
        }

        /**
         * @return {@code false} if the partition has enough rows before this one
         */
        private boolean add(RowKey key)
        {
            if (!hasRoom(key))
                return false;
            if (perPartitionLimit < limit)
                ofPartitions.merge(key.partitionKey, 1, Integer::sum);
            count++;
            return true;
        }
    }

    private final class HitsRequest extends SortedReadRequests.Request
    {
        private final NodeList list;

        private HitsRequest(NodeList list, SortedReadCommand command)
        {
            requests.super(list.node, command);
            this.list = list;
        }
    }

    private final class RowsRequest extends SortedReadRequests.Request
    {
        private final List<Candidate> candidates;

        private RowsRequest(InetAddressAndPort node, List<Candidate> candidates, SortedReadCommand command)
        {
            requests.super(node, command);
            this.candidates = candidates;
        }
    }

    private final ReadCommand query;
    private final SortedOrder order;
    private final Comparator<SortedPlace> places;
    /** That the client has already, so they are left out. */
    private final Set<RowKey> given;
    /** Without the order, for reconciled rows. */
    private final RowFilter filter;
    /** Whether each range is a partition that the query names. */
    private final boolean areNamed;
    private final SortedReadPlan plan;
    @Nullable
    private final SortedPlace start;
    private final int limit;
    /** Of {@code PER PARTITION LIMIT}. */
    private final int perPartitionLimit;
    private final ConsistencyLevel consistency;
    private final Dispatcher.RequestTime requestTime;
    private final QueryInfoTracker.ReadTracker readTracker;
    private final SortedReadRequests requests;
    /** When spare replicas are asked beside the slow ones, {@link Long#MAX_VALUE} for never. */
    private long retryTime;
    private boolean hasRetried;
    private boolean wantsTotal;
    private final int digestVersion;
    private final int maxDifferences = CassandraRelevantProperties.SORTED_READS_MAX_READS_OF_DIFFERENCES.getInt();
    private final InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();

    private final List<TokenRange> ranges = new ArrayList<>();
    private final Set<NodeList> lists = new LinkedHashSet<>();
    /** Not decided on yet, with those whose rows are being read. */
    private final TreeMap<SortedPlace, Candidate> candidates;
    private final TreeMap<SortedPlace, Result> results;
    /** Of the slowest request for hits to each node. */
    private final Map<InetAddressAndPort, Long> answerTimes = new HashMap<>();
    /** That all replicas have read for the page and not given. */
    private long rowsLeftOut;
    /** Waits for the requests of the same step to other replicas. */
    @Nullable
    private SortedReadRequests.Request local;
    private final long maxRowBytes = DatabaseDescriptor.getInternodeMaxMessageSizeInBytes() / 8;
    /** Without those that the open requests can still bring. Below 0 if the page needs more rows by key. */
    private long rowBytesLeft = maxRowBytes;

    /**
     * @param query a read of token ranges, or that of one of the partitions if the query names them
     * @param order that of the index, with what it has found out for the query
     * @param start the place of the last row of the page before, {@code null} for the first page
     * @param given the rows that the client has already although they come after the start
     * @param limit the rows of the page
     */
    public SortedRead(ReadCommand query, SortedOrder order, SortedReadPlan plan, @Nullable SortedPlace start, Set<RowKey> given, int limit, ConsistencyLevel consistency,
                      Dispatcher.RequestTime requestTime, long deadline, QueryInfoTracker.ReadTracker readTracker)
    {
        this.query = query;
        this.order = order;
        this.places = order.comparator();
        this.candidates = new TreeMap<>(places);
        this.results = new TreeMap<>(places);
        this.given = given;
        this.filter = query.rowFilter().withoutOrderingExpressions();
        this.areNamed = query instanceof SinglePartitionReadCommand;
        this.plan = plan;
        this.start = start;
        this.limit = limit;
        this.perPartitionLimit = query.limits().perPartitionCount();
        this.consistency = consistency;
        this.requestTime = requestTime;
        this.readTracker = readTracker;
        this.requests = new SortedReadRequests(query, requestTime, deadline);
        this.retryTime = areNamed ? retryTime() : Long.MAX_VALUE;
        this.digestVersion = digestVersion(plan);
        for (SortedReadPlan.Range range : plan.ranges)
            ranges.add(new TokenRange(ranges.size(), range));
        startLists(ranges);
    }

    /**
     * Asks for the number of all rows that match, too. Only for the first page, and for levels that read one replica.
     */
    SortedRead withTotal()
    {
        wantsTotal = true;
        return this;
    }

    /**
     * @return the number of all rows that match, after they were read
     */
    long total()
    {
        long total = 0;
        if (areNamed)
        {
            for (TokenRange range : ranges)
                total += checked(range.total, true);
            return total;
        }
        for (NodeList list : lists)
            total += checked(list.total, list.rangesInTotal == list.ranges.size());
        return total;
    }

    private long checked(long total, boolean isOfAll)
    {
        if (total == UNKNOWN_TOTAL || !isOfAll)
            throw new ReadFailureException(consistency, 0, 1, false, Collections.emptyMap());
        return total;
    }

    /**
     * @param add gets the rows of the page in their order, fewer than the limit only if there are no more
     */
    public void read(BiConsumer<SortedPlace, FilteredPartition> add)
    {
        if (readTracker != QueryInfoTracker.ReadTracker.NOOP)
        {
            for (TokenRange range : ranges)
                readTracker.onReplicaPlan(replicaPlan(range));
        }
        try
        {
            while (true)
            {
                decide();
                if (!requestHits() && !waitsForRows())
                    break;
                runLocal();
                SortedReadRequests.Request answer = requests.next(retryTime);
                if (answer != null)
                    handle(answer);
                else if (retryTime != Long.MAX_VALUE)
                    retrySlowLists();
                else
                    throw timeoutOfPage();
            }
            checkReplicas();
            SearchScores.instance.record(answerTimes);
        }
        finally
        {
            requests.stop();
            requests.tellUsage();
            Tracing.trace("The replicas have read {} rows that they left out", rowsLeftOut);
        }

        PageRows page = new PageRows();
        for (Map.Entry<SortedPlace, Result> result : results.entrySet())
        {
            if (page.count == limit)
                break;
            if (page.add(result.getKey().key))
                add.accept(result.getKey(), result.getValue().row);
        }
    }

    /**
     * @return the plan with the replicas that have given the hits, for the next read of the same page
     */
    SortedReadPlan plan()
    {
        boolean isChanged = false;
        List<SortedReadPlan.Range> used = new ArrayList<>(ranges.size());
        for (TokenRange range : ranges)
        {
            SortedReadPlan.Replicas planned = range.plan.replicas;
            if (range.contacts.equals(planned.candidates.subList(0, planned.contacts)))
            {
                used.add(range.plan);
                continue;
            }
            isChanged = true;
            Set<Replica> candidates = new LinkedHashSet<>(range.contacts);
            candidates.addAll(planned.candidates);
            used.add(new SortedReadPlan.Range(range.bounds(), new SortedReadPlan.Replicas(new ArrayList<>(candidates), planned.contacts)));
        }
        return isChanged ? new SortedReadPlan(plan.keyspace, plan.replicationStrategy, plan.ringVersion, used, plan.candidates) : plan;
    }

    /**
     * A node that has given a token range away can have removed its rows, and then says that there are none. So the page
     * fails if a replica that it has read doesn't have all of its ranges any more.
     */
    private void checkReplicas()
    {
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        if (ring.getRingVersion() == plan.ringVersion && plan.keyspace.getReplicationStrategy() == plan.replicationStrategy)
            return;

        List<Token> ends = ring.sortedTokens();
        for (TokenRange range : ranges)
        {
            // the replicas of the last token are those after the last end within the range, too
            checkReplicas(range, range.bounds().right.getToken());
            PartitionPosition right = range.bounds().right;
            int first = Collections.binarySearch(ends, range.bounds().left.getToken());
            for (int i = first < 0 ? -first - 1 : first; i < ends.size(); i++)
            {
                PartitionPosition end = ends.get(i).maxKeyBound();
                if (!right.isMinimum() && end.compareTo(right) > 0)
                    break;
                if (range.bounds().contains(end))
                    checkReplicas(range, ends.get(i));
            }
        }
    }

    private void checkReplicas(TokenRange range, Token token)
    {
        EndpointsForToken replicas = plan.keyspace.getReplicationStrategy().getNaturalReplicasForToken(token);
        int remaining = 0;
        for (NodeList list : range.lists)
            remaining += replicas.endpoints().contains(list.node) ? 1 : 0;
        if (remaining < range.lists.size())
            throw UnavailableException.create(consistency, range.lists.size(), remaining);
    }

    /**
     * Gives each contact of the ranges one list for all those of them that it answers for.
     */
    private void startLists(List<TokenRange> started)
    {
        // those of a failed read of rows come in the order of the rows
        List<TokenRange> inRing = new ArrayList<>(started);
        inRing.sort(Comparator.comparingInt(range -> range.position));
        Map<InetAddressAndPort, NodeList> byNode = new LinkedHashMap<>();
        for (TokenRange range : inRing)
        {
            range.lists.clear();
            for (Replica contact : range.contacts)
            {
                NodeList list = byNode.computeIfAbsent(contact.endpoint(), NodeList::new);
                list.add(range);
                range.lists.add(list);
            }
        }
        lists.addAll(byNode.values());
    }

    /**
     * Decides on the candidates that every list has passed and that can still be in the page, or asks for their rows.
     */
    private void decide()
    {
        while (decideOnce())
        {
            // a row can be left out, as its place is before the start of the page, and leaves room for another candidate
        }
    }

    /**
     * @return whether candidates were decided on
     */
    private boolean decideOnce()
    {
        SortedPlace passed = null;
        for (NodeList list : lists)
        {
            if (list.isComplete)
                continue;
            if (list.passed == null)
                return false;
            if (passed == null || places.compare(list.passed, passed) < 0)
                passed = list.passed;
        }

        List<Candidate> certain = new ArrayList<>();
        Map<InetAddressAndPort, List<Candidate>> reads = new LinkedHashMap<>();
        PageRows decided = new PageRows();
        // with the candidates, as each of them can be a row of the page
        PageRows possible = new PageRows();
        List<Candidate> unwanted = new ArrayList<>();
        TokenRange tooDifferent = null;
        Iterator<SortedPlace> resultPlaces = results.keySet().iterator();
        SortedPlace result = resultPlaces.hasNext() ? resultPlaces.next() : null;
        for (Candidate candidate : candidates.values())
        {
            while (result != null && places.compare(result, candidate.place) < 0)
            {
                decided.add(result.key);
                possible.add(result.key);
                result = resultPlaces.hasNext() ? resultPlaces.next() : null;
            }
            if (possible.count >= limit || passed != null && places.compare(candidate.place, passed) > 0)
                break;
            if (!candidate.isRead && !decided.hasRoom(candidate.key))
            {
                unwanted.add(candidate);
                continue;
            }
            // one that isn't possible now can be once those before it are decided on
            if (!possible.add(candidate.key) || candidate.isRead)
                continue;

            if (candidate.isMissing())
            {
                if (candidate.range.progress().differences >= maxDifferences)
                {
                    // the rows that are being read tell which replica to replace
                    if (certain.isEmpty() && reads.isEmpty() && !candidate.range.isReadingRows())
                        tooDifferent = candidate.range;
                    break;
                }
                candidate.range.progress().differences++;
            }
            candidate.isRead = true;
            if (!candidate.isCertain())
            {
                for (NodeList list : candidate.range.lists)
                    reads.computeIfAbsent(list.node, node -> new ArrayList<>()).add(candidate);
            }
            else if (candidate.hits[0].row == null)
            {
                reads.computeIfAbsent(candidate.range.lists.get(0).node, node -> new ArrayList<>()).add(candidate);
            }
            else
            {
                certain.add(candidate);
            }
        }
        for (Candidate candidate : unwanted)
            put(candidate, null, null);
        for (Candidate candidate : certain)
            put(candidate, candidate.hits[0].place, liveRow(candidate, candidate.hits[0].row, readTracker));
        requestRows(reads);
        if (tooDifferent != null)
            replaceMostBehind(tooDifferent);
        return !certain.isEmpty() || !unwanted.isEmpty();
    }

    /**
     * @return whether the row of a candidate that can be in the page is being read
     */
    private boolean waitsForRows()
    {
        SortedPlace last = lastOfPage();
        for (Candidate candidate : candidates.values())
        {
            if (last != null && places.compare(candidate.place, last) > 0)
                return false;
            if (candidate.isRead)
                return true;
        }
        return false;
    }

    /**
     * @return the place of the last row of the page as far as it is known, or {@code null} if rows are missing
     */
    @Nullable
    private SortedPlace lastOfPage()
    {
        if (results.size() < limit)
            return null;
        PageRows page = new PageRows();
        for (SortedPlace place : results.keySet())
        {
            page.add(place.key);
            if (page.count == limit)
                return place;
        }
        return null;
    }

    /**
     * Puts a row at the place that it has, if that is after the start of the page.
     */
    private void put(Candidate candidate, @Nullable SortedPlace place, @Nullable FilteredPartition row)
    {
        candidates.remove(candidate.place);
        candidate.range.progress().candidates.remove(candidate.key);
        candidate.range.progress().judged.add(candidate.key);
        if (row != null && place != null && (start == null || places.compare(place, start) > 0))
            results.put(place, new Result(candidate.range, row));
    }

    /**
     * Asks the lists that can still have a row of the page.
     *
     * @return whether the page waits for one of them
     */
    private boolean requestHits()
    {
        SortedPlace needed = candidates.isEmpty() ? null : candidates.firstKey();
        SortedPlace last = lastOfPage();
        if (last != null && (needed == null || places.compare(last, needed) < 0))
            needed = last;

        boolean isWaiting = false;
        List<NodeList> behind = new ArrayList<>();
        for (NodeList list : lists)
        {
            if (list.isComplete || list.passed != null && needed != null && places.compare(list.passed, needed) >= 0)
                continue;
            isWaiting = true;
            if (list.isAsked)
                continue;
            behind.add(list);
        }
        request(behind);
        return isWaiting;
    }

    private void request(List<NodeList> behind)
    {
        if (behind.isEmpty())
            return;

        Tracing.trace("Requesting the next hits of a sorted read from {} replicas", behind.size());
        int senders = 0;
        for (NodeList list : behind)
            senders += sendsRows(list) ? 1 : 0;
        long bytesOfList = Math.max(0, rowBytesLeft) / Math.max(1, senders);
        for (NodeList list : behind)
        {
            list.isAsked = true;
            HitsRequest request = new HitsRequest(list, hitsCommand(list, sendsRows(list) ? bytesOfList : 0));
            list.rowBytes = list.node.equals(self) ? 0 : request.command.maxRowBytes();
            send(request);
        }
    }

    private int rowsUntil(SortedPlace place)
    {
        PageRows page = new PageRows();
        for (SortedPlace result : results.headMap(place, true).keySet())
            page.add(result.key);
        for (SortedPlace candidate : candidates.headMap(place, true).keySet())
            page.add(candidate.key);
        return page.count;
    }

    private static boolean sendsRows(NodeList list)
    {
        for (TokenRange range : list.ranges)
        {
            if (sendsRows(range, list))
                return true;
        }
        return false;
    }

    private static boolean sendsRows(TokenRange range, NodeList list)
    {
        NodeList first = range.lists.get(0);
        return first == list || range.extra == list && !first.hasAnswered();
    }

    private SortedReadCommand hitsCommand(NodeList list, long maxRowBytes)
    {
        // a list that ended too early is asked for all that can be missing after it
        long share = list.passed == null ? ((long) SHARE_FACTOR * limit * list.ranges.size() + ranges.size() - 1) / ranges.size()
                                         : limit - rowsUntil(list.passed);
        SortedPlace after = list.passed == null ? start : list.passed;

        boolean needsDigests = false;
        BitSet withRows = new BitSet(list.ranges.size());
        for (int i = 0; i < list.ranges.size(); i++)
        {
            TokenRange range = list.ranges.get(i);
            needsDigests |= range.lists.size() > 1;
            withRows.set(i, sendsRows(range, list));
        }
        int digestVersion = needsDigests ? this.digestVersion : 0;

        int hits = (int) Math.min(limit, Math.max(MIN_SHARE, share));
        // Most of them can be in partitions that have enough rows, so each request wants more than the one before. Without
        // digests, a replica leaves out such rows by itself within an answer.
        if (perPartitionLimit < limit && (needsDigests || list.asked > 0))
            hits = (int) Math.min(query.limits().count(), Math.max(Math.max(MIN_SHARE, share), 2L * list.asked));
        list.asked = hits;

        if (areNamed)
        {
            List<DecoratedKey> partitions = new ArrayList<>(list.ranges.size());
            for (TokenRange range : list.ranges)
                partitions.add((DecoratedKey) range.bounds().left);
            return withOrder(list, SortedReadCommand.hitsOfPartitions(query, partitions, ((SinglePartitionReadCommand) query).clusteringIndexFilter(), withRows,
                                                                      hits, after, maxRowBytes, digestVersion, requests.page));
        }

        ReplicatedRanges asked = list.ranges.size() == ranges.size() ? null : new ReplicatedRanges();
        ReplicatedRanges askedWithRows = maxRowBytes == 0 || withRows.cardinality() == list.ranges.size() ? null : new ReplicatedRanges();
        for (int i = 0; i < list.ranges.size(); i++)
        {
            if (asked != null)
                asked.add(list.ranges.get(i).bounds());
            if (askedWithRows != null && withRows.get(i))
                askedWithRows.add(list.ranges.get(i).bounds());
        }
        return withOrder(list, SortedReadCommand.hitsOfRanges(query, ((PartitionRangeReadCommand) query).dataRange(), asked, askedWithRows,
                                                              hits, after, maxRowBytes, digestVersion, requests.page));
    }

    private SortedReadCommand withOrder(NodeList list, SortedReadCommand command)
    {
        SortedReadCommand ordered = order.slots() == 0 ? command : command.withOrder(order.forReplica(list.node, list.bounds), mayRefuse(list));
        return wantsTotal && list.passed == null ? ordered.withTotal() : ordered;
    }

    /**
     * @return whether others can answer in time if the node is busy
     */
    private boolean mayRefuse(NodeList list)
    {
        if (requests.deadline - preciseTime.now() <= MILLISECONDS.toNanos(2 * RankedReads.MAX_WAIT_MILLIS))
            return false;
        for (TokenRange range : list.ranges)
        {
            if (!hasSpare(range))
                return false;
        }
        return true;
    }

    private boolean hasSpare(TokenRange range)
    {
        // each datacenter has its own quorum, so a replica of another one can't stand in
        return range.extraReplica != null || consistency != ConsistencyLevel.EACH_QUORUM && range.contacted < range.plan.replicas.candidates.size();
    }

    /**
     * New nodes know how to make older digests, but not the other way round. All digests of a page are compared with each
     * other, so they have the version of the earliest replica that can be asked.
     */
    private static int digestVersion(SortedReadPlan plan)
    {
        int version = MessagingService.current_version;
        for (InetAddressAndPort node : plan.candidates)
            version = Math.min(version, MessagingService.instance().versions.get(node));
        return version;
    }

    private void requestRows(Map<InetAddressAndPort, List<Candidate>> reads)
    {
        // the page needs these rows, so there is always room for some
        long maxBytes = Math.max(maxRowBytes / 64, rowBytesLeft / Math.max(1, reads.size()));
        for (Map.Entry<InetAddressAndPort, List<Candidate>> read : reads.entrySet())
            requestRows(read.getKey(), read.getValue(), maxBytes);
    }

    private void requestRows(InetAddressAndPort node, List<Candidate> asked, long maxBytes)
    {
        Tracing.trace("Requesting {} rows of a sorted read from {}", asked.size(), node);
        // the rest is asked for with the answer, as if its rows hadn't fitted
        List<RowKey> keys = new ArrayList<>(asked.size());
        long keyBytes = 0;
        for (int i = 0; i < asked.size() && keyBytes < maxRowBytes; i++)
        {
            keys.add(asked.get(i).key);
            keyBytes += asked.get(i).key.serializedSize();
        }
        send(new RowsRequest(node, asked, SortedReadCommand.rows(query, keys, maxBytes, requests.page)));
    }

    private void countRow(TokenRange range, InetAddressAndPort node, ReadResponse row)
    {
        if (node.equals(self))
            return;
        long bytes = ReadResponse.serializer.serializedSize(row, MessagingService.current_version);
        rowBytesLeft -= bytes;
        range.rowBytes += bytes;
    }

    private void send(SortedReadRequests.Request request)
    {
        if (!request.node.equals(self))
        {
            rowBytesLeft -= request.command.maxRowBytes();
            requests.send(request);
        }
        else if (local == null)
            local = request;
        else
        {
            requests.run(local);
            local = request;
        }
    }

    private void runLocal()
    {
        SortedReadRequests.Request request = local;
        local = null;
        if (request != null)
            requests.run(request);
    }

    private void handle(SortedReadRequests.Request answer)
    {
        SortedReadResponse response = answer.response();
        if (response != null)
            rowsLeftOut += response.rowsLeftOut;
        if (answer instanceof HitsRequest)
        {
            NodeList list = ((HitsRequest) answer).list;
            releaseRowBytes(list);
            list.isAsked = false;
            if (response != null)
                answerTimes.merge(answer.node, answer.elapsedNanos(), Math::max);
            else if (BUSY.contains(answer.failure()))
                SearchScores.instance.onFailure(answer.node);
            if (!list.hasAnswered())
                countFirst(list, response != null && (response.isLast || !response.hits.isEmpty()));
            // all its ranges have other replicas now
            if (!lists.contains(list))
                return;
            // a list that isn't the last part has at least one hit
            if (response == null || response.hits.isEmpty() && !response.isLast || !hasItsTotals(answer.command, response))
                replace(answer, new ArrayList<>(list.ranges));
            else
            {
                if (response.totals != null)
                    addTotals(list, answer.command, response.totals);
                add(list, response);
            }
            return;
        }

        RowsRequest rows = (RowsRequest) answer;
        if (!rows.node.equals(self))
            rowBytesLeft += rows.command.maxRowBytes();
        if (response == null || response.rows.isEmpty())
            replace(answer, rangesToReplace(rows));
        else
            add(rows, response);
    }

    private boolean hasItsTotals(SortedReadCommand command, SortedReadResponse response)
    {
        return !command.wantsTotal() || response.totals != null && response.totals.length == (areNamed ? command.ranges().size() : 1);
    }

    private void addTotals(NodeList list, SortedReadCommand command, long[] totals)
    {
        if (!areNamed)
        {
            list.total = totals[0];
            list.rangesInTotal = list.ranges.size();
            return;
        }
        for (int i = 0; i < totals.length; i++)
        {
            TokenRange range = list.rangeOf(command.partition(i));
            if (range != null)
                range.total = totals[i];
        }
    }

    /**
     * @return also those without a row that was asked for if the total of the node is for all of them
     */
    private List<TokenRange> rangesToReplace(RowsRequest rows)
    {
        List<TokenRange> ranges = rangesOf(rows.candidates);
        if (!wantsTotal || areNamed)
            return ranges;
        Set<TokenRange> all = new LinkedHashSet<>();
        for (TokenRange range : ranges)
            all.addAll(range.lists.get(0).ranges);
        return new ArrayList<>(all);
    }

    private void releaseRowBytes(NodeList list)
    {
        rowBytesLeft += list.rowBytes;
        list.rowBytes = 0;
    }

    /**
     * @return when the other reads of the table ask one more replica, by its option {@code speculative_retry}
     */
    private long retryTime()
    {
        ColumnFamilyStore cfs = Keyspace.openAndGetStore(query.metadata());
        SpeculativeRetryPolicy policy = query.metadata().params.speculativeRetry;
        if (policy.equals(NeverSpeculativeRetryPolicy.INSTANCE) || consistency == ConsistencyLevel.EACH_QUORUM)
            return Long.MAX_VALUE;
        if (policy.equals(AlwaysSpeculativeRetryPolicy.INSTANCE))
            return requestTime.startedAtNanos();
        long latency = MICROSECONDS.toNanos(cfs.sampleReadLatencyMicros);
        // a request of the client can need several of these reads
        long time = preciseTime.now() + latency;
        return latency > query.getTimeout(NANOSECONDS) || time > requestTime.clientDeadline() || time >= requests.deadline ? Long.MAX_VALUE : time;
    }

    /**
     * Asks one more replica for each range that lacks the first hits of a node. The first answers count, whichever they are.
     */
    private void retrySlowLists()
    {
        retryTime = Long.MAX_VALUE;
        boolean lacksReplicas = false;
        Map<InetAddressAndPort, NodeList> spares = new LinkedHashMap<>();
        for (TokenRange range : ranges)
        {
            if (slowList(range) == null)
                continue;
            Replica spare = nextSpare(range);
            if (spare == null)
            {
                lacksReplicas = true;
                continue;
            }
            Tracing.trace("Reading {} also from {}, as {} is slow", range.bounds(), spare, slowList(range).node);
            NodeList list = spares.computeIfAbsent(spare.endpoint(), NodeList::new);
            list.add(range);
            range.extra = list;
            range.extraReplica = spare;
            // the rows of only one of the two are kept
            if (sendsRows(range, list))
                releaseRowBytes(range.lists.get(0));
        }

        requests.letFinish();
        request(new ArrayList<>(spares.values()));
        for (NodeList list : spares.values())
        {
            list.extraRanges.addAll(list.ranges);
            list.ranges.clear();
            list.bounds.clear();
        }
        TableMetrics metric = Keyspace.openAndGetStore(query.metadata()).metric;
        hasRetried = !spares.isEmpty();
        if (hasRetried)
            metric.speculativeRetries.inc();
        else if (lacksReplicas && consistency != ConsistencyLevel.ALL)
            metric.speculativeInsufficientReplicas.inc();
    }

    /**
     * @return the first list of a range that has no hits yet, or {@code null}
     */
    @Nullable
    private static NodeList slowList(TokenRange range)
    {
        for (NodeList list : range.lists)
        {
            if (!list.hasAnswered())
                return list;
        }
        return null;
    }

    /**
     * Gives a list that has sent its first answer a place in the ranges that still lack one. If it has failed, it gives
     * its places to the extra lists.
     */
    private void countFirst(NodeList answered, boolean isUsable)
    {
        for (TokenRange range : answered.extraRanges)
        {
            if (range.extra != answered)
                continue;
            range.extra = null;
            NodeList slow = isUsable ? slowList(range) : null;
            if (slow != null)
            {
                Replica replica = range.contacts.get(range.lists.indexOf(slow));
                replaceList(range, slow, answered, range.extraReplica);
                slow.extraRanges.add(range);
                range.extra = slow;
                range.extraReplica = replica;
            }
            else if (!isUsable)
            {
                range.extraReplica = null;
            }
        }
        answered.extraRanges.clear();
        if (isUsable)
            return;

        for (TokenRange range : new ArrayList<>(answered.ranges))
        {
            if (range.extra == null)
                continue;
            range.extra.extraRanges.remove(range);
            replaceList(range, answered, range.extra, range.extraReplica);
            range.extra = null;
            range.extraReplica = null;
        }
    }

    /**
     * Gives the place of a list, which has no hits yet, to that of another replica.
     */
    private void replaceList(TokenRange range, NodeList from, NodeList to, Replica replica)
    {
        int position = range.lists.indexOf(from);
        from.remove(range);
        if (from.ranges.isEmpty())
            lists.remove(from);
        to.add(range);
        lists.add(to);
        range.lists.set(position, to);
        List<Replica> contacts = new ArrayList<>(range.contacts);
        contacts.set(position, replica);
        range.contacts = contacts;
        readTracker.onReplicaPlan(replicaPlan(range));
    }

    private ReadTimeoutException timeoutOfPage()
    {
        for (NodeList list : lists)
        {
            if (list.isAsked && !list.node.equals(self))
                SearchScores.instance.onFailure(list.node);
        }
        if (hasRetried)
            Keyspace.openAndGetStore(query.metadata()).metric.speculativeFailedRetries.inc();
        return timeout();
    }

    /**
     * @return a replica that hasn't given hits for the range, or {@code null} if there is none
     */
    @Nullable
    private Replica nextSpare(TokenRange range)
    {
        if (range.extraReplica != null)
        {
            Replica extra = range.extraReplica;
            range.extra = null;
            range.extraReplica = null;
            return extra;
        }
        return hasSpare(range) ? range.plan.replicas.candidates.get(range.contacted++) : null;
    }

    private static List<TokenRange> rangesOf(List<Candidate> candidates)
    {
        Set<TokenRange> ranges = new LinkedHashSet<>();
        for (Candidate candidate : candidates)
            ranges.add(candidate.range);
        return new ArrayList<>(ranges);
    }

    private void add(NodeList list, SortedReadResponse response)
    {
        for (SortedReadResponse.Hit hit : response.hits)
        {
            TokenRange range = list.rangeOf(hit.place.key.partitionKey);
            if (range == null || range.progress().judged.contains(hit.place.key) || given.contains(hit.place.key))
                continue;
            if (hit.row != null)
                countRow(range, list.node, hit.row);

            Candidate candidate = range.progress().candidates.get(hit.place.key);
            if (candidate == null)
            {
                candidate = new Candidate(range, hit.place);
                range.progress().candidates.put(candidate.key, candidate);
                candidates.put(candidate.place, candidate);
            }
            else if (places.compare(hit.place, candidate.place) < 0)
            {
                candidates.remove(candidate.place);
                candidate.place = hit.place;
                candidates.put(candidate.place, candidate);
            }
            candidate.hits[range.lists.indexOf(list)] = hit;
        }
        if (!response.hits.isEmpty())
            list.passed = response.hits.get(response.hits.size() - 1).place;
        list.isComplete = response.isLast;
    }

    private void add(RowsRequest request, SortedReadResponse response)
    {
        List<Candidate> asked = request.candidates;
        int received = Math.min(asked.size(), response.rows.size());
        List<Candidate> complete = new ArrayList<>();
        Map<InetAddressAndPort, List<Candidate>> reads = new LinkedHashMap<>();
        for (int i = 0; i < received; i++)
        {
            Candidate candidate = asked.get(i);
            if (!isReadFrom(candidate, request.node))
                continue;
            int position = positionOf(candidate.range, request.node);
            countRow(candidate.range, request.node, response.rows.get(i));
            candidate.rows[position] = response.rows.get(i);
            if (candidate.isCertain() ? !decideOnRow(candidate, position, reads) : !Arrays.asList(candidate.rows).contains(null))
                complete.add(candidate);
        }
        reconcile(complete);
        requestRows(reads);
        List<Candidate> left = new ArrayList<>();
        for (int i = received; i < asked.size(); i++)
        {
            if (isReadFrom(asked.get(i), request.node))
                left.add(asked.get(i));
        }
        if (!left.isEmpty())
            requestRows(Map.of(request.node, left));
    }

    /**
     * @return {@code false} if the range has started again with other replicas, or the row was decided on
     */
    private static boolean isReadFrom(Candidate candidate, InetAddressAndPort node)
    {
        return positionOf(candidate.range, node) >= 0 && candidate.range.progress().candidates.get(candidate.key) == candidate;
    }

    private static int positionOf(TokenRange range, InetAddressAndPort node)
    {
        for (int i = 0; i < range.lists.size(); i++)
        {
            if (range.lists.get(i).node.equals(node))
                return i;
        }
        return -1;
    }

    /**
     * Compares a row, which only its replica was asked for, with the digest that all replicas have listed.
     *
     * @param reads gets the other replicas if the row isn't the same any more
     * @return {@code false} if there are no others, so that the row is all that is known
     */
    private boolean decideOnRow(Candidate candidate, int position, Map<InetAddressAndPort, List<Candidate>> reads)
    {
        ReadResponse row = candidate.rows[position];
        SortedReadResponse.Hit hit = candidate.hits[position];
        if (hit.digest == null)
            return false;
        SortedReadCommand command = SortedReadCommand.rows(query, Collections.singletonList(candidate.key), 0, requests.page);
        command.setDigestVersion(digestVersion);
        if (command.digest(partition(candidate, row)).equals(hit.digest))
        {
            put(candidate, hit.place, liveRow(candidate, row, readTracker));
            return true;
        }
        candidate.hits[position] = null;
        for (NodeList list : candidate.range.lists)
        {
            if (!list.node.equals(candidate.range.lists.get(position).node))
                reads.computeIfAbsent(list.node, node -> new ArrayList<>()).add(candidate);
        }
        return true;
    }

    /**
     * Reconciles rows as any read by key does it, with the repair of the replicas.
     */
    private void reconcile(List<Candidate> complete)
    {
        List<ReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead>> repairs = new ArrayList<>(complete.size());
        for (Candidate candidate : complete)
        {
            EndpointsForToken replicas = EndpointsForToken.copyOf(candidate.key.partitionKey.getToken(), withWholeRing(candidate.range.contacts));
            ReplicaPlan.SharedForTokenRead tokenPlan = ReplicaPlan.shared(new ReplicaPlan.ForTokenRead(plan.keyspace, plan.replicationStrategy, consistency, replicas, replicas));
            Dispatcher.RequestTime repairTime = timeOfReadRepair();
            SinglePartitionReadCommand read = readByKey(candidate.key);
            ReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead> repair = ReadRepair.create(read, tokenPlan, repairTime);
            repairs.add(repair);
            DataResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> resolver = new DataResolver<>(read, tokenPlan, repair, repairTime, readTracker);
            for (int i = 0; i < candidate.rows.length; i++)
                resolver.preprocess(Message.remoteResponse(candidate.range.lists.get(i).node, Verb.READ_RSP, Collections.emptyMap(), candidate.rows[i]));

            FilteredPartition reconciled;
            try (PartitionIterator partitions = resolver.resolve())
            {
                reconciled = liveRow(partitions);
            }
            countBehind(candidate, reconciled);
            if (reconciled != null)
                reconciled = filtered(reconciled);
            Row row = reconciled == null ? null : reconciled.lastRow();
            put(candidate, row == null ? null : order.place(candidate.key, row, query.nowInSec()), reconciled);
        }
        for (ReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead> repair : repairs)
            repair.maybeSendAdditionalWrites();
        for (ReadRepair<EndpointsForToken, ReplicaPlan.ForTokenRead> repair : repairs)
            repair.awaitWrites();
    }

    /**
     * @return the row if it matches the query, or {@code null}
     */
    @Nullable
    private FilteredPartition filtered(FilteredPartition row)
    {
        try (PartitionIterator partitions = filter.filter(PartitionIterators.singletonIterator(row.rowIterator()), query.metadata(), query.nowInSec()))
        {
            return liveRow(partitions);
        }
    }

    private void countBehind(Candidate candidate, @Nullable FilteredPartition reconciled)
    {
        if (candidate.rows.length == 1)
            return;
        Row row = reconciled == null ? null : reconciled.lastRow();
        for (int i = 0; i < candidate.rows.length; i++)
        {
            FilteredPartition own = liveRow(candidate, candidate.rows[i], QueryInfoTracker.ReadTracker.NOOP);
            if (own == null ? row != null : !own.lastRow().equals(row))
                candidate.range.progress().behind.merge(candidate.range.lists.get(i).node, 1, Integer::sum);
        }
    }

    /**
     * @return the same nodes with a range that has every token, as several token ranges can have one replica
     */
    private List<Replica> withWholeRing(List<Replica> replicas)
    {
        Token minimum = query.metadata().partitioner.getMinimumToken();
        Range<Token> ring = new Range<>(minimum, minimum);
        List<Replica> ofRing = new ArrayList<>(replicas.size());
        for (Replica replica : replicas)
            ofRing.add(new Replica(replica.endpoint(), ring, replica.isFull()));
        return ofRing;
    }

    /**
     * @return the time from which a read repair that starts now has its timeout, so that it ends with the page at the latest
     */
    private Dispatcher.RequestTime timeOfReadRepair()
    {
        long latest = requests.deadline - DatabaseDescriptor.getReadRpcTimeout(NANOSECONDS);
        return new Dispatcher.RequestTime(Math.min(preciseTime.now(), latest));
    }

    private SinglePartitionReadCommand readByKey(RowKey key)
    {
        return SinglePartitionReadCommand.create(query.metadata(), query.nowInSec(), key.partitionKey, query.columnFilter(), key.filter(query.metadata().comparator));
    }

    private ImmutableBTreePartition partition(Candidate candidate, ReadResponse response)
    {
        try (UnfilteredPartitionIterator partitions = response.makeIterator(readByKey(candidate.key));
             UnfilteredRowIterator partition = partitions.next())
        {
            return ImmutableBTreePartition.create(partition);
        }
    }

    /**
     * @return what a client sees of the row of a replica, or {@code null} for nothing
     */
    @Nullable
    private FilteredPartition liveRow(Candidate candidate, ReadResponse response, QueryInfoTracker.ReadTracker readTracker)
    {
        UnfilteredPartitionIterator partitions = response.makeIterator(readByKey(candidate.key));
        if (readTracker != QueryInfoTracker.ReadTracker.NOOP)
            partitions = Transformation.apply(partitions, new ReadTrackingTransformation(readTracker));
        try (PartitionIterator live = UnfilteredPartitionIterators.filter(partitions, query.nowInSec()))
        {
            return liveRow(live);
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

    /**
     * Reads ranges from the start of the page with another replica in the place of one that has failed. Each range has its
     * own replicas, so they can need several others.
     */
    private void replace(SortedReadRequests.Request failed, List<TokenRange> asked)
    {
        RequestFailureReason reason = failed.failure() == null ? RequestFailureReason.UNKNOWN : failed.failure();
        List<TokenRange> replaced = new ArrayList<>(asked.size());
        for (TokenRange range : asked)
        {
            // another request to the same node has failed before
            if (positionOf(range, failed.node) < 0)
                continue;

            if (PASSED_LIMITS.contains(reason) || reason == RequestFailureReason.TIMEOUT || !replace(range, failed.node))
                throw failure(range, failed.node, reason);
            replaced.add(range);
        }
        startLists(replaced);
    }

    /**
     * Takes another replica in the place of the one that had old rows most often.
     */
    private void replaceMostBehind(TokenRange range)
    {
        InetAddressAndPort most = null;
        for (NodeList list : range.lists)
        {
            if (most == null || range.progress().behind.getOrDefault(list.node, 0) > range.progress().behind.getOrDefault(most, 0))
                most = list.node;
        }
        int blockFor = range.lists.size();
        if (!replace(range, most))
        {
            TooManyDifferencesException exception = new TooManyDifferencesException(consistency, blockFor, range.bounds().toString(), maxDifferences);
            exception.report(query.metadata());
            throw exception;
        }
        startLists(Collections.singletonList(range));
    }

    /**
     * Drops what the range has given so far, to be read again with another replica.
     *
     * @return whether there is a replica that the page hasn't used
     */
    private boolean replace(TokenRange range, InetAddressAndPort node)
    {
        Replica spare = nextSpare(range);
        if (spare == null)
            return false;

        Tracing.trace("Reading {} from {} instead of {}", range.bounds(), spare, node);
        List<Replica> contacts = new ArrayList<>(range.contacts);
        contacts.removeIf(replica -> replica.endpoint().equals(node));
        contacts.add(spare);
        range.contacts = contacts;
        readTracker.onReplicaPlan(replicaPlan(range));
        clear(range);
        return true;
    }

    private ReplicaPlan.ForRangeRead replicaPlan(TokenRange range)
    {
        return new ReplicaPlan.ForRangeRead(plan.keyspace, plan.replicationStrategy, consistency, range.bounds(),
                                            EndpointsForRange.copyOf(withWholeRing(range.plan.replicas.candidates)),
                                            EndpointsForRange.copyOf(withWholeRing(range.contacts)), 1);
    }

    /**
     * Drops what the range has given so far.
     */
    private void clear(TokenRange range)
    {
        range.total = UNKNOWN_TOTAL;
        rowBytesLeft += range.rowBytes;
        range.rowBytes = 0;
        for (Candidate candidate : range.progress().candidates.values())
            candidates.remove(candidate.place);
        range.progress = null;
        results.values().removeIf(result -> result.range == range);
        for (NodeList list : range.lists)
        {
            list.remove(range);
            if (list.ranges.isEmpty())
                lists.remove(list);
        }
    }

    private RuntimeException failure(TokenRange range, InetAddressAndPort node, RequestFailureReason reason)
    {
        if (reason == RequestFailureReason.TIMEOUT)
            return timeout();
        int blockFor = range.lists.size();
        Map<InetAddressAndPort, RequestFailureReason> reasons = Collections.singletonMap(node, reason);
        requests.tellUsage().maybeAbort(query, consistency, answers(range), blockFor, false, reasons);
        return new ReadFailureException(consistency, answers(range), blockFor, false, reasons);
    }

    /**
     * For the first range that lacks an answer.
     */
    private ReadTimeoutException timeout()
    {
        for (TokenRange range : ranges)
        {
            if (answers(range) < range.lists.size())
                return new ReadTimeoutException(consistency, answers(range), range.lists.size(), false);
        }
        return new ReadTimeoutException(consistency, 0, ranges.get(0).lists.size(), false);
    }

    private static int answers(TokenRange range)
    {
        int answers = 0;
        for (NodeList list : range.lists)
        {
            if (!list.isAsked && (list.isComplete || list.passed != null))
                answers++;
        }
        return answers;
    }
}
