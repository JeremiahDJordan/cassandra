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
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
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
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.DataResolver;
import org.apache.cassandra.service.reads.ReadTrackingTransformation;
import org.apache.cassandra.service.reads.repair.ReadRepair;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;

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

    private static final Comparator<SortedPlace> PLACES = SortedPlace.comparator(false);

    /** Another replica would have as much to do. */
    private static final Set<RequestFailureReason> PASSED_LIMITS = EnumSet.of(RequestFailureReason.READ_TOO_MANY_TOMBSTONES,
                                                                              RequestFailureReason.READ_SIZE,
                                                                              RequestFailureReason.READ_TOO_MANY_INDEXES,
                                                                              RequestFailureReason.INDEX_SEARCH_TOO_EXPENSIVE);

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
        /** {@code null} until a row was listed, as most of the ranges of a large ring have none in the page. */
        @Nullable
        private Progress progress;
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

        private void add(TokenRange range)
        {
            ranges.add(range);
            bounds.add(range.bounds());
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
    private final int digestVersion;
    private final int maxDifferences = CassandraRelevantProperties.SORTED_READS_MAX_READS_OF_DIFFERENCES.getInt();
    private final InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();

    private final List<TokenRange> ranges = new ArrayList<>();
    private final Set<NodeList> lists = new LinkedHashSet<>();
    /** Not decided on yet, with those whose rows are being read. */
    private final TreeMap<SortedPlace, Candidate> candidates = new TreeMap<>(PLACES);
    private final TreeMap<SortedPlace, Result> results = new TreeMap<>(PLACES);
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
     * @param start the place of the last row of the page before, {@code null} for the first page
     * @param limit the rows of the page
     */
    public SortedRead(ReadCommand query, SortedReadPlan plan, @Nullable SortedPlace start, int limit, ConsistencyLevel consistency,
                      Dispatcher.RequestTime requestTime, QueryInfoTracker.ReadTracker readTracker)
    {
        this.query = query;
        this.order = query.indexQueryPlan().sortedOrder();
        this.filter = query.rowFilter().withoutOrderingExpressions();
        this.areNamed = query instanceof SinglePartitionReadCommand;
        this.plan = plan;
        this.start = start;
        this.limit = limit;
        this.perPartitionLimit = query.limits().perPartitionCount();
        this.consistency = consistency;
        this.requestTime = requestTime;
        this.readTracker = readTracker;
        this.requests = new SortedReadRequests(query, requestTime, requestTime.computeDeadline(query.getTimeout(NANOSECONDS)));
        this.digestVersion = digestVersion(plan);
        for (SortedReadPlan.Range range : plan.ranges)
            ranges.add(new TokenRange(ranges.size(), range));
        startLists(ranges);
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
                SortedReadRequests.Request answer = requests.next();
                if (answer == null)
                    throw timeout();
                handle(answer);
            }
            checkReplicas();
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
            if (passed == null || PLACES.compare(list.passed, passed) < 0)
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
            while (result != null && PLACES.compare(result, candidate.place) < 0)
            {
                decided.add(result.key);
                possible.add(result.key);
                result = resultPlaces.hasNext() ? resultPlaces.next() : null;
            }
            if (possible.count >= limit || passed != null && PLACES.compare(candidate.place, passed) > 0)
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
            if (last != null && PLACES.compare(candidate.place, last) > 0)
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
        if (row != null && place != null && (start == null || PLACES.compare(place, start) > 0))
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
        if (last != null && (needed == null || PLACES.compare(last, needed) < 0))
            needed = last;

        boolean isWaiting = false;
        List<NodeList> behind = new ArrayList<>();
        int senders = 0;
        for (NodeList list : lists)
        {
            if (list.isComplete || list.passed != null && needed != null && PLACES.compare(list.passed, needed) >= 0)
                continue;
            isWaiting = true;
            if (list.isAsked)
                continue;
            behind.add(list);
            senders += sendsRows(list) ? 1 : 0;
        }
        if (behind.isEmpty())
            return isWaiting;

        Tracing.trace("Requesting the next hits of a sorted read from {} replicas", behind.size());
        long bytesOfList = Math.max(0, rowBytesLeft) / Math.max(1, senders);
        for (NodeList list : behind)
        {
            list.isAsked = true;
            send(new HitsRequest(list, hitsCommand(list, sendsRows(list) ? bytesOfList : 0)));
        }
        return true;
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
            if (range.lists.get(0) == list)
                return true;
        }
        return false;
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
            withRows.set(i, range.lists.get(0) == list);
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
            return SortedReadCommand.hitsOfPartitions(query, partitions, ((SinglePartitionReadCommand) query).clusteringIndexFilter(), withRows,
                                                      hits, after, maxRowBytes, digestVersion, requests.page);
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
        return SortedReadCommand.hitsOfRanges(query, ((PartitionRangeReadCommand) query).dataRange(), asked, askedWithRows,
                                              hits, after, maxRowBytes, digestVersion, requests.page);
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
        if (!answer.node.equals(self))
            rowBytesLeft += answer.command.maxRowBytes();
        if (response != null)
            rowsLeftOut += response.rowsLeftOut;
        if (answer instanceof HitsRequest)
        {
            NodeList list = ((HitsRequest) answer).list;
            list.isAsked = false;
            // all its ranges have other replicas now
            if (!lists.contains(list))
                return;
            // a list that isn't the last part has at least one hit
            if (response == null || response.hits.isEmpty() && !response.isLast)
                replace(answer, new ArrayList<>(list.ranges));
            else
                add(list, response);
            return;
        }

        RowsRequest rows = (RowsRequest) answer;
        if (response == null || response.rows.isEmpty())
            replace(answer, rangesOf(rows.candidates));
        else
            add(rows, response);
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
            if (range == null || range.progress().judged.contains(hit.place.key))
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
            else if (PLACES.compare(hit.place, candidate.place) < 0)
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
        // each datacenter has its own quorum, so a replica of another one can't stand in
        List<Replica> all = range.plan.replicas.candidates;
        if (consistency == ConsistencyLevel.EACH_QUORUM || range.contacted == all.size())
            return false;
        Replica spare = all.get(range.contacted++);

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
