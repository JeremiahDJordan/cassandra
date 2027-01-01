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
package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.ResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.service.reads.sorted.SortedRead;
import org.apache.cassandra.service.reads.sorted.SortedReadPlan;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NonThrowingCloseable;

/**
 * Sorted reads by {@link SortedRead} itself, on tables whose replicas can be written one by one.
 */
public abstract class SortedReadTester extends TestBaseImpl
{
    private static final String INJECTED = "Injected failure";
    /** Of this node. */
    private static final Queue<Integer> requestedHits = new ConcurrentLinkedQueue<>();
    /** Of another node in milliseconds, as this one has counted them. */
    private static final Queue<Long> latencies = new ConcurrentLinkedQueue<>();
    private static int tables;

    String table;

    static Cluster start(int nodes) throws IOException
    {
        Cluster cluster = Cluster.build(nodes)
                                 .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                             .set("dynamic_snitch", false)
                                                             // no node is avoided because it was slow before
                                                             .set("dynamic_snitch_badness_threshold", Double.MAX_VALUE)
                                                             .set("hinted_handoff_enabled", false))
                                 .start();
        cluster.setUncaughtExceptionsFilter(t -> INJECTED.equals(t.getMessage()));
        return cluster;
    }

    void createTable(Cluster cluster, String readRepair)
    {
        String name = "t" + tables++;
        table = KEYSPACE + '.' + name;
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, v int, x int, note text, s int static, PRIMARY KEY (k, c)) WITH read_repair = '" + readRepair + '\'');
        for (String column : new String[]{ "v", "x" })
        {
            cluster.schemaChange("CREATE CUSTOM INDEX " + name + '_' + column + " ON " + table + '(' + column + ") USING 'StorageAttachedIndex'");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + '_' + column);
        }
    }

    static void failSortedReads(Cluster cluster, int node, boolean fail)
    {
        failSortedReads(cluster, node, fail, false);
    }

    /**
     * @param onlyOfRows whether hits are given, but no rows by key
     */
    static void failSortedReads(Cluster cluster, int node, boolean fail, boolean onlyOfRows)
    {
        cluster.get(node).runOnInstance(() -> {
            MessagingService.instance().inboundSink.clear();
            if (!fail)
                return;
            MessagingService.instance().inboundSink.add(message -> {
                if (message.verb() == Verb.SORTED_READ_REQ && (!onlyOfRows || ((SortedReadCommand) message.payload).rowKeys() != null))
                    throw new IllegalStateException(INJECTED);
                return true;
            });
        });
    }

    static void recordRequestsForHits(Cluster cluster, int node)
    {
        cluster.get(node).runOnInstance(() -> {
            requestedHits.clear();
            MessagingService.instance().inboundSink.add(message -> {
                if (message.verb() == Verb.SORTED_READ_REQ && ((SortedReadCommand) message.payload).rowKeys() == null)
                    requestedHits.add(((SortedReadCommand) message.payload).rowLimit());
                return true;
            });
        });
    }

    /**
     * @return how many hits each request since {@link #recordRequestsForHits} wanted from the node
     */
    static List<Integer> requestedHits(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(() -> {
            MessagingService.instance().inboundSink.clear();
            return new ArrayList<>(requestedHits);
        });
    }

    /** What happens between the choice of the replicas of a page and its read. */
    enum RingChange
    {
        /** Every range has three replicas instead of two, and the third one doesn't have its rows yet. */
        MORE_REPLICAS,
        /** Every node has the ranges of another one. */
        OTHER_REPLICAS
    }

    static void delaySortedReads(Cluster cluster, int node, int millis)
    {
        cluster.get(node).runOnInstance(() -> MessagingService.instance().inboundSink.add(message -> {
            if (message.verb() == Verb.SORTED_READ_REQ)
                Uninterruptibles.sleepUninterruptibly(millis, TimeUnit.MILLISECONDS);
            return true;
        }));
    }

    static void recordLatencies(Cluster cluster, int coordinator, int node)
    {
        String address = cluster.get(node).broadcastAddress().getAddress().getHostAddress();
        cluster.get(coordinator).runOnInstance(() -> {
            latencies.clear();
            MessagingService.instance().latencySubscribers.subscribe((replica, latency, unit) -> {
                if (replica.getHostAddress(false).equals(address))
                    latencies.add(unit.toMillis(latency));
            });
        });
    }

    static List<Long> latencies(Cluster cluster, int coordinator)
    {
        return cluster.get(coordinator).callOnInstance(() -> new ArrayList<>(latencies));
    }

    static List<Integer> keys(Cluster cluster, int coordinator, String query, ConsistencyLevel consistency, int pageSize)
    {
        List<Integer> keys = new ArrayList<>();
        for (String row : read(cluster, coordinator, query, consistency, pageSize, null))
            keys.add(key(row));
        return keys;
    }

    static Integer key(String row)
    {
        return Integer.valueOf(row.substring(0, row.indexOf(' ')));
    }

    /**
     * @param change as far as the coordinator knows, until the page was read, or {@code null}
     * @return the partition key and the note of each row
     */
    static List<String> read(Cluster cluster, int coordinator, String query, ConsistencyLevel consistency, int pageSize, RingChange change)
    {
        String level = consistency.name();
        String ringChange = change == null ? "" : change.name();
        return cluster.get(coordinator).callOnInstance(() -> {
            ConsistencyLevel ofRead = ConsistencyLevel.valueOf(level);
            SelectStatement select = (SelectStatement) QueryProcessor.getStatement(query, ClientState.forInternalCalls());
            ReadQuery ofClient = select.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
            ReadCommand command = ofClient instanceof PartitionRangeReadCommand ? (ReadCommand) ofClient : ((SinglePartitionReadCommand.Group) ofClient).queries.get(0);
            List<String> rows = new ArrayList<>();
            SortedPlace[] last = new SortedPlace[1];
            for (int before = -1; before < rows.size();)
            {
                before = rows.size();
                SortedReadPlan plan = sortedReadPlan(command, ofRead);
                try (NonThrowingCloseable restore = changeRing(ringChange))
                {
                    Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
                    new SortedRead(command, command.indexQueryPlan().sortedOrder(), plan, last[0], Collections.emptySet(), pageSize, ofRead,
                                   requestTime, requestTime.computeDeadline(command.getTimeout(TimeUnit.NANOSECONDS)), QueryInfoTracker.ReadTracker.NOOP).read((place, row) -> {
                        last[0] = place;
                        var note = row.lastRow().getCell(command.metadata().getColumn(ByteBufferUtil.bytes("note")));
                        rows.add(Int32Type.instance.compose(row.partitionKey().getKey()) + " " + (note == null ? null : UTF8Type.instance.compose(note.buffer())));
                    });
                }
            }
            return rows;
        });
    }

    /**
     * Reads a page as a client does, which can go on at another node and level with each page.
     *
     * @param state of the page before, {@code null} for the first one
     * @return the values of each row in an {@code Integer[][]}, and the next paging state as bytes, {@code null} after the last page
     */
    static Object[] fetchPage(Cluster cluster, int coordinator, String query, ConsistencyLevel consistency, int pageSize, byte[] state)
    {
        String level = consistency.name();
        return cluster.get(coordinator).callOnInstance(() -> {
            PagingState start = state == null ? null : PagingState.deserialize(ByteBuffer.wrap(state), ProtocolVersion.CURRENT);
            QueryOptions options = QueryOptions.create(ConsistencyLevel.valueOf(level), Collections.emptyList(), false, PageSize.inRows(pageSize),
                                                       start, null, ProtocolVersion.CURRENT, KEYSPACE);
            ResultSet result = ((ResultMessage.Rows) QueryProcessor.getStatement(query, ClientState.forInternalCalls())
                                                                   .execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution())).result;
            Integer[][] rows = new Integer[result.size()][];
            // the column of the order comes after the selected ones
            int columns = result.metadata.getColumnCount();
            for (int i = 0; i < rows.length; i++)
                rows[i] = result.rows.get(i).stream().limit(columns).map(value -> value == null ? null : Int32Type.instance.compose(value)).toArray(Integer[]::new);
            PagingState next = result.metadata.getPagingState();
            return new Object[]{ rows, next == null ? null : ByteBufferUtil.getArray(next.serialize(ProtocolVersion.CURRENT)) };
        });
    }

    private static SortedReadPlan sortedReadPlan(ReadCommand command, ConsistencyLevel consistency)
    {
        if (command instanceof PartitionRangeReadCommand)
            return RangeCommands.sortedReadPlan((PartitionRangeReadCommand) command, consistency);
        long ringVersion = StorageService.instance.getTokenMetadata().getRingVersion();
        DecoratedKey key = ((SinglePartitionReadCommand) command).partitionKey();
        ReplicaPlan.ForRangeRead plan = ReplicaPlans.forRangeRead(Keyspace.open(KEYSPACE), command.indexQueryPlan(), consistency, new Bounds<>(key, key), 1);
        return SortedReadPlan.of(Collections.singletonList(plan), null, ringVersion);
    }

    private static NonThrowingCloseable changeRing(String change)
    {
        if (change.isEmpty())
            return () -> {};
        if (RingChange.valueOf(change) == RingChange.OTHER_REPLICAS)
        {
            rotateTokens(1);
            return () -> rotateTokens(-1);
        }
        Keyspace keyspace = Keyspace.open(KEYSPACE);
        KeyspaceMetadata before = keyspace.getMetadata();
        keyspace.setMetadata(before.withSwapped(KeyspaceParams.simple(3)));
        return () -> keyspace.setMetadata(before);
    }

    private static void rotateTokens(int distance)
    {
        TokenMetadata ring = StorageService.instance.getTokenMetadata();
        List<InetAddressAndPort> nodes = new ArrayList<>(new TreeSet<>(ring.getAllRingMembers()));
        List<Collection<Token>> tokens = new ArrayList<>();
        for (InetAddressAndPort node : nodes)
            tokens.add(ring.getTokens(node));
        for (int i = 0; i < nodes.size(); i++)
            ring.updateNormalTokens(tokens.get(Math.floorMod(i + distance, nodes.size())), nodes.get(i));
    }
}
