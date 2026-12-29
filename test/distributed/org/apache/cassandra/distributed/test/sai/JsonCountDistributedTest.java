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

import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.sai.json.JsonIndex;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.sensors.ActiveSensorsFactory;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Counts over several tokens of each replica, with rows outside the ranges that it owns. */
public class JsonCountDistributedTest extends JsonIndexTestBase
{
    private static Cluster cluster;
    private static WithProperties settings;
    private static int tables;
    private String table;
    private String index;

    @BeforeClass
    public static void startCluster() throws Exception
    {
        settings = new WithProperties().set(CassandraRelevantProperties.SENSORS_FACTORY, ActiveSensorsFactory.class.getName())
                                       .set(CassandraRelevantProperties.CASSANDRA_AVAILABLE_PROCESSORS, 8);
        cluster = init(Cluster.build(3)
                              .withTokenCount(8)
                              .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3, 8))
                              .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                          .set("dynamic_snitch", false)
                                                          .set("aggregation_subpage_size", "1KiB"))
                              .start());
        cluster.schemaChange("CREATE KEYSPACE single_copy WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
    }

    @AfterClass
    public static void stopCluster()
    {
        try (WithProperties restore = settings)
        {
            if (cluster != null)
                cluster.close();
        }
    }

    @After
    public void resetNodes()
    {
        cluster.filters().reset();
        cluster.forEach(node -> node.runOnInstance(() -> {
            FailingIndex.unavailable = false;
            FailingIndex.slow = false;
            DatabaseDescriptor.setRangeRpcTimeout(10_000);
            DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(1024));
        }));
    }

    private void createTable(String keyspace, Class<? extends JsonIndex> type)
    {
        String name = "documents" + tables++;
        table = keyspace + '.' + name;
        index = name + "_idx";
        cluster.schemaChange("CREATE TABLE " + table + " (id int PRIMARY KEY, doc text)");
        cluster.schemaChange("CREATE CUSTOM INDEX " + index + " ON " + table + " (doc) USING '" + type.getName() + "' WITH OPTIONS = {'text_paths':'title'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace, index);
    }

    private long metric(int node, String name)
    {
        return cluster.get(node).metrics().getCounter("org.apache.cassandra.metrics.StorageAttachedIndex." + name + '.' + table + '.' + index + ".TableQueryMetrics");
    }

    private String query()
    {
        return "SELECT count(*) FROM " + table + " WHERE expr(" + index + ", '{\"filter\":{\"title\":{\"$match\":\"red\"}}}')";
    }

    private long count(ConsistencyLevel level)
    {
        return (long) cluster.coordinator(1).execute(query(), level)[0][0];
    }

    private long countWithSensors(boolean fromLists)
    {
        String query = query();
        String name = table.substring(table.indexOf('.') + 1);
        return cluster.get(1).callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open("single_copy").getColumnFamilyStore(name);
            long before = cfs.metric.coordinatorScanLatency.tableOrKeyspaceTimer().getCount();
            ClientState client = ClientState.forInternalCalls();
            QueryOptions options = QueryOptions.forInternalCalls(org.apache.cassandra.db.ConsistencyLevel.ONE, List.of());
            var statement = QueryProcessor.getStatement(query, client);
            ResultMessage.Rows result = (ResultMessage.Rows) statement.execute(new QueryState(client), options, Dispatcher.RequestTime.forImmediateExecution());
            RequestSensors sensors = RequestTracker.instance.get();
            RequestTracker.instance.set(null);
            double bytes = sensors.getSensor(Context.from(cfs.metadata()), Type.READ_BYTES).get().getValue();
            if (fromLists)
            {
                assertThat(cfs.metric.coordinatorScanLatency.tableOrKeyspaceTimer().getCount() - before).isOne();
                assertThat(bytes).isZero();
            }
            else
                assertThat(bytes).isPositive();
            return ByteBufferUtil.toLong(result.result.rows.get(0).get(0));
        });
    }

    private List<Integer> requests()
    {
        List<Integer> nodes = new CopyOnWriteArrayList<>();
        cluster.filters().outbound().verbs(Verb.JSON_STATISTICS_REQ.id).messagesMatching((from, to, message) -> {
            nodes.add(to);
            return false;
        }).drop();
        return nodes;
    }

    @Test
    public void testCountEachRangeOnce()
    {
        createTable("single_copy", JsonIndex.class);
        String insert = "INSERT INTO " + table + " (id, doc) VALUES (?, ?)";
        String red = "{\"title\":\"red\",\"note\":\"" + "p".repeat(1100) + "\"}";
        // All three nodes still have all rows, as before cleanup.
        cluster.forEach(node -> {
            for (int key = 0; key < 240; key++)
                node.executeInternal(insert, key, red);
            node.flush("single_copy");
            for (int key = 0; key < 120; key++)
                node.executeInternal(insert, key, key % 2 == 0 ? red : "{}");
        });

        List<Integer> asked = requests();
        assertThat(countWithSensors(true)).isEqualTo(180);
        assertThat(asked).containsExactlyInAnyOrder(2, 3);
        for (int node = 1; node <= 3; node++)
        {
            assertThat(metric(node, "CountedFromLists")).isOne();
            assertThat(metric(node, "TotalRowsFetched")).isZero();
        }

        cluster.get(2).executeInternal(insert + " USING TTL 3600", 200, red);
        asked.clear();
        assertThat(count(ConsistencyLevel.LOCAL_ONE)).isEqualTo(180);
        assertThat(asked).containsExactlyInAnyOrder(2, 3);
        assertThat(metric(2, "CountedByReading")).isOne();
        long fetched = metric(2, "TotalRowsFetched");
        assertThat(fetched).isPositive();
        for (int node : List.of(1, 3))
        {
            assertThat(metric(node, "CountedFromLists")).isEqualTo(2);
            assertThat(metric(node, "TotalRowsFetched")).isZero();
        }

        // Nodes 2 and 3 own adjacent ranges between the ranges of node 1.
        cluster.get(3).executeInternal(insert + " USING TTL 3600", 201, red);
        asked.clear();
        // The response has the sensors of the last page, which should still have rows.
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(64 * 1024)));
        assertThat(countWithSensors(false)).isEqualTo(180);
        assertThat(asked).containsExactlyInAnyOrder(2, 3);
        assertThat(metric(1, "CountedFromLists")).isEqualTo(3);
        assertThat(metric(1, "TotalRowsFetched")).isZero();
        assertThat(metric(2, "CountedByReading")).isEqualTo(2);
        assertThat(metric(3, "CountedByReading")).isOne();
        assertThat(metric(2, "TotalRowsFetched")).isGreaterThan(fetched);
        assertThat(metric(3, "TotalRowsFetched")).isPositive();

        // With more gaps than processors the whole ring is read, including the rows of node 1.
        cluster.get(1).runOnInstance(() -> FBUtilities.setAvailableProcessors(1));
        try
        {
            assertThat(count(ConsistencyLevel.ONE)).isEqualTo(180);
            assertThat(metric(1, "TotalRowsFetched")).isPositive();
        }
        finally
        {
            cluster.get(1).runOnInstance(() -> FBUtilities.setAvailableProcessors(8));
        }
    }

    @Test
    public void testSlowCountReadsRows()
    {
        createTable(KEYSPACE, FailingIndex.class);
        cluster.coordinator(1).execute("INSERT INTO " + table + " (id, doc) VALUES (1, '{\"title\":\"red\"}')", ConsistencyLevel.ALL);
        cluster.get(1).runOnInstance(() -> {
            DatabaseDescriptor.setRangeRpcTimeout(6000);
            FailingIndex.slow = true;
        });
        assertThat(count(ConsistencyLevel.ONE)).isOne();
        assertThat(metric(1, "CountedByReading")).isOne();
        assertThat(metric(1, "TotalRowsFetched")).isPositive();
    }

    @Test
    public void testCountTimeout()
    {
        createTable("single_copy", JsonIndex.class);
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setRangeRpcTimeout(1000));
        cluster.filters().outbound().verbs(Verb.JSON_STATISTICS_REQ.id).drop();
        var metrics = cluster.get(1).metrics();
        String timeouts = "org.apache.cassandra.metrics.ClientRequest.Timeouts.RangeSlice";
        String failures = "org.apache.cassandra.metrics.ClientRequest.Failures.RangeSlice";
        long before = metrics.getCounter(timeouts);
        long failed = metrics.getCounter(failures);
        assertThatThrownBy(() -> count(ConsistencyLevel.ONE)).hasMessageContaining("timed out");
        assertThat(metrics.getCounter(timeouts) - before).isOne();
        assertThat(metrics.getCounter(failures)).isEqualTo(failed);
    }

    @Test
    public void testRetryOnce()
    {
        createTable(KEYSPACE, FailingIndex.class);
        cluster.coordinator(1).execute("INSERT INTO " + table + " (id, doc) VALUES (1, '{\"title\":\"red\"}')", ConsistencyLevel.ALL);
        List<Integer> asked = requests();
        assertThat(count(ConsistencyLevel.ONE)).isOne();
        assertThat(asked).isEmpty();
        assertThat(metric(1, "CountedFromLists")).isOne();

        cluster.get(1).runOnInstance(() -> FailingIndex.unavailable = true);
        assertThat(count(ConsistencyLevel.LOCAL_ONE)).isOne();
        assertThat(asked).hasSize(1);
        assertThat(metric(asked.get(0), "CountedFromLists")).isOne();

        asked.clear();
        cluster.forEach(node -> node.runOnInstance(() -> FailingIndex.unavailable = true));
        assertThatThrownBy(() -> count(ConsistencyLevel.ONE)).hasMessageContaining("Operation failed");
        assertThat(asked).hasSize(1);
    }

    @Test
    public void testReplicaBuildingIndex()
    {
        createTable(KEYSPACE, JsonIndex.class);
        cluster.coordinator(1).execute("INSERT INTO " + table + " (id, doc) VALUES (1, '{\"title\":\"red\"}')", ConsistencyLevel.ALL);
        String name = table.substring(KEYSPACE.length() + 1);
        String indexName = index;
        cluster.get(1).runOnInstance(() -> {
            var manager = Keyspace.open(KEYSPACE).getColumnFamilyStore(name).indexManager;
            manager.makeIndexNonQueryable(manager.getIndexByName(indexName), Index.Status.FULL_REBUILD_STARTED);
        });
        List<Integer> asked = requests();
        assertThat(count(ConsistencyLevel.LOCAL_ONE)).isOne();
        assertThat(asked).hasSize(1);
        assertThat(metric(asked.get(0), "CountedFromLists")).isOne();

        asked.clear();
        assertThat(count(ConsistencyLevel.QUORUM)).isOne();
        assertThat(asked).isEmpty();
    }

    public static class FailingIndex extends JsonIndex
    {
        static volatile boolean unavailable;
        static volatile boolean slow;

        public FailingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public OptionalLong countRanges(PartitionRangeReadCommand command, List<AbstractBounds<PartitionPosition>> ranges, PageLimit work)
        {
            if (unavailable)
                throw new IndexNotAvailableException(this);
            if (slow)
                Uninterruptibles.sleepUninterruptibly(3200, TimeUnit.MILLISECONDS);
            return super.countRanges(command, ranges, work);
        }
    }
}
