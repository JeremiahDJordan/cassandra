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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;

import com.google.common.collect.ImmutableMap;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryHandler;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.sensors.ActiveSensorsFactory;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SENSORS_FACTORY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SENSORS_VIA_NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/// Tests of trie reads from several replicas, on one cluster.
public class TrieReadReplicasTest extends TestBaseImpl
{
    private static WithProperties properties;
    private static Cluster cluster;

    @BeforeClass
    public static void startCluster() throws IOException
    {
        properties = new WithProperties().set(SENSORS_FACTORY, ActiveSensorsFactory.class.getName())
                                         .set(SENSORS_VIA_NATIVE_PROTOCOL, true);
        cluster = init(Cluster.build(3)
                              .withConfig(cfg -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                                                    .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                    .set("sstable.selected_format", TrieTableFormat.NAME)
                                                    .set("trie_read_path_enabled", true))
                              .start());
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
        properties.close();
    }

    @Test
    public void testReadsOfOnlyKeysRepairRowsWithoutLiveness()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_keys (pk int, ck int, v int, PRIMARY KEY (pk, ck))"));
        // Only the cells tell that the rows exist.
        for (int pk = 1; pk <= 4; pk++)
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_keys USING TIMESTAMP 100 SET v = 1 WHERE pk = ? AND ck = 1"), pk);

        assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck FROM %s.t_keys WHERE pk = 1"), ConsistencyLevel.ALL), row(1, 1));
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_keys WHERE pk = 1")), row(1, 1, 1));
        String ofClient = withKeyspace("SELECT pk, ck FROM %s.t_keys WHERE pk = 2");
        cluster.get(1).runOnInstance(() -> execute(ofClient, "ALL", true));
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_keys WHERE pk = 2")), row(2, 1, 1));

        String rangeOfClient = withKeyspace("SELECT pk, ck FROM %s.t_keys WHERE token(pk) = token(3)");
        cluster.get(1).runOnInstance(() -> execute(rangeOfClient, "ALL", true));
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_keys WHERE pk = 3")), row(3, 1, 1));
        assertEquals(4, cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck FROM %s.t_keys"), ConsistencyLevel.ALL).length);
        assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_keys WHERE pk = 4")), row(4, 1, 1));
    }

    @Test
    public void testReadsOfElementsThatReplicasDisagreeOn()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_elements (pk int, ck int, m map<text, int>, o map<text, int>, v int, PRIMARY KEY (pk, ck))"));
        // The elements of the maps of partition 2 are too large for one payload.
        for (int pk = 1; pk <= 2; pk++)
        {
            StringBuilder elements = new StringBuilder();
            for (int i = 10; i < (pk == 1 ? 15 : 60); i++)
                elements.append(elements.length() == 0 ? "" : ", ").append(String.format("'%0" + 100 * pk + "d': %d", i, i));
            String map = "{'a': 1, 'b': 2, 'c': 3, 'd': 4, " + elements + '}';
            for (int ck = 1; ck <= 6; ck++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_elements (pk, ck, m, o, v) VALUES (?, ?, " + map + ", " + map + ", 1) USING TIMESTAMP 100"), ConsistencyLevel.ALL, pk, ck);
            // rows without a liveness
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t_elements USING TIMESTAMP 100 SET m = m + " + map + " WHERE pk = ? AND ck = 7"), ConsistencyLevel.ALL, pk);
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_elements USING TIMESTAMP 100 SET o['z'] = 1 WHERE pk = ? AND ck = 8"), pk);
        }
        cluster.forEach(node -> node.flush(KEYSPACE));
        for (int pk = 1; pk <= 2; pk++)
        {
            cluster.get(1).executeInternal(withKeyspace("UPDATE %s.t_elements USING TIMESTAMP 200 SET m['b'] = 20 WHERE pk = ? AND ck = 1"), pk);
            cluster.get(2).executeInternal(withKeyspace("DELETE m['b'] FROM %s.t_elements USING TIMESTAMP 200 WHERE pk = ? AND ck = 2"), pk);
            cluster.get(3).executeInternal(withKeyspace("UPDATE %s.t_elements USING TIMESTAMP 200 SET m = {'c': 30} WHERE pk = ? AND ck = 3"), pk);
            // The row only exists because of an element that is not queried.
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_elements USING TIMESTAMP 200 WHERE pk = ? AND ck = 4"), pk);
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_elements USING TIMESTAMP 300 SET o['y'] = 1 WHERE pk = ? AND ck = 4"), pk);
            cluster.get(3).executeInternal(withKeyspace("DELETE FROM %s.t_elements USING TIMESTAMP 200 WHERE pk = ? AND ck >= 5 AND ck < 6"), pk);
            cluster.get(1).executeInternal(withKeyspace("DELETE m FROM %s.t_elements USING TIMESTAMP 200 WHERE pk = ? AND ck = 7"), pk);
        }
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            if (isFlushed)
                cluster.forEach(node -> node.flush(KEYSPACE));
            // Reads that no longer find a difference are answered from digests.
            for (int pk = 1; pk <= 2; pk++)
            {
                Object[][] forward = { row(1, 20, ImmutableMap.of("b", 20, "c", 3), 1), row(2, null, ImmutableMap.of("c", 3), 1), row(3, null, ImmutableMap.of("c", 30), 1),
                                       row(4, null, null, null), row(6, 2, ImmutableMap.of("b", 2, "c", 3), 1), row(8, null, null, null) };
                String query = withKeyspace("SELECT ck, m['b'], m['b'..'c'], v FROM %s.t_elements WHERE pk = " + pk);
                assertRows(cluster.coordinator(1).execute(query, ConsistencyLevel.ALL), forward);
                assertRows(cluster.coordinator(2).execute(query + " AND ck IN (1, 4, 5, 8)", ConsistencyLevel.ALL), forward[0], forward[3], forward[5]);
                assertRows(cluster.coordinator(3).execute(query + " ORDER BY ck DESC", ConsistencyLevel.ALL),
                           forward[5], forward[4], forward[3], forward[2], forward[1], forward[0]);
            }
        }
        // The queried elements were repaired.
        for (int node = 1; node <= 3; node++)
            for (int pk = 1; pk <= 2; pk++)
                assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT ck, m['b'] FROM %s.t_elements WHERE pk = ? AND ck IN (1, 2, 3, 6)"), pk),
                           row(1, 20), row(2, null), row(3, null), row(6, 2));
    }

    @Test
    public void testReadRepairIsAwaitedForReadTimeout()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_timeout (pk int PRIMARY KEY, v int)"));
        cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_timeout (pk, v) VALUES (1, 1)"));

        long[] timeouts = cluster.get(1).callOnInstance(() -> new long[]{ DatabaseDescriptor.getReadRpcTimeout(MILLISECONDS), DatabaseDescriptor.getWriteRpcTimeout(MILLISECONDS) });
        cluster.get(1).runOnInstance(() -> {
            DatabaseDescriptor.setReadRpcTimeout(2000);
            DatabaseDescriptor.setWriteRpcTimeout(200);
        });
        cluster.filters().verbs(Verb.READ_REPAIR_RSP.id).to(1).drop();
        long start = System.nanoTime();
        try
        {
            cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t_timeout WHERE pk = 1"), ConsistencyLevel.ALL);
            fail("The read should time out");
        }
        catch (Exception e)
        {
            // The exception is of another class loader.
            assertTrue(e.toString(), e.getClass().toString().contains("ReadTimeoutException"));
            assertTrue(System.nanoTime() - start > MILLISECONDS.toNanos(1900));
        }
        finally
        {
            cluster.filters().reset();
            cluster.get(1).runOnInstance(() -> {
                DatabaseDescriptor.setReadRpcTimeout(timeouts[0]);
                DatabaseDescriptor.setWriteRpcTimeout(timeouts[1]);
            });
        }
    }

    @Test
    public void testReadRepairGoesToAnotherReplicaIfOneDoesNotAnswer()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_lost (pk int PRIMARY KEY, v int) WITH speculative_retry = '50ms' AND additional_write_policy = '50ms'"));
        cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_lost (pk, v) VALUES (1, 1)"));

        cluster.filters().verbs(Verb.TRIE_READ_REQ.id).to(2).drop();
        cluster.filters().verbs(Verb.READ_REPAIR_REQ.id).to(3).drop();
        try
        {
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t_lost WHERE pk = 1"), ConsistencyLevel.QUORUM), row(1, 1));
        }
        finally
        {
            cluster.filters().reset();
        }
        assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT * FROM %s.t_lost WHERE pk = 1")), row(1, 1));
        assertRows(cluster.get(3).executeInternal(withKeyspace("SELECT * FROM %s.t_lost WHERE pk = 1")));
    }

    @Test
    public void testAggregationOfRowsThatReplicasDisagreeOn()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_aggregation (pk int, ck blob, v int, PRIMARY KEY (pk, ck))"));
        int rows = 100;
        for (int i = 0; i < rows; i++)
        {
            // Zeros take more space in the byte-comparable encoding.
            ByteBuffer ck = ByteBuffer.allocate(200);
            for (int j = 1; j < ck.capacity(); j += 2)
                ck.put(j, (byte) (i + 1));
            for (int pk = 1; pk <= 2; pk++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_aggregation (pk, ck, v) VALUES (?, ?, 0) USING TIMESTAMP 100"), ConsistencyLevel.ALL, pk, ck);
                cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t_aggregation (pk, ck, v) VALUES (?, ?, 1) USING TIMESTAMP 200"), pk, ck);
            }
        }
        cluster.get(1).runOnInstance(() -> DatabaseDescriptor.setAggregationSubPageSize(PageSize.inBytes(4096)));

        assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT count(*), sum(v) FROM %s.t_aggregation WHERE pk = 1"), ConsistencyLevel.ALL),
                   row((long) rows, rows));
        String count = withKeyspace("SELECT count(*) FROM %s.t_aggregation WHERE pk = 2");
        assertEquals(rows, (long) cluster.get(1).callOnInstance(() -> {
            ResultMessage.Rows result = (ResultMessage.Rows) execute(count, "ALL", true);
            return LongType.instance.compose(result.result.rows.get(0).get(0));
        }));
    }

    @Test
    public void testSensors()
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_sensors (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));
        for (int ck = 0; ck < 10; ck++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_sensors (pk, ck, v) VALUES (1, ?, 'value')"), ConsistencyLevel.ALL, ck);

        for (String select : List.of("SELECT * FROM %s.t_sensors WHERE pk = 1",
                                     "SELECT * FROM %s.t_sensors",
                                     "SELECT count(*) FROM %s.t_sensors WHERE pk = 1"))
        {
            String query = withKeyspace(select);
            for (boolean forClient : new boolean[]{ false, true })
            {
                double bytes = readSensor(query, "ONE", forClient, "READ_BYTES");
                assertTrue(query, bytes > 0);
                assertEquals(query, 3 * bytes, readSensor(query, "ALL", forClient, "READ_BYTES"), 0);
                assertTrue(query, readSensor(query, "ALL", forClient, "READ_EXECUTION_TIME") > 0);
            }
        }
    }

    private static double readSensor(String query, String consistency, boolean forClient, String type)
    {
        return cluster.get(1).callOnInstance(() -> {
            ByteBuffer value = execute(query, consistency, forClient).getCustomPayload().get(type + "_REQUEST." + KEYSPACE + ".t_sensors");
            return value == null ? 0 : ByteBufferUtil.toDouble(value);
        });
    }

    private static ResultMessage<?> execute(String query, String consistency, boolean forClient)
    {
        QueryHandler.Prepared prepared = QueryProcessor.prepareInternal(query);
        SelectStatement select = (SelectStatement) prepared.statement;
        QueryOptions options = QueryOptions.create(org.apache.cassandra.db.ConsistencyLevel.valueOf(consistency),
                                                   null, false, PageSize.inRows(100), null, null,
                                                   ProtocolVersion.CURRENT, prepared.keyspace);
        Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
        return forClient ? select.executeForClient(QueryProcessor.internalQueryState(), options, requestTime)
                         : select.execute(QueryProcessor.internalQueryState(), options, requestTime);
    }
}
