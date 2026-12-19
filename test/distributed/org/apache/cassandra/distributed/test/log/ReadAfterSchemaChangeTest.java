/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test.log;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Arrays;
import java.util.Collections;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.exceptions.PreparedQueryNotFoundException;
import org.apache.cassandra.exceptions.StaleTableMetadataException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryInfoTrackerTest.TestQueryInfoTracker;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.transport.messages.ExecuteMessage;
import org.apache.cassandra.transport.messages.ResultMessage;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_ACK;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_ACK2;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_SYN;
import static org.apache.cassandra.net.Verb.TCM_NOTIFY_REQ;
import static org.apache.cassandra.net.Verb.TCM_REPLICATION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class ReadAfterSchemaChangeTest extends TestBaseImpl
{
    private static Cluster CLUSTER;
    private static com.datastax.driver.core.Cluster DRIVER;
    private static Session SESSION;

    private static volatile CQLStatement parsedStatement;

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        DatabaseDescriptor.clientInitialization();
        CLUSTER = init(Cluster.build(3).withConfig(config -> config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)).start());
        InetSocketAddress node2 = new InetSocketAddress("127.0.0.2", 9042);
        DRIVER = com.datastax.driver.core.Cluster.builder()
                                                 .addContactPointsWithPorts(node2)
                                                 .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(), Collections.singletonList(node2)))
                                                 .build();
        SESSION = DRIVER.connect();
    }

    @AfterClass
    public static void tearDownCluster()
    {
        if (SESSION != null)
            SESSION.close();
        if (DRIVER != null)
            DRIVER.close();
        if (CLUSTER != null)
            CLUSTER.close();
    }

    @Test
    public void testPreparedSelectAfterAddColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.prepared_add (pk int PRIMARY KEY, v int)"));
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.prepared_add (pk, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
        PreparedStatement select = SESSION.prepare(withKeyspace("SELECT pk, v FROM %s.prepared_add WHERE pk = ?"));

        withNode2Behind(withKeyspace("ALTER TABLE %s.prepared_add ADD v2 int"), () -> {
            Row row = SESSION.execute(select.bind(1).setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM)).one();
            assertEquals(1, row.getInt("v"));
        });
    }

    @Test
    public void testSimpleSelectAfterAddColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.simple_add (pk int PRIMARY KEY, v int)"));
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.simple_add (pk, v) VALUES (1, 1)"), ConsistencyLevel.ALL);

        withNode2Behind(withKeyspace("ALTER TABLE %s.simple_add ADD v2 int"), () -> {
            SimpleStatement select = new SimpleStatement(withKeyspace("SELECT * FROM %s.simple_add WHERE pk = 1"));
            Row row = SESSION.execute(select.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM)).one();
            assertEquals(1, row.getInt("v"));
            assertTrue(row.getColumnDefinitions().contains("v2"));
        });
    }

    @Test
    public void testPreparedIndexSelectAfterAddColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.prepared_index (pk int PRIMARY KEY, v int)"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX prepared_index_v ON %s.prepared_index (v)"));
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.prepared_index (pk, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
        PreparedStatement select = SESSION.prepare(withKeyspace("SELECT pk FROM %s.prepared_index WHERE v = ?"));

        withNode2Behind(withKeyspace("ALTER TABLE %s.prepared_index ADD v2 int"), () -> {
            Row row = SESSION.execute(select.bind(1).setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM)).one();
            assertEquals(1, row.getInt("pk"));
        });
    }

    @Test
    public void testPreparedSelectAfterDropTable() throws IOException
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.prepared_drop (pk int PRIMARY KEY, v int)"));
        try (SimpleClient client = SimpleClient.builder("127.0.0.2", 9042).build().connect(false))
        {
            ResultMessage.Prepared select = client.prepare(withKeyspace("SELECT pk, v FROM %s.prepared_drop WHERE pk = ?"));

            withNode2Behind(withKeyspace("DROP TABLE %s.prepared_drop"), () -> {
                QueryOptions options = QueryOptions.forInternalCalls(org.apache.cassandra.db.ConsistencyLevel.QUORUM,
                                                                     Collections.singletonList(Int32Type.instance.decompose(1)));
                Message.Response response = client.execute(new ExecuteMessage(select.statementId, select.resultMetadataId, options), false);
                assertThat(response).isInstanceOf(ErrorMessage.class);
                assertThat(((ErrorMessage) response).error).isInstanceOf(PreparedQueryNotFoundException.class);
                assertEquals(select.statementId, ((PreparedQueryNotFoundException) ((ErrorMessage) response).error).id);
            });
        }
    }

    @Test
    public void testSimpleSelectAfterDropTable()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.simple_drop (pk int PRIMARY KEY, v int)"));

        withNode2Behind(withKeyspace("DROP TABLE %s.simple_drop"), () -> {
            SimpleStatement select = new SimpleStatement(withKeyspace("SELECT * FROM %s.simple_drop WHERE pk = 1"));
            assertThatThrownBy(() -> SESSION.execute(select.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM)))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("table simple_drop does not exist");
        });
    }

    @Test
    public void testPreparedBatchAfterAddColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.prepared_batch (pk int PRIMARY KEY, l list<int>, a list<int>)"));
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.prepared_batch (pk, l) VALUES (1, [0])"), ConsistencyLevel.ALL);
        PreparedStatement setElement = SESSION.prepare(withKeyspace("UPDATE %s.prepared_batch SET l[0] = ? WHERE pk = ?"));
        PreparedStatement append = SESSION.prepare(withKeyspace("UPDATE %s.prepared_batch SET a = a + ? WHERE pk = ?"));

        withNode2Behind(withKeyspace("ALTER TABLE %s.prepared_batch ADD v int"), () -> {
            BatchStatement batch = new BatchStatement();
            batch.add(append.bind(Collections.singletonList(1), 1));
            batch.add(setElement.bind(1, 1));
            SESSION.execute(batch.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM));
        });

        // the append ran once, so the rejected attempt applied nothing
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT l, a FROM %s.prepared_batch WHERE pk = 1"), ConsistencyLevel.ALL),
                   row(Arrays.asList(1), Arrays.asList(1)));
    }

    @Test
    public void testReadTrackerAfterAddColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.tracked_read (pk int PRIMARY KEY, v int)"));
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.tracked_read (pk, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
        PreparedStatement select = SESSION.prepare(withKeyspace("SELECT v FROM %s.tracked_read WHERE pk = ?"));
        CLUSTER.get(2).runOnInstance(() -> StorageProxy.instance.registerQueryTracker(new TestQueryInfoTracker(KEYSPACE)));

        withNode2Behind(withKeyspace("ALTER TABLE %s.tracked_read ADD v2 int"), () -> {
            SESSION.execute(select.bind(1).setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM));
        });

        // the rejected read is reported as an error, the read after the driver prepares again as done
        CLUSTER.get(2).runOnInstance(() -> {
            TestQueryInfoTracker tracker = (TestQueryInfoTracker) StorageProxy.queryTracker();
            assertEquals(1, tracker.errorReads.get());
            assertEquals(1, tracker.reads.get());
        });
    }

    @Test
    public void testRangeReadTrackerAfterAddColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.tracked_range_read (pk int PRIMARY KEY, v int)"));
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.tracked_range_read (pk, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
        PreparedStatement select = SESSION.prepare(withKeyspace("SELECT v FROM %s.tracked_range_read"));
        CLUSTER.get(2).runOnInstance(() -> StorageProxy.instance.registerQueryTracker(new TestQueryInfoTracker(KEYSPACE)));

        withNode2Behind(withKeyspace("ALTER TABLE %s.tracked_range_read ADD v2 int"), () -> {
            SESSION.execute(select.bind().setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM));
        });

        CLUSTER.get(2).runOnInstance(() -> {
            TestQueryInfoTracker tracker = (TestQueryInfoTracker) StorageProxy.queryTracker();
            assertEquals(1, tracker.errorReads.get());
            assertEquals(1, tracker.rangeReads.get());
        });
    }

    @Test
    public void testTopKReadTrackerAfterAddColumn()
    {
        // one replica per range, so node 2 reads the ranges of nodes 1 and 3 from them
        CLUSTER.schemaChange("CREATE KEYSPACE tracked_topk_ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        CLUSTER.schemaChange("CREATE TABLE tracked_topk_ks.tracked_topk (pk int PRIMARY KEY, v vector<float, 2>)");
        CLUSTER.schemaChange("CREATE CUSTOM INDEX ON tracked_topk_ks.tracked_topk (v) USING 'StorageAttachedIndex'");
        SAIUtil.waitForIndexQueryable(CLUSTER, "tracked_topk_ks", 2);
        CLUSTER.coordinator(1).execute("INSERT INTO tracked_topk_ks.tracked_topk (pk, v) VALUES (1, [1.0, 1.0])", ConsistencyLevel.ONE);
        PreparedStatement select = SESSION.prepare("SELECT pk FROM tracked_topk_ks.tracked_topk ORDER BY v ANN OF [1.0, 1.0] LIMIT 1");
        CLUSTER.get(2).runOnInstance(() -> StorageProxy.instance.registerQueryTracker(new TestQueryInfoTracker("tracked_topk_ks")));

        withNode2Behind("ALTER TABLE tracked_topk_ks.tracked_topk ADD v2 int", () -> {
            Row row = SESSION.execute(select.bind()).one();
            assertEquals(1, row.getInt("pk"));
        });

        CLUSTER.get(2).runOnInstance(() -> {
            TestQueryInfoTracker tracker = (TestQueryInfoTracker) StorageProxy.queryTracker();
            assertEquals(1, tracker.errorReads.get());
            assertEquals(1, tracker.rangeReads.get());
        });
    }

    @Test
    public void testLocalSelectParsedBeforeAddColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.local_add (pk int PRIMARY KEY, v int)"));
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.local_add (pk, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
        String select = withKeyspace("SELECT * FROM %s.local_add WHERE pk = 1");
        CLUSTER.get(2).runOnInstance(() -> parsedStatement = QueryProcessor.getStatement(select, ClientState.forInternalCalls()));

        CLUSTER.schemaChange(withKeyspace("ALTER TABLE %s.local_add ADD v2 int"));

        CLUSTER.get(2).runOnInstance(() -> {
            QueryOptions options = QueryOptions.forInternalCalls(org.apache.cassandra.db.ConsistencyLevel.ONE, Collections.emptyList());
            assertThatThrownBy(() -> parsedStatement.execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution()))
            .isInstanceOf(StaleTableMetadataException.class);
        });
    }

    @Test
    public void testSimpleJsonBatchAfterDropColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.json_batch (pk int PRIMARY KEY, v int, l list<int>)"));
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.json_batch (pk, l) VALUES (1, [0])"), ConsistencyLevel.ALL);

        withNode2Behind(withKeyspace("ALTER TABLE %s.json_batch DROP v"), () -> {
            SimpleStatement batch = new SimpleStatement(withKeyspace("BEGIN BATCH " +
                                                                     "INSERT INTO %1$s.json_batch JSON ? DEFAULT UNSET; " +
                                                                     "UPDATE %1$s.json_batch SET l[0] = 1 WHERE pk = 1; " +
                                                                     "APPLY BATCH"),
                                                        "{\"pk\": 2, \"v\": 2}");
            assertThatThrownBy(() -> SESSION.execute(batch.setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.QUORUM)))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("unrecognized column");
        });

        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT pk, l FROM %s.json_batch"), ConsistencyLevel.ALL),
                   row(1, Arrays.asList(0)));
    }

    @Test
    public void testLocalListUpdateParsedBeforeAddColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.local_list (pk int PRIMARY KEY, l list<int>)"));
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.local_list (pk, l) VALUES (1, [0])"), ConsistencyLevel.ALL);
        String update = withKeyspace("UPDATE %s.local_list SET l[0] = 1 WHERE pk = 1");
        CLUSTER.get(2).runOnInstance(() -> parsedStatement = QueryProcessor.getStatement(update, ClientState.forInternalCalls()));

        CLUSTER.schemaChange(withKeyspace("ALTER TABLE %s.local_list ADD v int"));

        CLUSTER.get(2).runOnInstance(() -> {
            QueryOptions options = QueryOptions.forInternalCalls(org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL, Collections.emptyList());
            assertThatThrownBy(() -> parsedStatement.executeLocally(QueryState.forInternalCalls(), options))
            .isInstanceOf(StaleTableMetadataException.class);
        });
    }

    @Test
    public void testConditionalUpdateParsedBeforeAddColumn()
    {
        testConditionalParsedBeforeAddColumn("cas_update", "UPDATE %s.cas_update SET v = 2 WHERE pk = 1 IF v = 1");
    }

    @Test
    public void testConditionalBatchParsedBeforeAddColumn()
    {
        testConditionalParsedBeforeAddColumn("cas_batch", "BEGIN BATCH UPDATE %s.cas_batch SET v = 2 WHERE pk = 1 IF v = 1; APPLY BATCH");
    }

    private static void testConditionalParsedBeforeAddColumn(String table, String conditional)
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk int PRIMARY KEY, v int)"));
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (pk, v) VALUES (1, 1)"), ConsistencyLevel.ALL);
        String statement = withKeyspace(conditional);
        CLUSTER.get(2).runOnInstance(() -> parsedStatement = QueryProcessor.getStatement(statement, ClientState.forInternalCalls()));

        CLUSTER.schemaChange(withKeyspace("ALTER TABLE %s." + table + " ADD v2 int"));

        CLUSTER.get(2).runOnInstance(() -> {
            QueryOptions options = QueryOptions.forInternalCalls(org.apache.cassandra.db.ConsistencyLevel.QUORUM, Collections.emptyList());
            Config.PaxosVariant paxosVariant = Paxos.getPaxosVariant();
            try
            {
                for (Config.PaxosVariant variant : new Config.PaxosVariant[]{ Config.PaxosVariant.v1, Config.PaxosVariant.v2 })
                {
                    Paxos.setPaxosVariant(variant);
                    assertThatThrownBy(() -> parsedStatement.execute(QueryState.forInternalCalls(), options, Dispatcher.RequestTime.forImmediateExecution()))
                    .isInstanceOf(StaleTableMetadataException.class);
                }
            }
            finally
            {
                Paxos.setPaxosVariant(paxosVariant);
            }
            QueryOptions nodeLocal = QueryOptions.forInternalCalls(org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL, Collections.emptyList());
            assertThatThrownBy(() -> parsedStatement.executeLocally(QueryState.forInternalCalls(), nodeLocal))
            .isInstanceOf(StaleTableMetadataException.class);
        });
    }

    /**
     * Runs the schema change on node1 while node2 doesn't learn about it, then runs the query through node2, which
     * learns about it only from the replicas rejecting its reads.
     */
    private static void withNode2Behind(String schemaChange, Runnable query)
    {
        try
        {
            CLUSTER.filters()
                   .inbound()
                   .verbs(TCM_REPLICATION.id, TCM_NOTIFY_REQ.id, GOSSIP_DIGEST_SYN.id, GOSSIP_DIGEST_ACK.id, GOSSIP_DIGEST_ACK2.id)
                   .to(2)
                   .drop();
            long epochBefore = CLUSTER.get(2).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
            CLUSTER.coordinator(1).execute(schemaChange, ConsistencyLevel.ONE);
            CLUSTER.get(3).runOnInstance(() -> {
                try
                {
                    ClusterMetadataService.instance().awaitAtLeast(Epoch.create(epochBefore).nextEpoch());
                }
                catch (Exception e)
                {
                    throw new RuntimeException(e);
                }
            });
            assertEquals(epochBefore, (long) CLUSTER.get(2).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch()));

            query.run();
        }
        finally
        {
            CLUSTER.filters().reset();
            ClusterUtils.waitForCMSToQuiesce(CLUSTER, CLUSTER.get(1));
        }
    }
}
