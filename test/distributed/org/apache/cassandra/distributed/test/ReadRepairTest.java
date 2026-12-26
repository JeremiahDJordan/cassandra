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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.checkerframework.checker.nullness.qual.Nullable;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.concurrent.ExecutorFactory;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters.Filter;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.accord.AccordTestBase;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.metrics.ReadRepairMetrics;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.service.reads.repair.BlockingReadRepair;
import org.apache.cassandra.service.reads.repair.ReadRepairStrategy;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.utils.concurrent.Condition;
import org.apache.cassandra.utils.concurrent.CountDownLatch;
import org.apache.cassandra.utils.concurrent.Future;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_ALTER_RF_DURING_RANGE_MOVEMENT;
import static org.apache.cassandra.db.Keyspace.open;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertEquals;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.READ_REPAIR_REQ;
import static org.apache.cassandra.net.Verb.READ_REPAIR_RSP;
import static org.apache.cassandra.net.Verb.READ_REQ;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.apache.cassandra.utils.concurrent.Condition.newOneTimeCondition;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class ReadRepairTest extends TestBaseImpl
{
    private static int tableNum = 0;
    private String tableName;

    private void incrementTableName()
    {
        tableName = "tbl" + tableNum++;
    }

    @Before
    public void setup()
    {
        incrementTableName();
        System.gc();
        System.gc();
    }

    /**
     * Tests basic behaviour of read repair with {@code BLOCKING} read repair strategy.
     */
    @Test
    public void testBlockingReadRepair() throws Throwable
    {
        testReadRepair(ReadRepairStrategy.BLOCKING, false);
        incrementTableName();
        testReadRepair(ReadRepairStrategy.BLOCKING, true);
    }
    /**
     *
     * Tests basic behaviour of read repair with {@code NONE} read repair strategy.
     */
    @Test
    public void testNoneReadRepair() throws Throwable
    {
        testReadRepair(ReadRepairStrategy.NONE);
    }

    private void testReadRepair(ReadRepairStrategy strategy) throws Throwable
    {
        testReadRepair(strategy, false);
    }

    private void testReadRepair(ReadRepairStrategy strategy, boolean brrThroughAccord) throws Throwable {
        try (Cluster cluster = init(Cluster.create(3, c -> c.with(Feature.GOSSIP, Feature.NETWORK)))) {
            TransactionalMode transactionalMode = brrThroughAccord ? TransactionalMode.test_unsafe_writes : TransactionalMode.off;
            cluster.schemaChange(withKeyspace("CREATE TABLE %s." + tableName + " (k int, c int, v int, PRIMARY KEY (k, c)) WITH transactional_mode='" + transactionalMode.toString().toLowerCase() + '\'' +
                    String.format(" AND read_repair='%s'", strategy)));
            AccordTestBase.ensureTableIsAccordManaged(cluster, KEYSPACE, "t");

            Object[] row = row(1, 1, 1);
            String insertQuery = withKeyspace("INSERT INTO %s." + tableName + " (k, c, v) VALUES (?, ?, ?)");
            String selectQuery = withKeyspace("SELECT * FROM %s." + tableName + " WHERE k=1");

            // insert data in two nodes, simulating a quorum write that has missed one node
            cluster.get(1).executeInternal(insertQuery, row);
            cluster.get(2).executeInternal(insertQuery, row);

            // verify that the third node doesn't have the row
            assertRows(cluster.get(3).executeInternal(selectQuery));

            // read with CL=QUORUM to trigger read repair, force 3 to be involved in the read so that read repair
            // will occur
            Filter blockReadFromOne = cluster.filters().inbound().from(3).to(1).verbs(READ_REQ.id).drop();
            assertRows(cluster.coordinator(3).execute(selectQuery, QUORUM), row);
            blockReadFromOne.off();

            // verify whether the coordinator has the repaired row depending on the read repair strategy
            if (strategy == ReadRepairStrategy.NONE)
                assertRows(cluster.get(3).executeInternal(selectQuery));
            else
                assertRows(cluster.get(3).executeInternal(selectQuery), row);
        }
    }

    @Test
    public void readRepairTimeoutTest() throws Throwable
    {
        try (Cluster cluster = init(Cluster.create(3, c -> c.with(Feature.GOSSIP, Feature.NETWORK)))) {
            final long reducedReadTimeout = 3000L;
            cluster.forEach(i -> i.runOnInstance(() -> DatabaseDescriptor.setReadRpcTimeout(reducedReadTimeout)));
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH read_repair='blocking'");
            cluster.get(1).executeInternal("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v) VALUES (1, 1, 1)");
            cluster.get(2).executeInternal("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v) VALUES (1, 1, 1)");
            assertRows(cluster.get(3).executeInternal("SELECT * FROM " + KEYSPACE + "." + tableName + " WHERE pk = 1"));
            cluster.verbs(READ_REPAIR_RSP).to(1).drop();
            final long start = currentTimeMillis();
            try
            {
                cluster.coordinator(1).execute("SELECT * FROM " + KEYSPACE + "." + tableName + " WHERE pk = 1", ConsistencyLevel.ALL);
                fail("Read timeout expected but it did not occur");
            }
            catch (Exception ex)
            {
                // the containing exception class was loaded by another class loader. Comparing the message as a workaround to assert the exception
                assertTrue(ex.getClass().toString().contains("ReadTimeoutException"));
                long actualTimeTaken = currentTimeMillis() - start;
                long magicDelayAmount = 100L; // it might not be the best way to check if the time taken is around the timeout value.
                // Due to the delays, the actual time taken from client perspective is slighly more than the timeout value
                assertTrue(actualTimeTaken > reducedReadTimeout);
                // But it should not exceed too much
                assertTrue(actualTimeTaken < reducedReadTimeout + magicDelayAmount);
                assertRows(cluster.get(3).executeInternal("SELECT * FROM " + KEYSPACE + "." + tableName + " WHERE pk = 1"),
                        row(1, 1, 1)); // the partition happened when the repaired node sending back ack. The mutation should be in fact applied.
            }
        }
    }

    /**
     * A range read waits for its read repair until the range request timeout.
     */
    @Test
    public void rangeReadRepairTimeoutTest() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(config -> config.set("read_request_timeout", "1s")
                                                                         .set("write_request_timeout", "10s")
                                                                         .set("range_request_timeout", "60s"))
                                             .start()))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH read_repair='blocking'");
            cluster.get(1).executeInternal("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v) VALUES (1, 1, 1)");
            // the repair waits half of the write timeout for the ack before the read timeout applies, and the callback
            // expires after the write timeout
            cluster.filters().inbound().verbs(READ_REPAIR_RSP.id).to(1).messagesMatching((from, to, message) -> {
                Uninterruptibles.sleepUninterruptibly(6, TimeUnit.SECONDS);
                return false;
            }).drop();

            assertRows(cluster.coordinator(1).execute("SELECT * FROM " + KEYSPACE + ".tbl", ALL), row(1, 1, 1));
        }
    }

    @Test
    public void failingReadRepairTest() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(3).start()))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + "." + tableName + " (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH read_repair='blocking'");

            for (int i = 1 ; i <= 2 ; ++i)
                cluster.get(i).executeInternal("INSERT INTO " + KEYSPACE + "." + tableName + " (pk, ck, v) VALUES (1, 1, 1)");

            assertRows(cluster.get(3).executeInternal("SELECT * FROM " + KEYSPACE + "." + tableName + " WHERE pk = 1"));

            cluster.filters().verbs(READ_REPAIR_REQ.id).to(3).drop();
            assertRows(cluster.coordinator(1).execute("SELECT * FROM " + KEYSPACE + "." + tableName + " WHERE pk = 1",
                                                      ConsistencyLevel.QUORUM),
                       row(1, 1, 1));

            // Data was not repaired
            assertRows(cluster.get(3).executeInternal("SELECT * FROM " + KEYSPACE + "." + tableName + " WHERE pk = 1"));
        }
    }

    @Test
    public void movingTokenReadRepairTest() throws Throwable
    {
        // TODO: rewrite using FuzzTestBase to control progress through decommission
        // TODO: fails with vnode enabled
        try (Cluster cluster = init(Cluster.build(4).withoutVNodes().start(), 3))
        {
            List<Token> tokens = cluster.tokens();

            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH read_repair='blocking'");

            int i = 0;
            while (true)
            {
                Token t = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(i));
                // the list of tokens uses zero-based numbering, whereas the cluster nodes use one-based numbering
                if (t.compareTo(tokens.get(2 - 1)) < 0 && t.compareTo(tokens.get(1 - 1)) > 0)
                    break;
                ++i;
            }

            // write only to #4
            cluster.get(4).executeInternal("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v) VALUES (?, 1, 1)", i);
            Callable<Epoch> pending = ClusterUtils.pauseBeforeCommit(cluster.get(1), (transformation -> transformation.kind() == Transformation.Kind.MID_LEAVE));
            Thread t = new Thread(() -> cluster.get(2).nodetoolResult("decommission").asserts().success());
            t.start();
            pending.call();

            // prevent #4 from reading or writing to #3, so our QUORUM must contain #2 and #4
            // since #1 is taking over the range, this means any read-repair must make it to #1 as well
            // (as a speculative repair in this case, as we prefer to send repair mutations to the initial
            // set of read replicas, which are 2 and 3 here).
            cluster.filters().verbs(READ_REQ.id).from(4).to(3).drop();
            cluster.filters().verbs(READ_REPAIR_REQ.id).from(4).to(3).drop();
            assertRows(cluster.coordinator(4).execute("SELECT * FROM " + KEYSPACE + ".tbl WHERE pk = ?",
                                                      ConsistencyLevel.QUORUM, i),
                       row(i, 1, 1));
            // verify that #1 receives the write
            assertRows(cluster.get(1).executeInternal("SELECT * FROM " + KEYSPACE + ".tbl WHERE pk = ?", i),
                       row(i, 1, 1));
            ClusterUtils.unpauseCommits(cluster.get(1));
            t.join();
        }
    }

    @Test
    public void epochBumpReadRepairSuccessTest() throws Throwable
    {
        // node1 will not own the token after the bootstrap, so if we make sure the quorum is nodes 2, 3, it should be ok
        epochBumpReadRepairTestHelper(false, 1);
    }

    @Test
    public void epochBumpReadRepairFailureTest() throws Throwable
    {
        // node1 will not own the token after the bootstrap, so if we make the quorum nodes 1, 2, it should fail the read
        // since it will get the read repair response from node1
        epochBumpReadRepairTestHelper(true, 3);
    }


    public void epochBumpReadRepairTestHelper(boolean shouldFail, int avoidReadRepair) throws Throwable
    {
        TokenSupplier tokenSupplier = TokenSupplier.evenlyDistributedTokens(4);
        try (Cluster cluster = init(Cluster.build()
                                           .withNodes(3)
                                           .withTokenSupplier(tokenSupplier)
                                           .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0"))
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK))
                                           .withInstanceInitializer(BlockingRRByteBuddy::install)
                                           .start()))
        {
            List<Token> tokens = cluster.tokens();
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH read_repair='blocking'");

            int i = 0;
            // find key that lives on node2,3,4 after bootstrap
            while (true)
            {
                Token t = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(i));
                // the list of tokens uses zero-based numbering, whereas the cluster nodes use one-based numbering
                if (t.compareTo(tokens.get(2 - 1)) < 0 && t.compareTo(tokens.get(1 - 1)) > 0)
                    break;
                ++i;
            }

            cluster.get(2).executeInternal("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v) VALUES (?, 1, 1)", i);
            Callable<Epoch> pending = ClusterUtils.pauseBeforeCommit(cluster.get(1), (transformation -> transformation.kind() == Transformation.Kind.FINISH_JOIN));
            Thread bootstrapThread = new Thread(() -> bootstrapAndJoinNode(cluster));
            bootstrapThread.start();
            cluster.get(2).runOnInstance(() -> BlockingRRByteBuddy.active.set(true));

            cluster.filters().verbs(READ_REQ.id).from(2).to(avoidReadRepair).drop();
            cluster.filters().verbs(READ_REPAIR_REQ.id).from(2).to(avoidReadRepair).drop();
            AtomicReference<Exception> exception = new AtomicReference<>(null);
            int finali = i;
            Thread readThread = new Thread(() -> {
                try
                {
                    cluster.coordinator(2).execute("SELECT * FROM " + KEYSPACE + ".tbl WHERE pk = ?", ConsistencyLevel.QUORUM, finali);
                }
                catch (Exception e)
                {
                    exception.set(e);
                }
            } );
            readThread.start();
            pending.call();
            long mark = cluster.get(2).logs().mark();
            ClusterUtils.unpauseCommits(cluster.get(1));
            bootstrapThread.join();
            cluster.get(2).logs().watchFor(mark, "Enacted FinishJoin");
            cluster.get(2).runOnInstance(() -> BlockingRRByteBuddy.waitForBootstrap.decrement());
            readThread.join();

            if (!shouldFail)
            {
                Assert.assertNull(exception.get());
                for (int node = 2; node <= 3; node++)
                {
                    assertRows(cluster.get(node).executeInternal("SELECT * FROM " + KEYSPACE + ".tbl WHERE pk = ?", i),
                               row(i, 1, 1));
                }
            }
            else
            {
                Exception e = exception.get();
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("During operation execution, for keyspace distributed_test_keyspace at QUORUM the ring has changed"));
                Assert.assertTrue(e.getMessage().contains("Remaining required: 1"));
            }
        }
    }

    public static class BlockingRRByteBuddy
    {
        static AtomicBoolean active = new AtomicBoolean();
        static CountDownLatch waitForBootstrap = CountDownLatch.newCountDownLatch(1);
        static void install(ClassLoader cl, int nodeNumber)
        {
            // Only on coordinating node
            if (nodeNumber == 2)
            {
                new ByteBuddy().rebase(BlockingReadRepair.class)
                               .method(named("awaitWrites"))
                               .intercept(MethodDelegation.to(BlockingRRByteBuddy.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);
            }
        }

        public static void awaitWrites(@SuperCall Callable<Void> zuper) throws Exception
        {
            if (active.get())
                waitForBootstrap.await();
            zuper.call();
        }
    }

    /**
     * Test that there is no read repair with RF=1, and that altering it to RF>1 doesn't trigger any repair by
     * itself but following queries will use read repair accordingly with the new RF.
     */
    @Test
    public void alterRFAndRunReadRepair() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(2).start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = " +
                                              "{'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, a int, b int)" +
                                              " WITH read_repair='blocking'"));

            // insert a row that will only get to one node due to the RF=1
            Object[] row = row(1, 1, 1);
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t (k, a, b) VALUES (?, ?, ?)"), row);

            // flush to ensure reads come from sstables
            cluster.get(1).flush(KEYSPACE);

            // at RF=1 it shouldn't matter which node we query, as the data should always come from the only replica
            String query = withKeyspace("SELECT * FROM %s.t WHERE k = 1");
            for (int i = 1; i <= cluster.size(); i++)
                assertRows(cluster.coordinator(i).execute(query, ALL), row);

            // at RF=1 the prevoius queries shouldn't have triggered read repair
            assertRows(cluster.get(1).executeInternal(query), row);
            assertRows(cluster.get(2).executeInternal(query));

            // alter RF
            ALLOW_ALTER_RF_DURING_RANGE_MOVEMENT.setBoolean(true);
            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = " +
                                              "{'class': 'SimpleStrategy', 'replication_factor': 2}"));

            // altering the RF shouldn't have triggered any read repair
            assertRows(cluster.get(1).executeInternal(query), row);
            assertRows(cluster.get(2).executeInternal(query));

            // query again at CL=ALL, this time the data should be repaired
            assertRows(cluster.coordinator(2).execute(query, ALL), row);
            assertRows(cluster.get(1).executeInternal(query), row);
            assertRows(cluster.get(2).executeInternal(query), row);
        }
    }

    @Test
    public void testRangeSliceQueryWithTombstonesInMemory() throws Throwable
    {
        testRangeSliceQueryWithTombstones(false);
    }

    @Test
    public void testRangeSliceQueryWithTombstonesOnDisk() throws Throwable
    {
        testRangeSliceQueryWithTombstones(true);
    }

    /**
     * Verify that range queries with CL>ONE don't do unnecessary read-repairs when there are tombstones.
     * <p>
     * See CASSANDRA-8989 and CASSANDRA-9502.
     * <p>
     * Migrated from Python dtest read_repair_test.py:TestReadRepair.test_range_slice_query_with_tombstones()
     */
    private void testRangeSliceQueryWithTombstones(boolean flush) throws Throwable
    {
        try (Cluster cluster = init(Cluster.create(2)))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, PRIMARY KEY(k, c))"));

            ICoordinator coordinator = cluster.coordinator(1);

            // insert some rows in all nodes
            String insertQuery = withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, ?, ?)");
            for (int k = 0; k < 10; k++)
            {
                for (int c = 0; c < 10; c++)
                    coordinator.execute(insertQuery, ALL, k, c, k * c);
            }

            // delete a subset of the inserted partitions, plus some others that don't exist
            String deletePartitionQuery = withKeyspace("DELETE FROM %s.t WHERE k = ?");
            for (int k = 5; k < 15; k++)
            {
                coordinator.execute(deletePartitionQuery, ALL, k);
            }

            // delete some of the rows of some of the partitions, including deleted and not deleted partitions
            String deleteRowQuery = withKeyspace("DELETE FROM %s.t WHERE k = ? AND c = ?");
            for (int k = 2; k < 7; k++)
            {
                for (int c = 0; c < 5; c++)
                    coordinator.execute(deleteRowQuery, ALL, k, c);
            }

            // delete some of the rows of some not-existent partitions, including deleted and never-written partitions
            for (int k = 12; k < 17; k++)
            {
                for (int c = 0; c < 5; c++)
                    coordinator.execute(deleteRowQuery, ALL, k, c);
            }

            // flush all the nodes if specified
            if (flush)
            {
                for (int n = 1; n <= cluster.size(); n++)
                    cluster.get(n).flush(KEYSPACE);
            }

            // run a bunch of queries verifying that they don't trigger read repair
            coordinator.execute(withKeyspace("SELECT * FROM %s.t LIMIT 100"), QUORUM);
            for (int k = 0; k < 15; k++)
            {
                coordinator.execute(withKeyspace("SELECT * FROM %s.t WHERE k=?"), QUORUM, k);
                for (int c = 0; c < 10; c++)
                {
                    coordinator.execute(withKeyspace("SELECT * FROM %s.t WHERE k=? AND c=?"), QUORUM, k, c);
                    coordinator.execute(withKeyspace("SELECT * FROM %s.t WHERE k=? AND c>?"), QUORUM, k, c);
                    coordinator.execute(withKeyspace("SELECT * FROM %s.t WHERE k=? AND c<?"), QUORUM, k, c);
                }
            }
            long requests = ReadRepairTester.readRepairRequestsCount(cluster.get(1), "t");
            assertEquals("No read repair requests were expected, found " + requests, 0, requests);
        }
    }

    @Test
    public void readRepairRTRangeMovementTest() throws IOException
    {
        if (true)
            return;
        ExecutorPlus es = ExecutorFactory.Global.executorFactory().sequential("query-executor");
        String key = "test1";
        try (Cluster cluster = init(Cluster.build()
                                           .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                                       .set("read_request_timeout", String.format("%dms", Integer.MAX_VALUE))
                                                                       .set("native_transport_timeout", String.format("%dms", Integer.MAX_VALUE))
                                           )
                                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                                           .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "dc0", "rack0"))
                                           .withNodes(3)
                                           .start()))
        {
            cluster.schemaChange("CREATE TABLE distributed_test_keyspace.tbl (\n" +
                                 "    key text,\n" +
                                 "    column1 int,\n" +
                                 "    PRIMARY KEY (key, column1)\n" +
                                 ") WITH CLUSTERING ORDER BY (column1 ASC)");

            cluster.forEach(i -> i.runOnInstance(() -> open(KEYSPACE).getColumnFamilyStore("tbl").disableAutoCompaction()));

            for (int i = 1; i <= 2; i++)
            {
                cluster.get(i).executeInternal("DELETE FROM distributed_test_keyspace.tbl USING TIMESTAMP 50 WHERE key=?;", key);
                cluster.get(i).executeInternal("DELETE FROM distributed_test_keyspace.tbl USING TIMESTAMP 80 WHERE key=? and column1 >= ? and column1 < ?;", key, 10, 100);
                cluster.get(i).executeInternal("DELETE FROM distributed_test_keyspace.tbl USING TIMESTAMP 70 WHERE key=? and column1 = ?;", key, 30);
                cluster.get(i).flush(KEYSPACE);
            }
            cluster.get(3).executeInternal("DELETE FROM distributed_test_keyspace.tbl USING TIMESTAMP 100 WHERE key=?;", key);
            cluster.get(3).flush(KEYSPACE);

            // pause the read until we have bootstrapped a new node below
            Condition continueRead = newOneTimeCondition();
            Condition readStarted = newOneTimeCondition();
            cluster.filters().outbound().from(3).to(1,2).verbs(READ_REQ.id).messagesMatching((i, i1, iMessage) -> {
                try
                {
                    readStarted.signalAll();
                    continueRead.await();
                }
                catch (InterruptedException e)
                {
                    throw new RuntimeException(e);
                }
                return false;
            }).drop();

            String query = "SELECT * FROM distributed_test_keyspace.tbl WHERE key=? and column1 >= ? and column1 <= ?";
            Future<Object[][]> read = es.submit(() -> cluster.coordinator(3).execute(query, ALL, key, 20, 40));
            read.addCallback(new FutureCallback<Object[][]>()
            {
                @Override
                public void onSuccess(Object @Nullable [][] objects)
                {
                    Assert.fail("Expected read failure because replica placements have become incompatible during execution");
                }

                @Override
                public void onFailure(Throwable t) {}
            });
            readStarted.await();
            IInstanceConfig config = cluster.newInstanceConfig();
            config.set("auto_bootstrap", true);
            cluster.bootstrap(config).startup();
            continueRead.signalAll();
            read.get();
        }
        catch (ExecutionException e)
        {
            Throwable cause = e.getCause();
            Matcher matcher = Pattern.compile("Operation failed - received (\\d+) responses and 1 failures: INVALID_ROUTING from /127.0.0.2:7012").matcher(cause.getMessage());
            assertTrue("Expected a different error message, but got " + cause.getMessage(),
                              matcher.matches());
            int responses = Integer.valueOf(matcher.group(1));
            assertTrue(responses >= 1 && responses <= 3);
        }
        catch (InterruptedException e)
        {
            Assert.fail("Unexpected exception");
        }
        finally
        {
            es.shutdown();
        }
    }

    /**
     * Range queries before CASSANDRA-11427 will trigger read repairs for puregable tombstones on hosts that already
     * compacted given tombstones. This will result in constant transfer and compaction actions sourced by few nodes
     * seeding purgeable tombstones and triggered e.g. by periodical jobs scanning data range wise.
     * <p>
     * See CASSANDRA-11427.
     * <p>
     * Migrated from Python dtest read_repair_test.py:TestReadRepair.test_gcable_tombstone_resurrection_on_range_slice_query()
     */
    @Test
    public void testGCableTombstoneResurrectionOnRangeSliceQuery() throws Throwable
    {
        try (Cluster cluster = init(Cluster.create(2)))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, PRIMARY KEY(k, c)) " +
                                              "WITH gc_grace_seconds=0 AND compaction = " +
                                              "{'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}"));

            ICoordinator coordinator = cluster.coordinator(1);

            // insert some data
            coordinator.execute(withKeyspace("INSERT INTO %s.t(k, c) VALUES (0, 0)"), ALL);
            coordinator.execute(withKeyspace("INSERT INTO %s.t(k, c) VALUES (1, 1)"), ALL);

            // create partition tombstones in all nodes for both existent and not existent partitions
            coordinator.execute(withKeyspace("DELETE FROM %s.t WHERE k=0"), ALL); // exists
            coordinator.execute(withKeyspace("DELETE FROM %s.t WHERE k=2"), ALL); // doesn't exist

            // create row tombstones in all nodes for both existent and not existent rows
            coordinator.execute(withKeyspace("DELETE FROM %s.t WHERE k=1 AND c=1"), ALL); // exists
            coordinator.execute(withKeyspace("DELETE FROM %s.t WHERE k=3 AND c=1"), ALL); // doesn't exist

            // flush single sstable with tombstones
            cluster.get(1).flush(KEYSPACE);
            cluster.get(2).flush(KEYSPACE);

            // purge tombstones from node2 with compaction (gc_grace_seconds=0)
            cluster.get(2).forceCompact(KEYSPACE, "t");

            // run an unrestricted range query verifying that it doesn't trigger read repair
            coordinator.execute(withKeyspace("SELECT * FROM %s.t"), ALL);
            long requests = ReadRepairTester.readRepairRequestsCount(cluster.get(1), "t");
            assertEquals("No read repair requests were expected, found " + requests, 0, requests);
        }
    }

    @Test
    public void partitionDeletionRTTimestampTieTest() throws Throwable
    {
        try (Cluster cluster = init(builder()
                                    .withNodes(3)
                                    .withInstanceInitializer(RRHelper::install)
                                    .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE distributed_test_keyspace.tbl0 (pk bigint,ck bigint,value bigint, PRIMARY KEY (pk, ck)) WITH  CLUSTERING ORDER BY (ck ASC) AND read_repair='blocking';"));
            long pk = 0L;
            cluster.coordinator(1).execute("INSERT INTO distributed_test_keyspace.tbl0 (pk, ck, value) VALUES (?,?,?) USING TIMESTAMP 1", ConsistencyLevel.ALL, pk, 1L, 1L);
            cluster.coordinator(1).execute("DELETE FROM distributed_test_keyspace.tbl0 USING TIMESTAMP 2 WHERE pk=? AND ck>?;", ConsistencyLevel.ALL, pk, 2L);
            cluster.get(3).executeInternal("DELETE FROM distributed_test_keyspace.tbl0 USING TIMESTAMP 2 WHERE pk=?;", pk);
            assertRows(cluster.coordinator(1).execute("SELECT * FROM distributed_test_keyspace.tbl0 WHERE pk=? AND ck>=? AND ck<?;",
                                                      ConsistencyLevel.ALL, pk, 1L, 3L));
        }
    }

    @Test
    public void testUnrepairedTombstoneOnRowCacheHit() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.set("row_cache_size", "1MiB")).start()))
        {
            for (String table : new String[]{ "t", "t2" })
                cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int, c int, v text, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 0 " +
                                                  "AND caching = {'keys': 'ALL', 'rows_per_partition': 'ALL'} " +
                                                  "AND compaction = {'class': 'SizeTieredCompactionStrategy', 'only_purge_repaired_tombstones': true}"));
            for (int i = 1; i <= 2; i++)
                cluster.get(i).runOnInstance(() -> open(KEYSPACE).getColumnFamilyStore("t2").disableAutoCompaction());
            // t: a row deleted on node 1 only; t2: a row deleted on both nodes
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (1, 1, 'live') USING TIMESTAMP 1"), ALL);
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t USING TIMESTAMP 2 WHERE k = 1 AND c = 1"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t2 (k, c, v) VALUES (1, 1, 'live') USING TIMESTAMP 1"), ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t2 (k, c, v) VALUES (1, 2, 'live') USING TIMESTAMP 1"), ALL);
            cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t2 USING TIMESTAMP 2 WHERE k = 1 AND c = 1"), ALL);
            cluster.get(1).flush(KEYSPACE);
            cluster.get(2).flush(KEYSPACE);
            Thread.sleep(2000);

            // node 1 caches the partition, and the unrepaired row deletion shadows the row of node 2
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT * FROM %s.t WHERE k = 1")));
            long hits = rowCacheHits(cluster.get(1), "t");
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t WHERE k = 1"), ALL));
            Assert.assertTrue(rowCacheHits(cluster.get(1), "t") > hits);
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT * FROM %s.t WHERE k = 1")));

            // node 1 caches the partition while its row deletion is unrepaired, then both replicas repair the deletion
            // and compaction purges it
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT k, c FROM %s.t2 WHERE k = 1")), row(1, 2));
            for (int i = 1; i <= 2; i++)
                markRepairedAndCompact(cluster.get(i), "t2");
            long blockingReadRepairs = blockingReadRepairs(cluster.get(1));
            hits = rowCacheHits(cluster.get(1), "t2");
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, c FROM %s.t2 WHERE k = 1"), ALL), row(1, 2));
            Assert.assertTrue(rowCacheHits(cluster.get(1), "t2") > hits);
            // node 1 answers from its cached partition as the replica without the deletion does
            Assert.assertEquals(blockingReadRepairs, blockingReadRepairs(cluster.get(1)));
        }
    }

    private static void markRepairedAndCompact(IInvokableInstance instance, String table)
    {
        instance.runOnInstance(() -> {
            ColumnFamilyStore cfs = open(KEYSPACE).getColumnFamilyStore(table);
            for (SSTableReader sstable : cfs.getLiveSSTables())
            {
                if (sstable.isRepaired())
                    continue;
                try
                {
                    sstable.descriptor.getMetadataSerializer().mutateRepairMetadata(sstable.descriptor, currentTimeMillis(), null, false);
                    sstable.reloadSSTableMetadata();
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
                cfs.getTracker().notifySSTableRepairedStatusChanged(Collections.singleton(sstable));
            }
            cfs.forceMajorCompaction();
        });
    }

    private static long blockingReadRepairs(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> ReadRepairMetrics.repairedBlocking.getCount());
    }

    private static long rowCacheHits(IInvokableInstance instance, String table)
    {
        return instance.callOnInstance(() -> open(KEYSPACE).getColumnFamilyStore(table).metric.rowCacheHit.getCount());
    }

    @Test
    public void testReadRepairDoesNotWriteLiveComplexDeletion() throws Throwable
    {
        try (Cluster cluster = init(Cluster.create(3)))
        {
            String table = KEYSPACE + ".live_complex_del";
            cluster.schemaChange("CREATE TABLE " + table + " (pk int PRIMARY KEY, a int, s set<int>, t set<int>) WITH read_repair = 'BLOCKING'");

            cluster.coordinator(1).execute("UPDATE " + table + " USING TIMESTAMP 40 SET s = {1} WHERE pk = 0", ALL);
            cluster.coordinator(1).execute("UPDATE " + table + " USING TIMESTAMP 60 SET s = s + {2} WHERE pk = 0", ALL);
            cluster.forEach(i -> i.flush(KEYSPACE));

            // Partition deletion at 50 on node 1 supersedes the complex deletion at 39 while element 2 at 60 remains live;
            // t = {5} at 60 adds a non-live complex deletion on the same row.
            cluster.get(1).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 50 WHERE pk = 0");
            cluster.get(1).executeInternal("UPDATE " + table + " USING TIMESTAMP 60 SET a = 1, t = {5} WHERE pk = 0");

            String select = "SELECT * FROM " + table + " WHERE pk = 0";
            Object[] repaired = row(0, 1, Collections.singleton(2), Collections.singleton(5));
            assertRows(cluster.coordinator(2).execute(select, ALL), repaired);
            for (int n = 1; n <= 3; n++)
                assertRows(cluster.get(n).executeInternal(select), repaired);

            cluster.coordinator(1).execute("DELETE FROM " + table + " USING TIMESTAMP 70 WHERE pk = 0", ALL);
            cluster.coordinator(1).execute("INSERT INTO " + table + " (pk, a) VALUES (0, 2) USING TIMESTAMP 80", ALL);

            for (int n = 1; n <= 3; n++)
                assertRows(cluster.get(n).executeInternal(select), row(0, 2, null, null));
        }
    }

    /**
     * Short read protection asks the replicas for more rows of a partition that ends with a range tombstone on node 3
     * and with a part of that range tombstone, with the same deletion time, on nodes 1 and 2.
     */
    @Test
    public void testShortReadProtectionAfterRangeTombstoneEndingPartition() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(3).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int, ck int, v int, PRIMARY KEY (pk, ck)) " +
                                              "WITH read_repair = 'BLOCKING' AND speculative_retry = 'NONE'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (pk, ck, v) VALUES (1, 0, 0) USING TIMESTAMP 1"), ALL);
            cluster.get(3).executeInternal(withKeyspace("DELETE FROM %s.t USING TIMESTAMP 9 WHERE pk = 1 AND ck >= 5"));

            // read repair sends nodes 1 and 2 the range tombstone of node 3 clipped to [7, 7]
            assertRows(cluster.coordinator(3).execute(withKeyspace("SELECT * FROM %s.t WHERE pk = 1 AND ck IN (7)"), ALL));

            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t WHERE pk = 1 PER PARTITION LIMIT 10 LIMIT 10"), ALL),
                       row(1, 0, 0));
        }
    }

    public static class RRHelper
    {
        static void install(ClassLoader cl, int nodeNumber)
        {
            // Only on coordinating node
            if (nodeNumber == 1)
            {
                new ByteBuddy().rebase(BlockingReadRepair.class)
                               .method(named("repairPartition"))
                               .intercept(MethodDelegation.to(RRHelper.class))
                               .make()
                               .load(cl, ClassLoadingStrategy.Default.INJECTION);
            }
        }

        // This verifies new behaviour in 4.0 that was introduced in CASSANDRA-15369, but did not work
        // on timestamp tie of RT and partition deletion: we should not generate RT bounds in such case,
        // since monotonicity is already ensured by the partition deletion, and RT is unnecessary there.
        // For details, see CASSANDRA-16453.
        public static Object repairPartition(DecoratedKey partitionKey, Map<Replica, Mutation> mutations, ReplicaPlan.ForWrite writePlan, @SuperCall Callable<Void> r) throws Exception
        {
            Assert.assertEquals(2, mutations.size());
            for (Mutation value : mutations.values())
            {
                for (PartitionUpdate update : value.getPartitionUpdates())
                {
                    Assert.assertFalse(update.hasRows());
                    Assert.assertFalse(update.partitionLevelDeletion().isLive());
                }
            }
            return r.call();
        }
    }
}
