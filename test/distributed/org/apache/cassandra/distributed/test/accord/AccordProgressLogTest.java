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

package org.apache.cassandra.distributed.test.accord;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.awaitility.Awaitility;
import org.junit.Assert;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.utils.Clock;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

@RequiresClusterMetadataService
public class AccordProgressLogTest extends TestBaseImpl
{
    private static final Logger logger = LoggerFactory.getLogger(AccordProgressLogTest.class);

    @Test
    public void testRecoveryTimeWindow() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withoutVNodes()
                                           .withConfig(c -> c.with(Feature.NETWORK)
                                                             .set("accord.enabled", "true")
                                                             .set("accord.recover_txn", "100ms"))
                                           .start()))
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication={'class':'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE ks.tbl (k int, c int, v int, primary key (k, c)) WITH " + TransactionalMode.full.asCqlParam());
            String query = "BEGIN TRANSACTION\n" +
                           "  INSERT INTO ks.tbl (k, c) VALUES (0, 0);\n" +
                           "COMMIT TRANSACTION";

            IMessageFilters.Filter dropPreAccept = cluster.filters().outbound().from(1).to(2).verbs(Verb.ACCORD_PRE_ACCEPT_REQ.id).drop();
            AtomicLong recoveryStartedAt = new AtomicLong();
            Semaphore waitForRecovery = new Semaphore(0);
            IMessageFilters.Filter recovery = cluster.filters().outbound().messagesMatching((from, to, message) -> {
                if (message.verb() == Verb.ACCORD_BEGIN_RECOVER_REQ.id)
                {
                    recoveryStartedAt.compareAndSet(0, System.nanoTime());
                    waitForRecovery.release();
                }
                return false;
            }).drop();

            long coordinationStartedAt = System.nanoTime();
            boolean failed = false;
            try { cluster.coordinator(1).executeWithResult(query, ConsistencyLevel.ANY); }
            catch (Throwable e) { failed = true; }
            Assert.assertTrue(failed);

            waitForRecovery.acquire();
            long timeDeltaMillis = TimeUnit.NANOSECONDS.toMillis(recoveryStartedAt.get() - coordinationStartedAt);
            Assert.assertTrue("Recovery started in " + timeDeltaMillis + "ms", timeDeltaMillis >= 100);
            Assert.assertTrue("Recovery started in " + timeDeltaMillis + "ms", timeDeltaMillis <= 5000);
        }
    }

    @Test
    public void testFetchTimeWindow() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withoutVNodes()
                                           .withConfig(c -> c.with(Feature.NETWORK)
                                                             .set("accord.enabled", "true"))
                                           .start()))
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication={'class':'SimpleStrategy', 'replication_factor': 3}");
            cluster.schemaChange("CREATE TABLE ks.tbl (k int, c int, v int, primary key (k, c)) WITH " + TransactionalMode.full.asCqlParam());
            String query = "BEGIN TRANSACTION\n" +
                           "  INSERT INTO ks.tbl (k, c) VALUES (0, 0);\n" +
                           "  INSERT INTO ks.tbl (k, c) VALUES (1, 1);\n" +
                           "  INSERT INTO ks.tbl (k, c) VALUES (2, 2);\n" +
                           "COMMIT TRANSACTION";

            IMessageFilters.Filter dropApply = cluster.filters().outbound().from(1).verbs(Verb.ACCORD_APPLY_REQ.id).drop();
            AtomicLong fetchStartedAt = new AtomicLong();
            Semaphore waitForFetch = new Semaphore(0);
            IMessageFilters.Filter fetch = cluster.filters().outbound().messagesMatching((from, to, message) -> {
                if (message.verb() == Verb.ACCORD_AWAIT_REQ.id)
                {
                    fetchStartedAt.compareAndSet(0, System.nanoTime());
                    waitForFetch.release();
                }
                return false;
            }).drop();

            long coordinationStartedAt = System.nanoTime();
            try
            {
                cluster.coordinator(1).executeWithResult(query, ConsistencyLevel.ANY);
            }
            catch (Throwable e)
            {
            }

            waitForFetch.acquire();
            logger.info("Coordinated at {}", coordinationStartedAt);
            logger.info("Awaited at {}", fetchStartedAt.get());
            long timeDeltaMillis = TimeUnit.NANOSECONDS.toMillis(fetchStartedAt.get() - coordinationStartedAt);
            Assert.assertTrue("Fetch started in " + timeDeltaMillis + "ms", timeDeltaMillis >= 100);
            Assert.assertTrue("Fetch started in " + timeDeltaMillis + "ms", timeDeltaMillis <= 4000);
        }
    }

    @Test
    public void testFetchFromLastReplica() throws Throwable
    {
        testFetchFromLastReplica(false, true);
    }

    @Test
    public void testFetchFromLastReplicaWithClockAhead() throws Throwable
    {
        testFetchFromLastReplica(true, true);
    }

    @Test
    public void testFetchWhileLastReplicaDoesNotAnswer() throws Throwable
    {
        testFetchFromLastReplica(true, false);
    }

    // only the replica that the others ask last has the write
    private void testFetchFromLastReplica(boolean clockAhead, boolean answers) throws Throwable
    {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (Cluster cluster = init(Cluster.build(3)
                                           .withoutVNodes()
                                           // without the dynamic snitch node 1 is always asked last
                                           .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                             .set("dynamic_snitch", false)
                                                             .set("native_transport_timeout", "60s")
                                                             .set("read_request_timeout", "30s")
                                                             .set("accord.expire_txn", "20s"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH " + TransactionalMode.full.asCqlParam()));
            String insert = withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (0, ?)");
            cluster.coordinator(1).execute(insert, ConsistencyLevel.QUORUM, 0);
            if (clockAhead)
                cluster.get(1).runOnInstance(() -> AccordService.instance().node().uniqueNow(TimeUnit.MILLISECONDS.toMicros(Clock.Global.currentTimeMillis()) + TimeUnit.MINUTES.toMicros(10)));

            AtomicInteger requests = new AtomicInteger();
            cluster.filters().outbound().verbs(Verb.ACCORD_CHECK_STATUS_REQ.id).messagesMatching((from, to, message) -> {
                requests.incrementAndGet();
                return false;
            }).drop();
            cluster.filters().outbound().verbs(Verb.ACCORD_APPLY_REQ.id, Verb.ACCORD_APPLY_AND_WAIT_REQ.id).to(2, 3).drop();
            IMessageFilters.Filter dropFetch = cluster.filters().outbound().verbs(Verb.ACCORD_CHECK_STATUS_REQ.id).to(1).drop();
            if (answers)
                dropFetch.off();
            cluster.coordinator(1).execute(insert, ConsistencyLevel.QUORUM, 1);

            // the read must not bring the write to the replica that coordinates it
            cluster.filters().outbound().verbs(Verb.ACCORD_READ_REQ.id, Verb.ACCORD_STABLE_THEN_READ_REQ.id).from(2).to(1).drop();
            Future<Object[][]> result = executor.submit(() -> cluster.coordinator(2).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = 0"), ConsistencyLevel.QUORUM));
            if (!answers)
            {
                Thread.sleep(5000);
                Assert.assertFalse(result.isDone());
                Assert.assertTrue(requests.get() + " requests for the status", requests.get() <= 50);
                dropFetch.off();
            }

            assertRows(result.get(30, TimeUnit.SECONDS), row(0, 1));
            Assert.assertTrue(requests.get() + " requests for the status", requests.get() <= 50);
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    @Test
    public void testCatchUpWithRangeReadThatExcludesItsEnd() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withoutVNodes()
                                           .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                             .set("accord.ephemeral_reads", "false")
                                                             .set("accord.repair_timeout", "40s"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k blob PRIMARY KEY, v int) WITH " + TransactionalMode.full.asCqlParam()));
            for (int token = 998; token <= 1000; token++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, Murmur3Partitioner.LongToken.keyForToken(token), token);

            // node 3 learns of the read, but not how it ends
            IMessageFilters.Filter filter = cluster.filters().outbound().from(1, 2).to(3).messagesMatching((from, to, message) -> {
                String verb = Verb.fromId(message.verb()).name();
                return verb.startsWith("ACCORD_") && verb.endsWith("_REQ") && !verb.contains("PRE_ACCEPT");
            }).drop();
            // some messages of a read are sent after it returns, so those of the last one may arrive
            for (int i = 0; i < 5; i++)
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT v FROM %s.tbl WHERE token(k) < 1000"), ConsistencyLevel.QUORUM), row(998), row(999));
            filter.off();

            cluster.get(1).nodetoolResult("repair", "--accord-only", KEYSPACE, "tbl").asserts().success();
        }
    }

    // node 3 misses a transaction, and only gets it when a later one depends on it
    @Test
    public void testFetchMissedTransactionWithoutRetry() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withoutVNodes()
                                           .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                             // the first retry comes after 5 minutes
                                                             .set("accord.fetch_txn", "1s*300^attempts"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int, c int, PRIMARY KEY (k, c)) WITH " + TransactionalMode.full.asCqlParam()));
            StringBuilder inserts = new StringBuilder("BEGIN TRANSACTION\n");
            for (int k = 0; k < 10; k++)
                inserts.append(withKeyspace("  INSERT INTO %s.tbl (k, c) VALUES (" + k + ", ?);\n"));
            String txn = inserts.append("COMMIT TRANSACTION").toString();

            CountDownLatch applyDropped = new CountDownLatch(1);
            IMessageFilters.Filter drop = cluster.filters().outbound().from(1).to(3).messagesMatching((from, to, message) -> {
                if (message.verb() == Verb.ACCORD_APPLY_REQ.id)
                    applyDropped.countDown();
                return true;
            }).drop();
            cluster.coordinator(1).execute(txn, ConsistencyLevel.QUORUM, Collections.nCopies(10, 1).toArray());
            Assert.assertTrue(applyDropped.await(1, TimeUnit.MINUTES));
            String select = withKeyspace("SELECT * FROM %s.tbl");
            Assert.assertEquals(0, cluster.get(3).executeInternal(select).length);
            drop.off();
            cluster.coordinator(1).execute(txn, ConsistencyLevel.QUORUM, Collections.nCopies(10, 2).toArray());

            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> Assert.assertEquals(20, cluster.get(3).executeInternal(select).length));
        }
    }
}
