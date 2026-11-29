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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.awaitility.Awaitility;
import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.Epoch;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.api.TokenSupplier.evenlyDistributedTokens;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * FrozenUDTTest#testDivergentSchemas with every memtable, UDT values as clusterings, set elements and map keys, and
 * several writes to one partition: a replica that doesn't have an ALTER TYPE refuses the writes from the later version
 * of the type, and the hints of the writes too while it is behind; once it has caught up, the hints give it every row,
 * which a flush and a scrub keep.
 */
@RequiresClusterMetadataService
public class FrozenUDTDivergentSchemasTest extends TestBaseImpl
{
    private static final String[] MEMTABLES = { "SkipListMemtable", "ShardedSkipListMemtable", "TrieMemtable", "TrieMemtableStage1", "TrieMemtableStage2", "TrieMemtableStage3" };
    private static final int ROWS = 3;

    @Test
    public void testDivergentSchemasWithEveryMemtable() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("hinted_handoff_enabled", true)
                                                                       .set("hints_flush_period", "1s")
                                                                       .set("memtable", Map.of("configurations", configurations())))
                                           .start()))
        {
            // node 2 can't catch up while it is held behind, and says so
            cluster.setUncaughtExceptionsFilter((node, t) -> node == 2 && t.getMessage() != null &&
                                                             t.getMessage().toLowerCase().contains("could not catch up"));
            for (String memtable : MEMTABLES)
            {
                cluster.schemaChange("create type " + KEYSPACE + ".a_" + memtable + " (foo text)");
                cluster.schemaChange("create table " + KEYSPACE + '.' + memtable + " (id int, ck frozen<a_" + memtable + ">, s set<frozen<a_" + memtable + ">>, " +
                                     "m map<frozen<a_" + memtable + ">, int>, i int, primary key (id, ck)) with memtable = '" + memtable + '\'');
            }

            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            ClusterUtils.dropAllEntriesBeginningAt(cluster.get(2), ClusterUtils.getCurrentEpoch(cluster.get(1)).nextEpoch());
            for (String memtable : MEMTABLES)
            {
                cluster.get(1).schemaChangeInternal("alter type " + KEYSPACE + ".a_" + memtable + " add bar text");
                ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 2);
                for (int i = ROWS; i >= 1; i--)
                    cluster.coordinator(1).execute("insert into " + KEYSPACE + '.' + memtable + " (id, ck, s, m, i) VALUES (1, " + json(i) + ", {" + json(i) + "}, {" + json(i) + ": " + i + "}, " + i + ')',
                                                   ConsistencyLevel.QUORUM);
            }

            // node 1 dispatches its hints to node 2 again, as node 2 refused them
            long mark = cluster.get(1).logs().mark();
            cluster.get(1).runOnInstance(() -> HintsService.instance.flushAndFsyncBlockingly());
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .until(() -> cluster.get(1).logs().grep(mark, "Dispatching hints file").getResult().size() >= 2);
            for (String memtable : MEMTABLES)
                assertRows(cluster.get(2).executeInternal("select i from " + KEYSPACE + '.' + memtable + " where id = 1"));
            assertTrue(cluster.get(2).logs().grep("Failed to validate a hint|unexpected exception caught while deserializing").getResult().isEmpty());

            ClusterUtils.clearEntryFilters(cluster.get(2));
            ClusterUtils.waitForCMSToQuiesce(cluster, ClusterUtils.getCurrentEpoch(cluster.get(1)), true);
            for (String memtable : MEMTABLES)
            {
                String table = KEYSPACE + '.' + memtable;
                Awaitility.await()
                          .atMost(1, TimeUnit.MINUTES)
                          .untilAsserted(() -> assertRows(cluster.get(2).executeInternal("select i from " + table + " where id = 1"), row(1), row(2), row(3)));
                cluster.get(2).nodetoolResult("flush", KEYSPACE, memtable.toLowerCase()).asserts().success();
                cluster.get(2).nodetoolResult("scrub", KEYSPACE, memtable.toLowerCase()).asserts().success();
                for (int i = 1; i <= ROWS; i++)
                {
                    Object[][] rows = cluster.get(2).executeInternal("select i, s, m from " + table + " where id = 1 and ck = " + json(i));
                    assertRows(cluster.get(2).executeInternal("select i from " + table + " where id = 1 and ck = " + json(i)), row(i));
                    assertEquals(memtable + " row " + i, 1, ((Set<?>) rows[0][1]).size());
                    assertEquals(memtable + " row " + i, 1, ((Map<?, ?>) rows[0][2]).size());
                }
            }
        }
    }

    /**
     * A replica that decodes a hint from the later version of the type while it is behind, and catches up before it
     * handles it, refuses it, and gets the row when the hint is sent again.
     */
    @Test
    public void testHintDecodedBeforeCatchUp() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("hinted_handoff_enabled", true)
                                                                       .set("hints_flush_period", "1s"))
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter((node, t) -> node == 2 && t.getMessage() != null &&
                                                             t.getMessage().toLowerCase().contains("could not catch up"));
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck))");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            ClusterUtils.dropAllEntriesBeginningAt(cluster.get(2), ClusterUtils.getCurrentEpoch(cluster.get(1)).nextEpoch());
            cluster.get(1).schemaChangeInternal("alter type " + KEYSPACE + ".a add bar text");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 2);
            Epoch epoch = ClusterUtils.getCurrentEpoch(cluster.get(1));

            // node 2 catches up after it has decoded the first hint, before the hint is handled
            AtomicBoolean caughtUp = new AtomicBoolean();
            cluster.filters().inbound().verbs(Verb.HINT_REQ.id).to(2).messagesMatching((from, to, message) -> {
                if (caughtUp.compareAndSet(false, true))
                {
                    ClusterUtils.clearEntryFilters(cluster.get(2));
                    ClusterUtils.waitForCMSToQuiesce(cluster, epoch, true);
                }
                return false;
            }).drop();
            long mark = cluster.get(2).logs().mark();
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (1, " + json(1) + ", 1)", ConsistencyLevel.QUORUM);
            cluster.get(1).runOnInstance(() -> HintsService.instance.flushAndFsyncBlockingly());

            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> assertRows(cluster.get(2).executeInternal("select i from " + KEYSPACE + ".x where id = 1"), row(1)));
            assertTrue(caughtUp.get());
            assertTrue(cluster.get(2).logs().grep(mark, "Failed to validate a hint|unexpected exception caught while deserializing").getResult().isEmpty());
        }
    }

    /**
     * A batchlog replica that is behind keeps the batches from the later version of the type, which it can't decode,
     * validate (in clusterings, static columns and range tombstone bounds) or apply its own copy of, and replays the
     * other batches; once it has caught up, the batches give it the rows.
     */
    @Test
    public void testBatchFromLaterSchema() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("hinted_handoff_enabled", false)
                                                                       .set("write_request_timeout", "1s")
                                                                       .set("memtable", Map.of("configurations", configurations())))
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter((node, t) -> node == 2 && t.getMessage() != null &&
                                                             t.getMessage().toLowerCase().contains("could not catch up"));
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck)) with memtable = 'TrieMemtable'");
            cluster.schemaChange("create table " + KEYSPACE + ".y (id int primary key, i int)");
            cluster.schemaChange("create table " + KEYSPACE + ".z (id int, ck frozen<a>, i int, primary key (id, ck)) with memtable = 'SkipListMemtable'");
            cluster.schemaChange("create table " + KEYSPACE + ".s (id int, ck int, s frozen<a> static, i int, primary key (id, ck)) with memtable = 'SkipListMemtable'");
            cluster.schemaChange("create table " + KEYSPACE + ".r (id int, ck frozen<a>, i int, primary key (id, ck)) with memtable = 'SkipListMemtable'");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            ClusterUtils.dropAllEntriesBeginningAt(cluster.get(2), ClusterUtils.getCurrentEpoch(cluster.get(1)).nextEpoch());
            cluster.get(1).schemaChangeInternal("alter type " + KEYSPACE + ".a add bar text");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 2);

            // node 2 stores the batches, gets none of their writes, and replays them
            cluster.filters().verbs(Verb.MUTATION_REQ.id, Verb.BATCH_REMOVE_REQ.id).from(1).to(2).drop();
            cluster.coordinator(1).execute("begin batch insert into " + KEYSPACE + ".x (id, ck, i) VALUES (1, " + json(1) + ", 1); " +
                                           "insert into " + KEYSPACE + ".x (id, ck, i) VALUES (2, " + json(2) + ", 2); apply batch", ConsistencyLevel.ONE);
            cluster.coordinator(1).execute("begin batch insert into " + KEYSPACE + ".z (id, ck, i) VALUES (1, " + json(1) + ", 1); " +
                                           "insert into " + KEYSPACE + ".z (id, ck, i) VALUES (2, " + json(2) + ", 2); apply batch", ConsistencyLevel.ONE);
            cluster.coordinator(1).execute("begin batch insert into " + KEYSPACE + ".s (id, s) VALUES (1, " + json(1) + "); " +
                                           "insert into " + KEYSPACE + ".s (id, s) VALUES (2, " + json(2) + "); apply batch", ConsistencyLevel.ONE);
            cluster.coordinator(1).execute("begin batch delete from " + KEYSPACE + ".r where id = 1 and ck >= " + json(1) + "; " +
                                           "delete from " + KEYSPACE + ".r where id = 2 and ck >= " + json(2) + "; apply batch", ConsistencyLevel.ONE);
            // the last batch to become eligible for replay, so that it replays only once the others have been scanned
            cluster.coordinator(1).execute("begin batch insert into " + KEYSPACE + ".y (id, i) VALUES (1, 1); insert into " + KEYSPACE + ".y (id, i) VALUES (2, 2); apply batch",
                                           ConsistencyLevel.ONE);
            assertEquals(5, cluster.get(2).executeInternal("select id from system.batches").length);
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> {
                          replayBatchlog(cluster.get(2));
                          assertRows(cluster.get(2).executeInternal("select id, i from " + KEYSPACE + ".y"), row(1, 1), row(2, 2));
                          assertEquals(4, cluster.get(2).executeInternal("select id from system.batches").length);
                      });
            assertRows(cluster.get(2).executeInternal("select id, i from " + KEYSPACE + ".x"));
            assertRows(cluster.get(2).executeInternal("select id, i from " + KEYSPACE + ".z"));
            assertRows(cluster.get(2).executeInternal("select id from " + KEYSPACE + ".s"));

            ClusterUtils.clearEntryFilters(cluster.get(2));
            ClusterUtils.waitForCMSToQuiesce(cluster, ClusterUtils.getCurrentEpoch(cluster.get(1)), true);
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> {
                          replayBatchlog(cluster.get(2));
                          assertRows(cluster.get(2).executeInternal("select id, i from " + KEYSPACE + ".x"), row(1, 1), row(2, 2));
                          assertRows(cluster.get(2).executeInternal("select id, i from " + KEYSPACE + ".z"), row(1, 1), row(2, 2));
                          assertEquals(2, cluster.get(2).executeInternal("select id from " + KEYSPACE + ".s").length);
                          assertEquals(0, cluster.get(2).executeInternal("select id from system.batches").length);
                      });
        }
    }

    /**
     * A batchlog node that is behind and isn't a replica keeps a batch from the later version of the type, rather than
     * replaying it and hinting the replica, which is behind too; once both have caught up, the batch gives the replica
     * the row.
     */
    @Test
    public void testBatchReplayedByNodeThatIsNotAReplica() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("hinted_handoff_enabled", config.num() == 2)
                                                                  .set("hints_flush_period", "1s")
                                                                  .set("write_request_timeout", "1s")
                                                                  .set("memtable", Map.of("configurations", configurations())))
                                      .withNodeIdTopology(Map.of(1, NetworkTopology.dcAndRack("dc1", "rack1"),
                                                                 2, NetworkTopology.dcAndRack("dc1", "rack2"),
                                                                 3, NetworkTopology.dcAndRack("dc1", "rack1")))
                                      .start())
        {
            cluster.setUncaughtExceptionsFilter((node, t) -> node > 1 && t.getMessage() != null &&
                                                             t.getMessage().toLowerCase().contains("could not catch up"));
            cluster.schemaChange("create keyspace " + KEYSPACE + " with replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck)) with memtable = 'SkipListMemtable'");
            int[] keys = keysOwnedBy(cluster, "x", cluster.get(3).broadcastAddress().getAddress().getHostAddress());
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            Epoch next = ClusterUtils.getCurrentEpoch(cluster.get(1)).nextEpoch();
            ClusterUtils.dropAllEntriesBeginningAt(cluster.get(2), next);
            ClusterUtils.dropAllEntriesBeginningAt(cluster.get(3), next);
            cluster.get(1).schemaChangeInternal("alter type " + KEYSPACE + ".a add bar text");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 2, 3);

            // node 2, in its own rack, is the only batchlog node; neither it nor node 1 gets the write to node 3
            cluster.filters().verbs(Verb.BATCH_STORE_REQ.id, Verb.MUTATION_REQ.id).from(1).to(3).drop();
            cluster.filters().verbs(Verb.BATCH_REMOVE_REQ.id).from(1).to(2).drop();
            cluster.filters().verbs(Verb.MUTATION_REQ.id).from(2).to(3).drop();
            try
            {
                cluster.coordinator(1).execute("begin batch insert into " + KEYSPACE + ".x (id, ck, i) VALUES (" + keys[0] + ", " + json(1) + ", 1); " +
                                               "insert into " + KEYSPACE + ".x (id, ck, i) VALUES (" + keys[1] + ", " + json(1) + ", 1); apply batch",
                                               ConsistencyLevel.ONE);
                Assert.fail("Expected the write to node 3 to time out");
            }
            catch (Exception e)
            {
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("timed out"));
            }
            assertEquals(1, cluster.get(2).executeInternal("select id from system.batches").length);
            long mark = cluster.get(2).logs().mark();
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .until(() -> {
                          replayBatchlog(cluster.get(2));
                          return !cluster.get(2).logs().grep(mark, "Kept batch").getResult().isEmpty();
                      });
            assertEquals(1, cluster.get(2).executeInternal("select id from system.batches").length);

            cluster.filters().reset();
            ClusterUtils.clearEntryFilters(cluster.get(2));
            ClusterUtils.clearEntryFilters(cluster.get(3));
            ClusterUtils.waitForCMSToQuiesce(cluster, ClusterUtils.getCurrentEpoch(cluster.get(1)), true);
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> {
                          replayBatchlog(cluster.get(2));
                          assertEquals(2, cluster.get(3).executeInternal("select id from " + KEYSPACE + ".x").length);
                      });
        }
    }

    /**
     * An Accord replica that is behind decodes the transactions from the later version of the type before it catches up
     * to their epoch, and applies them with the table as it is once it has.
     */
    @Test
    public void testAccordTransactionFromLaterSchema() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(config -> config.with(NETWORK, GOSSIP)).start()))
        {
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, s set<frozen<a>>, i int, primary key (id, ck)) with transactional_mode = 'full'");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            Callable<Void> paused = ClusterUtils.pauseBeforeEnacting(cluster.get(2), ClusterUtils.getCurrentEpoch(cluster.get(1)).nextEpoch());
            cluster.get(1).schemaChangeInternal("alter type " + KEYSPACE + ".a add bar text");
            paused.call();

            AtomicInteger applies = new AtomicInteger();
            cluster.filters().verbs(Verb.ACCORD_APPLY_REQ.id).to(2).messagesMatching((from, to, message) -> applies.incrementAndGet() < 0).drop();
            for (int i = ROWS; i >= 1; i--)
                cluster.coordinator(1).execute("begin transaction insert into " + KEYSPACE + ".x (id, ck, s, i) VALUES (1, " + json(i) + ", {" + json(i) + "}, " + i + "); commit transaction",
                                               ConsistencyLevel.ANY);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> applies.get() >= ROWS);
            ClusterUtils.unpauseEnactment(cluster.get(2));
            ClusterUtils.waitForCMSToQuiesce(cluster, ClusterUtils.getCurrentEpoch(cluster.get(1)), true);

            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> assertRows(cluster.get(2).executeInternal("select i from " + KEYSPACE + ".x where id = 1"), row(1), row(2), row(3)));
            cluster.get(2).nodetoolResult("flush", KEYSPACE, "x").asserts().success();
            cluster.get(2).nodetoolResult("scrub", KEYSPACE, "x").asserts().success();
            for (int i = 1; i <= ROWS; i++)
                assertRows(cluster.get(2).executeInternal("select i from " + KEYSPACE + ".x where id = 1 and ck = " + json(i)), row(i));
        }
    }

    /**
     * A replica in another datacenter that is behind forwards the write to the other replicas of its datacenter before
     * it refuses its own copy, and a write too large for its serialized form to be kept is serialized again: the
     * forwarded copy is from the later version of the table too, and the other replica refuses it as well.
     */
    @Test
    public void testForwardedWriteFromLaterSchema() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("hinted_handoff_enabled", true)
                                                                  .set("hints_flush_period", "1s"))
                                      .withNodeIdTopology(Map.of(1, NetworkTopology.dcAndRack("dc1", "rack1"),
                                                                 2, NetworkTopology.dcAndRack("dc2", "rack1"),
                                                                 3, NetworkTopology.dcAndRack("dc2", "rack1")))
                                      .withTokenSupplier(evenlyDistributedTokens(3))
                                      .start())
        {
            cluster.schemaChange("create keyspace " + KEYSPACE + " with replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 2}");
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, payload text, primary key (id, ck))");
            // nodes 2 and 3 can't catch up while they are held behind, and say so
            cluster.setUncaughtExceptionsFilter((node, t) -> node > 1 && t.getMessage() != null &&
                                                             (t.getMessage().toLowerCase().contains("could not catch up") || t.getMessage().contains("Could not replay")));
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            Epoch next = ClusterUtils.getCurrentEpoch(cluster.get(1)).nextEpoch();
            ClusterUtils.dropAllEntriesBeginningAt(cluster.get(2), next);
            ClusterUtils.dropAllEntriesBeginningAt(cluster.get(3), next);
            cluster.get(1).schemaChangeInternal("alter type " + KEYSPACE + ".a add bar text");

            String payload = "x".repeat(2_200_000);
            long mark2 = cluster.get(2).logs().mark();
            long mark3 = cluster.get(3).logs().mark();
            try
            {
                cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, payload) VALUES (1, " + json(1) + ", ?)", ConsistencyLevel.ALL, payload);
                Assert.fail("Expected the replicas of dc2 to refuse the write");
            }
            catch (Exception e)
            {
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("REPLICA_BEHIND_SCHEMA"));
            }
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .until(() -> !cluster.get(2).logs().grep(mark2, "Refused a write from").getResult().isEmpty() &&
                                   !cluster.get(3).logs().grep(mark3, "Refused a write from").getResult().isEmpty());

            ClusterUtils.clearEntryFilters(cluster.get(2));
            ClusterUtils.clearEntryFilters(cluster.get(3));
            ClusterUtils.waitForCMSToQuiesce(cluster, ClusterUtils.getCurrentEpoch(cluster.get(1)), true);
            for (int node = 2; node <= 3; node++)
            {
                int n = node;
                Awaitility.await()
                          .atMost(1, TimeUnit.MINUTES)
                          .untilAsserted(() -> assertRows(cluster.get(n).executeInternal("select id from " + KEYSPACE + ".x"), row(1)));
            }
        }
    }

    private static void replayBatchlog(IInvokableInstance instance)
    {
        instance.runOnInstance(() -> {
            try
            {
                BatchlogManager.instance.forceBatchlogReplay();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        });
    }

    private static int[] keysOwnedBy(Cluster cluster, String table, String address)
    {
        int[] keys = new int[2];
        int found = 0;
        for (int i = 0; found < keys.length; i++)
        {
            String key = String.valueOf(i);
            List<String> replicas = cluster.get(1).callOnInstance(() -> StorageService.instance.getNaturalEndpointsWithPort(KEYSPACE, table, key));
            if (replicas.size() == 1 && replicas.get(0).contains(address))
                keys[found++] = i;
        }
        return keys;
    }

    private static Map<String, Object> configurations()
    {
        Map<String, Object> configurations = new HashMap<>();
        for (String memtable : MEMTABLES)
            configurations.put(memtable, Map.of("class_name", memtable));
        return configurations;
    }

    private static String json(int bar)
    {
        return String.format("system.from_json('{\"foo\":\"1\", \"bar\":\"%d\"}')", bar);
    }
}
