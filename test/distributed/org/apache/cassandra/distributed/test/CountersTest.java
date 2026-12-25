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
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableSet;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.AssertionUtils;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_FAIL_WRITES_KS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.COUNTER_MUTATION_RSP;
import static org.apache.cassandra.net.Verb.FAILURE_RSP;
import static org.apache.cassandra.net.Verb.MUTATION_REQ;
import static org.apache.cassandra.net.Verb.MUTATION_RSP;
import static org.apache.cassandra.net.Verb.TCM_FETCH_CMS_LOG_RSP;
import static org.apache.cassandra.net.Verb.TCM_FETCH_PEER_LOG_RSP;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class CountersTest extends TestBaseImpl
{
    @Test
    public void testUpdateCounter() throws Throwable
    {
        testUpdateCounter(false);
    }

    @Test
    public void testUpdateCounterWithDroppedCompactStorage() throws Throwable
    {
        testUpdateCounter(true);
    }

    private static void testUpdateCounter(boolean droppedCompactStorage) throws Throwable
    {
        try (Cluster cluster = Cluster.build(2).withConfig(c -> c.with(GOSSIP, NATIVE_PROTOCOL).set("drop_compact_storage_enabled", true)).start())
        {
            cluster.schemaChange("CREATE KEYSPACE k WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");

            String createTable = "CREATE TABLE k.t ( k int, c int, total counter, PRIMARY KEY (k, c))";
            if (droppedCompactStorage)
            {
                cluster.schemaChange(createTable + " WITH COMPACT STORAGE");
                cluster.schemaChange("ALTER TABLE k.t DROP COMPACT STORAGE");
            }
            else
            {
                cluster.schemaChange(createTable);
            }

            ConsistencyLevel cl = ConsistencyLevel.ONE;
            String select = "SELECT total FROM k.t WHERE k = 1 AND c = ?";

            for (int i = 1; i <= cluster.size(); i++)
            {
                ICoordinator coordinator = cluster.coordinator(i);

                coordinator.execute("UPDATE k.t SET total = total + 1 WHERE k = 1 AND c = ?", cl, i);
                assertRows(coordinator.execute(select, cl, i), row(1L));

                coordinator.execute("UPDATE k.t SET total = total - 4 WHERE k = 1 AND c = ?", cl, i);
                assertRows(coordinator.execute(select, cl, i), row(-3L));
            }
        }
    }

    /**
     * A coordinator that isn't a replica forwards a counter update to one of the replicas, which leads it. The update
     * fails when the leader fails to apply it.
     */
    @Test
    public void testUpdateCounterFailingOnLeader() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(TEST_FAIL_WRITES_KS, "k");
             Cluster cluster = Cluster.build(3).withConfig(c -> c.with(GOSSIP, NATIVE_PROTOCOL)).start())
        {
            cluster.setUncaughtExceptionsFilter(t -> "Testing write failures".equals(Throwables.getRootCause(t).getMessage()));
            cluster.schemaChange("CREATE KEYSPACE k WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE k.t (k int PRIMARY KEY, total counter)");

            int key = 0;
            while (endpoints(cluster.get(1), key).contains("127.0.0.1"))
                key++;

            int notReplicatedOnNode1 = key;
            assertThatThrownBy(() -> cluster.coordinator(1).execute("UPDATE k.t SET total = total + 1 WHERE k = ?", ConsistencyLevel.ONE, notReplicatedOnNode1))
                .matches(t -> t.getClass().getName().equals(WriteFailureException.class.getName()), "is a WriteFailureException");
        }
    }

    /**
     * The leader of a forwarded update has applied it, but the other replica doesn't get the result.
     */
    @Test
    public void testForwardedUpdateFailsIfResultIsNotReplicated() throws Throwable
    {
        testForwardedUpdateFailsIfResultIsNotReplicated(null);
    }

    /**
     * The update reaches the ideal consistency level, but not the requested one.
     */
    @Test
    public void testForwardedUpdateFailsIfOnlyIdealConsistencyLevelIsReached() throws Throwable
    {
        testForwardedUpdateFailsIfResultIsNotReplicated("ONE");
    }

    private static void testForwardedUpdateFailsIfResultIsNotReplicated(String idealConsistencyLevel) throws Throwable
    {
        try (Cluster cluster = Cluster.build(3).withConfig(c -> c.with(GOSSIP, NATIVE_PROTOCOL)
                                                                 .set("ideal_consistency_level", idealConsistencyLevel)
                                                                 .set("write_request_timeout", "1s")
                                                                 .set("counter_write_request_timeout", "10s")).start())
        {
            cluster.schemaChange("CREATE KEYSPACE k WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE k.t (k int PRIMARY KEY, total counter)");
            int key = keysWithoutReplicaOn(cluster, 1, 1).get(0);

            cluster.filters().verbs(MUTATION_REQ.id).from(2, 3).to(2, 3).drop();
            assertThatThrownBy(() -> cluster.coordinator(1).execute("UPDATE k.t SET total = total + 1 WHERE k = ?", ConsistencyLevel.QUORUM, key))
                .is(AssertionUtils.isInstanceof(WriteTimeoutException.class));
        }
    }

    /**
     * The other replica refuses the result of a leader that is behind on the cluster metadata, as the coordinator is.
     */
    @Test
    public void testForwardedUpdateIsReplicatedIfLeaderIsBehind() throws Throwable
    {
        Set<Integer> verbs = ImmutableSet.of(MUTATION_REQ.id, MUTATION_RSP.id, COUNTER_MUTATION_RSP.id, FAILURE_RSP.id,
                                             TCM_FETCH_PEER_LOG_RSP.id, TCM_FETCH_CMS_LOG_RSP.id);
        try (Cluster cluster = Cluster.build(3).withConfig(c -> c.with(GOSSIP, NATIVE_PROTOCOL).set("storage_compatibility_mode", "NONE")).start())
        {
            cluster.schemaChange("CREATE KEYSPACE k WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE k.t (k int PRIMARY KEY, total counter)");

            List<Integer> keys = keysWithoutReplicaOn(cluster, 3, 20);
            StringBuilder batch = new StringBuilder("BEGIN COUNTER BATCH ");
            for (int key : keys)
                batch.append("UPDATE k.t SET total = total + 1 WHERE k = ").append(key).append("; ");
            batch.append("APPLY BATCH");
            cluster.coordinator(3).execute(batch.toString(), ConsistencyLevel.ALL);

            // node2 and node3 learn nothing about the schema change, except from responses to their writes
            cluster.filters().inbound().from(1).to(2, 3).messagesMatching((from, to, message) -> !verbs.contains(message.verb())).drop();
            cluster.coordinator(1).execute("ALTER TABLE k.t WITH comment = 'test'", ConsistencyLevel.ONE);
            assertTrue(epoch(cluster, 2) < epoch(cluster, 1));

            cluster.coordinator(3).execute(batch.toString(), ConsistencyLevel.ALL);

            for (int key : keys)
                for (int node = 1; node <= 2; node++)
                    assertRows(cluster.get(node).executeInternal("SELECT total FROM k.t WHERE k = ?", key), row(2L));
        }
    }

    @Test
    public void testResultIsHintedIfReplicaDoesNotAnswer() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2).withConfig(c -> c.with(GOSSIP, NATIVE_PROTOCOL).set("write_request_timeout", "1s")).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, c counter)"));

            cluster.filters().verbs(MUTATION_REQ.id).from(1).to(2).drop();
            for (int k = 0; k < 20; k++)
                cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t SET c = c + 1 WHERE k = ?"), ConsistencyLevel.ONE, k);

            Awaitility.await().atMost(1, TimeUnit.MINUTES)
                      .until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT c FROM %s.t")).length == 20);
            for (int k = 0; k < 20; k++)
                assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT c FROM %s.t WHERE k = ?"), k), row(1L));
        }
    }

    private static List<Integer> keysWithoutReplicaOn(Cluster cluster, int node, int count)
    {
        List<Integer> keys = new ArrayList<>();
        for (int key = 0; keys.size() < count; key++)
        {
            if (!endpoints(cluster.get(1), key).contains("127.0.0." + node))
                keys.add(key);
        }
        return keys;
    }

    private static List<String> endpoints(IInvokableInstance instance, int key)
    {
        NodeToolResult result = instance.nodetoolResult("getendpoints", "k", "t", String.valueOf(key));
        result.asserts().success();
        return result.getStdout().trim().lines().collect(Collectors.toList());
    }

    @Test
    public void testEmptyContext() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(c -> c.with(GOSSIP, NATIVE_PROTOCOL)
                                                             .set("repaired_data_tracking_for_partition_reads_enabled", true)
                                                             .set("repaired_data_tracking_for_range_reads_enabled", true))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (a ascii, b ascii, c counter, d counter, PRIMARY KEY(a, b))"));
            cluster.get(1).executeInternal(withKeyspace("UPDATE %s.t SET c = c + 1, d = d + 1 WHERE a = 'a1' AND b = 'b1'"));
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t SET c = c + 2, d = d + 2 WHERE a = 'a1' AND b = 'b1'"));
            cluster.get(3).executeInternal(withKeyspace("UPDATE %s.t SET c = c + 3, d = d + 3 WHERE a = 'a1' AND b = 'b1'"));

            cluster.forEach(i -> i.flush(KEYSPACE));

            cluster.forEach(i -> i.runOnInstance(() -> {
                Iterator<SSTableReader> sstables = Keyspace.open(KEYSPACE)
                                                           .getColumnFamilyStore("t")
                                                           .getLiveSSTables()
                                                           .iterator();
                while (sstables.hasNext())
                {
                    SSTableReader sstable = sstables.next();
                    Descriptor descriptor = sstable.descriptor;
                    try
                    {
                        descriptor.getMetadataSerializer()
                                  .mutateRepairMetadata(descriptor, System.currentTimeMillis(), null, false);
                        sstable.reloadSSTableMetadata();
                    }
                    catch (IOException e)
                    {
                        throw new RuntimeException(e);
                    }
                }
            }));
            cluster.coordinator(1).execute(withKeyspace("select a,d from %s.t where a = 'a1'"), ConsistencyLevel.ALL);
            cluster.coordinator(2).execute(withKeyspace("select a,d from %s.t where a = 'a1'"), ConsistencyLevel.QUORUM);
            cluster.coordinator(3).execute(withKeyspace("select a,d from %s.t where a = 'a1'"), ConsistencyLevel.QUORUM);
        }
    }

    /**
     * A coordinator that is behind on the cluster metadata learns so from the other replica, after it has counted the
     * updates that it leads itself.
     */
    @Test
    public void testUpdateIsCountedOnceIfCoordinatorIsBehind() throws Throwable
    {
        Set<Integer> verbs = ImmutableSet.of(MUTATION_REQ.id, MUTATION_RSP.id, COUNTER_MUTATION_RSP.id, FAILURE_RSP.id,
                                             TCM_FETCH_PEER_LOG_RSP.id, TCM_FETCH_CMS_LOG_RSP.id);
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(GOSSIP, NATIVE_PROTOCOL).set("storage_compatibility_mode", "NONE"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, c counter)"));

            StringBuilder batch = new StringBuilder("BEGIN COUNTER BATCH ");
            for (int k = 0; k < 20; k++)
                batch.append(withKeyspace("UPDATE %s.t SET c = c + 1 WHERE k = ")).append(k).append("; ");
            batch.append("APPLY BATCH");
            for (int i = 0; i < 5; i++)
                cluster.coordinator(1).execute(batch.toString(), ConsistencyLevel.ALL);

            // node2 learns nothing about the schema change, except from responses to its writes
            cluster.filters().inbound().from(1).to(2).messagesMatching((from, to, message) -> !verbs.contains(message.verb())).drop();
            cluster.coordinator(1).execute(withKeyspace("ALTER TABLE %s.t WITH comment = 'test'"), ConsistencyLevel.ONE);
            assertTrue(epoch(cluster, 2) < epoch(cluster, 1));

            cluster.coordinator(2).execute(batch.toString(), ConsistencyLevel.ALL);
            assertEquals(epoch(cluster, 1), epoch(cluster, 2));

            for (int k = 0; k < 20; k++)
                for (int node = 1; node <= 2; node++)
                    assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT c FROM %s.t WHERE k = ?"), k), row(6L));
        }
    }

    private static long epoch(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
    }
}
