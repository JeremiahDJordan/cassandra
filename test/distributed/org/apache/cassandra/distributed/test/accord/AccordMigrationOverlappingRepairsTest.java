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

import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessage;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Two full repairs that both begin in the first phase of a migration to Accord
 */
public class AccordMigrationOverlappingRepairsTest extends AccordBootstrapTestBase
{
    private static final int KEYS = 60;
    private static final int[] PAXOS = { Verb.PAXOS2_PREPARE_REQ.id, Verb.PAXOS2_PREPARE_REFRESH_REQ.id, Verb.PAXOS2_PROPOSE_REQ.id,
                                         Verb.PAXOS2_COMMIT_AND_PREPARE_REQ.id, Verb.PAXOS2_COMMIT_REMOTE_REQ.id, Verb.PAXOS_COMMIT_REQ.id, Verb.MUTATION_REQ.id };

    @Test
    public void testOverlappingRepairs() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withoutVNodes()
                                      .withConfig(config -> config.set("paxos_variant", "v2")
                                                                  .set("hinted_handoff_enabled", false)
                                                                  .set("accord.shard_durability_target_splits", "1")
                                                                  .with(NETWORK, GOSSIP))
                                      .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class':'SimpleStrategy', 'replication_factor':3}");
            cluster.schemaChange("CREATE TABLE ks.tbl (k int PRIMARY KEY, v int)");
            for (int k = 0; k < KEYS; k++)
                cluster.coordinator(1).execute("INSERT INTO ks.tbl (k, v) VALUES (?, 0)", ConsistencyLevel.ALL, k);
            cluster.schemaChange("ALTER TABLE ks.tbl WITH transactional_mode = 'full'");
            awaitMaxEpochReadyToRead(cluster);

            // both repairs wait for the other replicas, and all replicas have read their data
            HeldValidations first = new HeldValidations(cluster, 1);
            HeldValidations second = new HeldValidations(cluster, 2);
            CompletableFuture<Void> repair1 = CompletableFuture.runAsync(() -> repair(cluster, 1));
            CompletableFuture<Void> repair2 = CompletableFuture.runAsync(() -> repair(cluster, 2));
            first.await();
            second.await();
            for (int node = 1; node <= 2; node++)
            {
                String validated = "Received merkle tree for tbl from " + cluster.get(node).config().broadcastAddress().toString().replaceAll("[^/]*/", "/");
                int coordinator = node;
                Util.spinUntilTrue(() -> !cluster.get(coordinator).logs().grep(validated).getResult().isEmpty(), 60);
            }

            // node 3 misses the updates
            IMessageFilters.Filter filter = cluster.filters().verbs(PAXOS).to(3).drop();
            for (int k = 0; k < KEYS; k++)
                assertRows(cluster.coordinator(1).execute("UPDATE ks.tbl SET v = 1 WHERE k = ? IF v = 0", ConsistencyLevel.QUORUM, k), row(true));
            filter.off();

            first.release();
            repair1.get(3, TimeUnit.MINUTES);
            second.release();
            repair2.get(3, TimeUnit.MINUTES);
            boolean migrating = isMigrating(cluster);
            if (migrating)
                repair(cluster, 2);
            assertFalse(isMigrating(cluster));

            for (int k = 0; k < KEYS; k++)
                assertRows(cluster.coordinator(3).execute("SELECT v FROM ks.tbl WHERE k = ?", ConsistencyLevel.QUORUM, k), row(1));
            assertTrue(migrating);
        }
    }

    private static class HeldValidations
    {
        private final Cluster cluster;
        private final int coordinator;
        private final Set<Integer> from = ConcurrentHashMap.newKeySet();
        private final ConcurrentLinkedQueue<IMessage> messages = new ConcurrentLinkedQueue<>();
        private final AtomicBoolean released = new AtomicBoolean();

        HeldValidations(Cluster cluster, int coordinator)
        {
            this.cluster = cluster;
            this.coordinator = coordinator;
            cluster.filters().verbs(Verb.VALIDATION_RSP.id).to(coordinator).messagesMatching((source, to, message) -> {
                if (released.get() || source == to)
                    return false;
                messages.add(message);
                from.add(source);
                return true;
            }).drop();
        }

        void await()
        {
            Util.spinUntilTrue(() -> from.size() >= 2, 120);
        }

        void release()
        {
            released.set(true);
            for (IMessage message : messages)
                cluster.get(coordinator).receiveMessage(message);
        }
    }

    private static void repair(Cluster cluster, int node)
    {
        cluster.get(node).nodetoolResult("repair", "--full", "ks", "tbl").asserts().success();
    }

    private static boolean isMigrating(Cluster cluster)
    {
        // node 2 makes the last commit
        return cluster.get(2).callOnInstance(() -> ClusterMetadata.current().consensusMigrationState.tableStates.containsKey(Schema.instance.getTableMetadata("ks", "tbl").id));
    }
}
