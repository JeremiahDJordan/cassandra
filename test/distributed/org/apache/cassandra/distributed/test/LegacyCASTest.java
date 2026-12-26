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

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessage;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.distributed.impl.UnsafeGossipHelper;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ANY;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PAXOS_PROPOSE_REQ;
import static org.apache.cassandra.net.Verb.READ_REQ;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class LegacyCASTest extends CASCommonTestCases
{
    private static Cluster CLUSTER;

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        TestBaseImpl.beforeClass();
        CLUSTER = init(Cluster.create(3, config()));
    }

    @AfterClass
    public static void afterClass()
    {
        if (CLUSTER != null)
            CLUSTER.close();
    }

    @After
    public void resetFilters()
    {
        CLUSTER.filters().reset();
    }

    private static Consumer<IInstanceConfig> config()
    {
        return config -> config
                .set("paxos_variant", "v1")
                .set("write_request_timeout_in_ms", 5000L)
                .set("cas_contention_timeout_in_ms", 5000L)
                .set("request_timeout_in_ms", 5000L);
    }

    /**
     * This particular variant is unique to legacy Paxos because of the differing quorums for consensus, read and commit.
     * It is also unique to range movements with an even-numbered RF under legacy paxos.
     *
     * Range movements do not necessarily complete; they may be aborted.
     * CAS consistency should not be affected by this.
     *
     *  - Range moving from {1, 2} to {2, 3}; witnessed by all
     *  - Promised and Accepted on {2, 3}; Commits are delayed and arrive after next commit (or perhaps vanish)
     *  - Range move cancelled; a new one starts moving {1, 2} to {2, 4}; witnessed by all
     *  - Promised, Accepted and Committed on {1, 4}
     */
    @Ignore // known to be unsafe, just documents issue
    @Test
    public void testAbortedRangeMovement() throws Throwable
    {
        try (Cluster cluster = Cluster.create(4, config()))
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};");
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v1 int, v2 int, PRIMARY KEY (pk, ck))");
            int pk = pk(cluster, 1, 2);

            // set {3} bootstrapping, {4} not in ring
            for (int i = 1 ; i <= 4 ; ++i)
                cluster.get(i).acceptsOnInstance(UnsafeGossipHelper::removeFromRing).accept(cluster.get(3));
            for (int i = 1 ; i <= 4 ; ++i)
                cluster.get(i).acceptsOnInstance(UnsafeGossipHelper::removeFromRing).accept(cluster.get(4));
            for (int i = 1 ; i <= 4 ; ++i)
                cluster.get(i).acceptsOnInstance(UnsafeGossipHelper::addToRingBootstrapping).accept(cluster.get(3));

            // {3} promises and accepts on !{1} => {2, 3}
            // {3} commits do not YET arrive on either of {1, 2} (must be either due to read quorum differing on legacy Paxos)
            drop(cluster, 3, to(1), to(), to(1), to(1, 2));
            assertRows(cluster.coordinator(3).execute("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v1) VALUES (?, 1, 1) IF NOT EXISTS", ANY, pk),
                    row(true));

            // abort {3} bootstrap, start {4} bootstrap
            for (int i = 1 ; i <= 4 ; ++i)
                cluster.get(i).acceptsOnInstance(UnsafeGossipHelper::removeFromRing).accept(cluster.get(3));
            for (int i = 1 ; i <= 4 ; ++i)
                cluster.get(i).acceptsOnInstance(UnsafeGossipHelper::addToRingBootstrapping).accept(cluster.get(4));

            // {4} promises and accepts on !{2} => {1, 4}
            // {4} commits on {1, 2, 4}
            drop(cluster, 4, to(2), to(), to(2), to());
            assertRows(cluster.coordinator(4).execute("INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v2) VALUES (?, 1, 2) IF NOT EXISTS", QUORUM, pk),
                    row(false, pk, 1, 1, null));
        }
    }

    @Test
    public void testShortReadProtectionWithConcurrentUpdate()
    {
        testFollowUpReadWithConcurrentUpdate("LIMIT 2", "BLOCKING");
    }

    @Test
    public void testReplicaFilteringProtectionWithConcurrentUpdate()
    {
        testFollowUpReadWithConcurrentUpdate("AND f = 1 ALLOW FILTERING", "NONE");
    }

    /**
     * A serial read that asks a replica for more data returns rows from before or from after an update of the partition,
     * but not from both sides.
     */
    private void testFollowUpReadWithConcurrentUpdate(String restriction, String readRepair)
    {
        String table = KEYSPACE + "." + tableName("tbl");
        CLUSTER.schemaChange("CREATE TABLE " + table + " (pk int, ck int, f int, v int, PRIMARY KEY (pk, ck)) WITH read_repair = '" + readRepair + "'");
        for (int ck = 1; ck <= 3; ck++)
            CLUSTER.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, f, v) VALUES (1, ?, ?, 0)", ConsistencyLevel.ALL, ck, ck == 2 ? 1 : 0);
        // only node 1 has these updates, so the other nodes don't return row 3 at first, and are asked for it
        CLUSTER.get(1).executeInternal("DELETE FROM " + table + " WHERE pk = 1 AND ck = 1");
        CLUSTER.get(1).executeInternal("UPDATE " + table + " SET f = 1 WHERE pk = 1 AND ck = 3");

        AtomicInteger updates = new AtomicInteger();
        CLUSTER.filters().outbound().verbs(READ_REQ.id).from(1).messagesMatching((from, to, message) -> {
            int v = updates.get();
            if (v < 2 && isFollowUpRead(CLUSTER.get(1), message))
            {
                updates.incrementAndGet();
                assertRows(CLUSTER.coordinator(3).execute("BEGIN BATCH " +
                                                          "UPDATE " + table + " SET v = ? WHERE pk = 1 AND ck = 2 IF v = ?; " +
                                                          "UPDATE " + table + " SET v = ? WHERE pk = 1 AND ck = 3 IF v = ?; " +
                                                          "APPLY BATCH", ConsistencyLevel.ALL, v + 1, v, v + 1, v),
                           row(true));
            }
            return false;
        }).drop();

        assertRows(CLUSTER.coordinator(1).execute("SELECT ck, v FROM " + table + " WHERE pk = 1 " + restriction, ConsistencyLevel.SERIAL),
                   row(2, updates.get()), row(3, updates.get()));
        CLUSTER.filters().reset();
        assertTrue(updates.get() > 0);
        assertRows(CLUSTER.coordinator(1).execute("SELECT ck FROM " + table + " WHERE pk = 1 ORDER BY ck DESC", ConsistencyLevel.SERIAL), row(3), row(2));
    }

    /**
     * The same for a read with a limit. Replica filtering protection reads as many rows as the limit at a time, and one of the
     * first ones doesn't match.
     */
    @Test
    public void testReplicaFilteringProtectionWithLimit()
    {
        String table = KEYSPACE + "." + tableName("tbl");
        CLUSTER.schemaChange("CREATE TABLE " + table + " (pk int, ck int, v int, w int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'");
        for (int ck = 1; ck <= 4; ck++)
            CLUSTER.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, v, w) VALUES (1, ?, 1, 0)", ConsistencyLevel.ALL, ck);
        for (int node : new int[]{ 2, 3 })
            for (int ck : new int[]{ 1, 4 })
                CLUSTER.get(node).executeInternal("UPDATE " + table + " SET v = 2 WHERE pk = 1 AND ck = ?", ck);

        // another node is asked for row 1 after an update of the rows 2 and 3
        AtomicInteger updates = new AtomicInteger();
        CLUSTER.filters().outbound().verbs(READ_REQ.id).from(1).messagesMatching((from, to, message) -> {
            if (updates.get() == 0 && isFollowUpRead(CLUSTER.get(1), message))
            {
                updates.incrementAndGet();
                assertRows(CLUSTER.coordinator(3).execute("BEGIN BATCH " +
                                                          "UPDATE " + table + " SET w = 1 WHERE pk = 1 AND ck = 2 IF w = 0; " +
                                                          "UPDATE " + table + " SET w = 1 WHERE pk = 1 AND ck = 3 IF w = 0; " +
                                                          "APPLY BATCH", ConsistencyLevel.ALL),
                           row(true));
            }
            return false;
        }).drop();

        String query = "SELECT ck, w FROM " + table + " WHERE pk = 1 AND v = 1";
        assertRows(CLUSTER.coordinator(1).execute(query + " LIMIT 2 ALLOW FILTERING", ConsistencyLevel.SERIAL), row(2, 1), row(3, 1));
        assertRows(CLUSTER.coordinator(1).execute(query + " ORDER BY ck DESC LIMIT 2 ALLOW FILTERING", ConsistencyLevel.SERIAL), row(3, 1), row(2, 1));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(query + " ALLOW FILTERING", ConsistencyLevel.SERIAL, 2), row(2, 1), row(3, 1));
    }

    /**
     * Only one node accepts an empty proposal, because a newer ballot gets in between. A read, or an update whose condition
     * is not met, starts again.
     */
    @Test
    public void testPartlyAcceptedEmptyProposal()
    {
        String tableName = tableName("tbl");
        String table = KEYSPACE + "." + tableName;
        CLUSTER.schemaChange("CREATE TABLE " + table + " (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        CLUSTER.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, v) VALUES (1, 1, 1)", ConsistencyLevel.ALL);

        AtomicInteger ballots = new AtomicInteger();
        CLUSTER.filters().outbound().verbs(PAXOS_PROPOSE_REQ.id).from(1).messagesMatching((from, to, message) -> {
            if (ballots.compareAndSet(0, 1))
                for (int node = 2; node <= 3; node++)
                    promiseNewerBallot(CLUSTER.get(node), tableName, 1);
            return false;
        }).drop();
        assertRows(CLUSTER.coordinator(1).execute("SELECT v FROM " + table + " WHERE pk = 1", ConsistencyLevel.SERIAL), row(1));
        assertEquals(1, ballots.get());

        ballots.set(0);
        assertRows(CLUSTER.coordinator(1).execute("UPDATE " + table + " SET v = 3 WHERE pk = 1 AND ck = 1 IF v = 2", ConsistencyLevel.QUORUM), row(false, 1));
        assertEquals(1, ballots.get());
    }

    private static boolean isFollowUpRead(IInvokableInstance instance, IMessage message)
    {
        return instance.callOnInstance(() -> {
            SinglePartitionReadCommand command = (SinglePartitionReadCommand) Instance.deserializeMessage(message).payload;
            return !command.clusteringIndexFilter().selectsAllPartition();
        });
    }

    protected Cluster getCluster()
    {
        return CLUSTER;
    }
}
