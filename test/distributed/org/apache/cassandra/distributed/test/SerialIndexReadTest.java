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
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.service.paxos.PaxosState;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_SERIAL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PAXOS2_COMMIT_REMOTE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_PREPARE_REFRESH_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_PROPOSE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_PROPOSE_REQ;
import static org.apache.cassandra.net.Verb.READ_REQ;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Serial reads of a partition that use an index and filter on several columns.
 */
public class SerialIndexReadTest extends TestBaseImpl
{
    private static final int TOMBSTONE_FAILURE_THRESHOLD = 100;
    private static final ConsistencyLevel[] SERIAL_LEVELS = { SERIAL, LOCAL_SERIAL };
    private static final String[] TABLES = { KEYSPACE + ".sai", KEYSPACE + ".legacy" };
    private static final String[] FILTERS = { "a = 1 AND b = 1 LIMIT 1 ALLOW FILTERING", "a = 1 AND d < 5 ALLOW FILTERING", "a = 1 AND st = 1 ALLOW FILTERING" };

    private static Cluster cluster;
    private static int key;

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        cluster = init(Cluster.build(6).withConfig(config -> SAIUtil.withNonStrictReplicaFiltering(config, true)
                                                                   .set("hinted_handoff_enabled", false)
                                                                   .set("dynamic_snitch", false)
                                                                   .set("tombstone_warn_threshold", TOMBSTONE_FAILURE_THRESHOLD / 2)
                                                                   .set("tombstone_failure_threshold", TOMBSTONE_FAILURE_THRESHOLD)
                                                                   .set("cas_contention_timeout", "5s")
                                                                   .with(GOSSIP).with(NETWORK)).start(), 3);
        for (String table : TABLES)
            cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, a int, b int, d int, s set<int> static, st int static, PRIMARY KEY (k, c))" + (table.equals(TABLES[0]) ? " WITH speculative_retry = 'NONE'" : " WITH read_repair = 'NONE'"));
        for (String column : new String[]{ "a", "b" })
        {
            cluster.schemaChange("CREATE INDEX ON " + KEYSPACE + ".sai(" + column + ") USING 'sai'");
            cluster.schemaChange("CREATE INDEX ON " + KEYSPACE + ".legacy(" + column + ") USING 'legacy_local_table'");
        }
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Test
    public void testUncommittedUpdatePaxosV1()
    {
        testUncommittedUpdate(Config.PaxosVariant.v1);
    }

    @Test
    public void testUncommittedUpdatePaxosV2()
    {
        testUncommittedUpdate(Config.PaxosVariant.v2);
    }

    /**
     * The read finishes a conditional update that was accepted but is not committed on any replica.
     */
    private void testUncommittedUpdate(Config.PaxosVariant variant)
    {
        setPaxosVariant(variant);
        for (String table : TABLES)
        {
            for (String filter : table.equals(TABLES[0]) ? FILTERS : new String[]{ FILTERS[0] })
            {
                for (ConsistencyLevel serial : SERIAL_LEVELS)
                {
                    key++;
                    insert(table, 1, 1, 1, 1);
                    cluster.coordinator(1).execute("UPDATE " + table + " SET st = 1 WHERE k = ?", ConsistencyLevel.ALL, key);
                    int[] replicas = replicas(KEYSPACE);

                    cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id, PAXOS2_COMMIT_REMOTE_REQ.id).drop();
                    assertThatThrownBy(() -> update(table, 1, replicas[3], ConsistencyLevel.QUORUM)).hasMessageContaining("CAS operation timed out");
                    cluster.filters().reset();

                    assertRows(cluster.coordinator(replicas[0]).execute("SELECT d FROM " + table + " WHERE k = ? AND " + filter, serial, key), row(2));
                }
            }
        }
    }

    @Test
    public void testPagingAndAggregationPaxosV1()
    {
        testPagingAndAggregation(Config.PaxosVariant.v1);
    }

    @Test
    public void testPagingAndAggregationPaxosV2()
    {
        testPagingAndAggregation(Config.PaxosVariant.v2);
    }

    /**
     * The next page of a read, and an aggregation, see an update whose commit reached only one replica.
     */
    private void testPagingAndAggregation(Config.PaxosVariant variant)
    {
        setPaxosVariant(variant);
        String table = TABLES[0];
        key++;
        for (int c = 0; c < 3; c++)
            insert(table, c, 1, 1, 1);
        int[] replicas = replicas(KEYSPACE);

        // a quorum read goes to the first two replicas
        Iterator<Object[]> rows = cluster.coordinator(replicas[3]).executeWithPaging("SELECT d FROM " + table + " WHERE k = ? AND a = 1 AND b = 1 ALLOW FILTERING", SERIAL, 2, key);
        assertEquals(1, rows.next()[0]);
        assertEquals(1, rows.next()[0]);

        cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id, PAXOS2_COMMIT_REMOTE_REQ.id).to(replicas[0], replicas[1]).drop();
        update(table, 2, replicas[3], ConsistencyLevel.ONE);
        cluster.filters().reset();
        assertTrue(rows.hasNext());
        assertEquals(2, rows.next()[0]);

        cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id, PAXOS2_COMMIT_REMOTE_REQ.id).to(replicas[0], replicas[1]).drop();
        update(table, 1, replicas[3], ConsistencyLevel.ONE);
        cluster.filters().reset();
        assertRows(cluster.coordinator(replicas[3]).executeWithPaging("SELECT sum(d) FROM " + table + " WHERE k = ? AND a = 1 AND b = 1 ALLOW FILTERING", SERIAL, 2, key), row(5));
    }

    @Test
    public void testCommitOnOneReplicaPaxosV1()
    {
        testCommitOnOneReplica(Config.PaxosVariant.v1);
    }

    @Test
    public void testCommitOnOneReplicaPaxosV2()
    {
        testCommitOnOneReplica(Config.PaxosVariant.v2);
    }

    /**
     * The range read goes to replicas that missed a conditional update or its commit.
     */
    private void testCommitOnOneReplica(Config.PaxosVariant variant)
    {
        setPaxosVariant(variant);
        String table = TABLES[0];
        for (ConsistencyLevel serial : SERIAL_LEVELS)
        {
            key++;
            insert(table, 1, 1, 1, 1);
            int[] replicas = replicas(KEYSPACE);

            // the second replica misses the whole update, the first one its commit
            cluster.filters().outbound().verbs(PAXOS_PREPARE_REQ.id, PAXOS_PROPOSE_REQ.id, PAXOS2_PREPARE_REQ.id, PAXOS2_PROPOSE_REQ.id).to(replicas[1]).drop();
            cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id, PAXOS2_COMMIT_REMOTE_REQ.id).to(replicas[0], replicas[1]).drop();
            update(table, 1, replicas[3], ConsistencyLevel.ONE);
            cluster.filters().reset();

            // a quorum read goes to the first two replicas
            cluster.filters().outbound().verbs(PAXOS_PREPARE_REQ.id, PAXOS2_PREPARE_REQ.id).to(replicas[0]).drop();
            cluster.filters().inbound().verbs(PAXOS2_PREPARE_REFRESH_REQ.id).messagesMatching((from, to, message) -> delay()).drop();
            assertRows(cluster.coordinator(replicas[3]).execute("SELECT d FROM " + table + " WHERE k = ? AND a = 1 AND b = 1 ALLOW FILTERING", serial, key), row(2));
            cluster.filters().reset();
        }
    }

    /**
     * A newer ballot supersedes the read while it sends the commit to two replicas that missed the update, and one of them
     * doesn't get it.
     */
    @Test
    public void testSupersededRefreshPaxosV2()
    {
        setPaxosVariant(Config.PaxosVariant.v2);
        String keyspace = KEYSPACE + "_rf5";
        String table = keyspace + ".t";
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 5}");
        cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, a int, b int, d int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'");
        for (String column : new String[]{ "a", "b" })
            cluster.schemaChange("CREATE INDEX ON " + table + '(' + column + ") USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
        key++;
        insert(table, 1, 1, 1, 1);
        int[] replicas = replicas(keyspace);

        // the third and fourth replica miss the whole update, the first two its commit
        cluster.filters().outbound().verbs(PAXOS2_PREPARE_REQ.id, PAXOS2_PROPOSE_REQ.id).to(replicas[2], replicas[3]).drop();
        cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id, PAXOS2_COMMIT_REMOTE_REQ.id).to(replicas[0], replicas[1], replicas[2], replicas[3]).drop();
        update(table, 1, replicas[5], ConsistencyLevel.ONE);
        cluster.filters().reset();

        // a quorum read goes to the first three replicas
        cluster.filters().outbound().verbs(PAXOS2_PREPARE_REQ.id).to(replicas[0], replicas[1]).drop();
        AtomicBoolean lost = new AtomicBoolean();
        cluster.filters().outbound().verbs(PAXOS2_PREPARE_REFRESH_REQ.id).to(replicas[2]).messagesMatching((from, to, message) -> lost.compareAndSet(false, true)).drop();
        AtomicBoolean superseded = new AtomicBoolean();
        cluster.filters().outbound().verbs(PAXOS2_PREPARE_REFRESH_REQ.id).to(replicas[3]).messagesMatching((from, to, message) -> {
            if (superseded.compareAndSet(false, true))
                promiseNewerBallot(replicas[3], keyspace, "t", key);
            return false;
        }).drop();
        assertRows(cluster.coordinator(replicas[5]).execute("SELECT d FROM " + table + " WHERE k = ? AND a = 1 AND b = 1 ALLOW FILTERING", SERIAL, key), row(2));
        cluster.filters().reset();
        assertTrue(lost.get());
        assertTrue(superseded.get());
    }

    /**
     * The read finishes an uncommitted update, and its prepare does not read a static column that the query does not select.
     */
    @Test
    public void testTombstonesInUnselectedStaticColumnPaxosV2()
    {
        setPaxosVariant(Config.PaxosVariant.v2);
        String table = TABLES[0];
        key++;
        insert(table, 1, 1, 1, 1);
        int[] replicas = replicas(KEYSPACE);
        String elements = IntStream.range(0, 2 * TOMBSTONE_FAILURE_THRESHOLD).mapToObj(Integer::toString).collect(Collectors.joining(", "));
        cluster.coordinator(1).execute("UPDATE " + table + " SET s = s - {" + elements + "} WHERE k = ?", ConsistencyLevel.ALL, key);

        cluster.filters().outbound().verbs(PAXOS2_COMMIT_REMOTE_REQ.id, PAXOS_COMMIT_REQ.id).drop();
        assertThatThrownBy(() -> update(table, 1, replicas[3], ConsistencyLevel.QUORUM)).hasMessageContaining("CAS operation timed out");
        cluster.filters().reset();

        assertRows(cluster.coordinator(replicas[0]).execute("SELECT d FROM " + table + " WHERE k = ? AND a = 1 AND b = 1 ALLOW FILTERING", SERIAL, key), row(2));
    }

    @Test
    public void testFollowUpReadWithConcurrentUpdatePaxosV1()
    {
        testFollowUpReadWithConcurrentUpdate(Config.PaxosVariant.v1);
    }

    @Test
    public void testFollowUpReadWithConcurrentUpdatePaxosV2()
    {
        testFollowUpReadWithConcurrentUpdate(Config.PaxosVariant.v2);
    }

    /**
     * A read that asks a replica for more data returns rows from before or from after an update of the partition, but not
     * from both sides.
     */
    private void testFollowUpReadWithConcurrentUpdate(Config.PaxosVariant variant)
    {
        setPaxosVariant(variant);
        String table = TABLES[0];
        for (ConsistencyLevel serial : SERIAL_LEVELS)
        {
            key++;
            insert(table, 1, 1, 1, 0);
            insert(table, 2, 0, 0, 0);
            int[] replicas = replicas(KEYSPACE);
            // the other replicas don't return row 2, and are asked for it
            cluster.get(replicas[0]).executeInternal("UPDATE " + table + " SET a = 1, b = 1 WHERE k = ? AND c = 2", key);

            AtomicInteger updates = new AtomicInteger();
            cluster.filters().outbound().verbs(READ_REQ.id).from(replicas[3]).messagesMatching((from, to, message) -> {
                int d = updates.get();
                if (d < 2 && CASTestBase.isFollowUpRead(cluster.get(replicas[3]), message))
                {
                    updates.incrementAndGet();
                    assertRows(cluster.coordinator(replicas[2]).execute("BEGIN BATCH " +
                                                                        "UPDATE " + table + " SET d = ? WHERE k = ? AND c = 1 IF d = ?; " +
                                                                        "UPDATE " + table + " SET d = ? WHERE k = ? AND c = 2 IF d = ?; " +
                                                                        "APPLY BATCH", ConsistencyLevel.ALL, d + 1, key, d, d + 1, key, d),
                               row(true));
                }
                return false;
            }).drop();

            assertRows(cluster.coordinator(replicas[3]).execute("SELECT c, d FROM " + table + " WHERE k = ? AND a = 1 AND b = 1 ALLOW FILTERING", serial, key),
                       row(1, updates.get()), row(2, updates.get()));
            assertTrue(updates.get() > 0);
            cluster.filters().reset();
        }
    }

    @Test
    public void testPagedReadWithInPaxosV1()
    {
        testPagedReadWithIn(Config.PaxosVariant.v1);
    }

    @Test
    public void testPagedReadWithInPaxosV2()
    {
        testPagedReadWithIn(Config.PaxosVariant.v2);
    }

    /**
     * The partitions of a paged query with IN are read by key. The replicas return row 2, which doesn't match, and are asked
     * for row 3 because of it. The values of row 4 are on different replicas.
     */
    private void testPagedReadWithIn(Config.PaxosVariant variant)
    {
        setPaxosVariant(variant);
        String table = KEYSPACE + ".sai";
        String query = "SELECT c, d FROM " + table + " WHERE k IN (?, -1) AND ((a = 1 AND b = 1) OR (a = 7 AND b = 7))";
        for (ConsistencyLevel serial : SERIAL_LEVELS)
        {
            key++;
            insert(table, 1, 1, 1, 0);
            insert(table, 2, 1, 5, 0);
            insert(table, 3, 1, 1, 0);
            int[] replicas = replicas(KEYSPACE);

            AtomicInteger updates = new AtomicInteger();
            cluster.filters().outbound().verbs(READ_REQ.id).from(replicas[3]).messagesMatching((from, to, message) -> {
                if (updates.get() == 0 && CASTestBase.isFollowUpRead(cluster.get(replicas[3]), message))
                {
                    updates.incrementAndGet();
                    assertRows(cluster.coordinator(replicas[2]).execute("BEGIN BATCH " +
                                                                        "UPDATE " + table + " SET d = 1 WHERE k = ? AND c = 1 IF d = 0; " +
                                                                        "UPDATE " + table + " SET d = 1 WHERE k = ? AND c = 3 IF d = 0; " +
                                                                        "APPLY BATCH", ConsistencyLevel.ALL, key, key),
                               row(true));
                }
                return false;
            }).drop();
            assertRows(cluster.coordinator(replicas[3]).executeWithPaging(query, serial, 2, key), row(1, 1), row(3, 1));
            cluster.filters().reset();
            assertEquals(1, updates.get());

            cluster.get(replicas[0]).executeInternal("INSERT INTO " + table + " (k, c, a, d) VALUES (?, 4, 1, 1)", key);
            for (int i = 1; i <= 2; i++)
                cluster.get(replicas[i]).executeInternal("INSERT INTO " + table + " (k, c, b, d) VALUES (?, 4, 1, 1)", key);
            assertRows(cluster.coordinator(replicas[3]).executeWithPaging(query, serial, 10, key), row(1, 1), row(3, 1), row(4, 1));
        }
    }

    private static void update(String table, int c, int coordinator, ConsistencyLevel commit)
    {
        assertRows(cluster.coordinator(coordinator).execute("UPDATE " + table + " SET d = 2 WHERE k = ? AND c = ? IF d = 1", commit, key, c), row(true));
    }

    /**
     * Returns the replicas of the current key in the order in which reads contact them, then the other nodes.
     */
    private static int[] replicas(String keyspace)
    {
        List<String> endpoints = cluster.get(1).appliesOnInstance((String ks, Integer k) -> new ArrayList<>(StorageService.instance.getNaturalEndpointsWithPort(ks, Int32Type.instance.decompose(k))))
                                        .apply(keyspace, key);
        return IntStream.rangeClosed(1, cluster.size())
                        .boxed()
                        .sorted(Comparator.comparingInt(node -> {
                            InetSocketAddress address = cluster.get(node).config().broadcastAddress();
                            int index = endpoints.indexOf(address.getAddress().getHostAddress() + ':' + address.getPort());
                            return index < 0 ? cluster.size() : index;
                        }))
                        .mapToInt(Integer::intValue)
                        .toArray();
    }

    private static void insert(String table, int c, int a, int b, int d)
    {
        cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, a, b, d) VALUES (?, ?, ?, ?, ?)", ConsistencyLevel.ALL, key, c, a, b, d);
    }

    private static void promiseNewerBallot(int node, String keyspace, String table, int k)
    {
        cluster.get(node).runOnInstance(() -> {
            TableMetadata metadata = Schema.instance.getTableMetadata(keyspace, table);
            try (PaxosState state = PaxosState.get(metadata.partitioner.decorateKey(Int32Type.instance.decompose(k)), metadata))
            {
                Ballot latest = state.currentSnapshot().promised;
                state.promiseIfNewer(Paxos.newBallot(latest, org.apache.cassandra.db.ConsistencyLevel.SERIAL), true);
            }
        });
    }

    private static boolean delay()
    {
        Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
        return false;
    }

    private static void setPaxosVariant(Config.PaxosVariant variant)
    {
        String name = variant.name();
        cluster.forEach(node -> node.runOnInstance(() -> Paxos.setPaxosVariant(Config.PaxosVariant.valueOf(name))));
    }
}
