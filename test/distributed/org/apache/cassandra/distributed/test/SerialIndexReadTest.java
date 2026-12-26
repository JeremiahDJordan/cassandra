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
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.service.paxos.Paxos;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_SERIAL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PAXOS2_COMMIT_REMOTE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_REQ;
import static org.apache.cassandra.net.Verb.READ_REQ;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Serial reads of a partition that use an index and filter on several columns.
 */
@RunWith(Parameterized.class)
public class SerialIndexReadTest extends TestBaseImpl
{
    private static final String TABLE = KEYSPACE + ".tbl";
    private static final String FILTER = " FROM " + TABLE + " WHERE k = ? AND a = 1 AND b = 1";

    private static Cluster cluster;
    private static int key;

    @Parameterized.Parameter
    public Config.PaxosVariant variant;

    @Parameterized.Parameters(name = "{0}")
    public static Iterable<Config.PaxosVariant> variants()
    {
        return Arrays.asList(Config.PaxosVariant.v1, Config.PaxosVariant.v2);
    }

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        cluster = init(Cluster.build(4).withConfig(config -> config.set("hinted_handoff_enabled", false)
                                                                   .set("dynamic_snitch", false)
                                                                   .set("sai_options", Collections.singletonMap("non_strict_replica_filtering_enabled", true))
                                                                   .with(GOSSIP).with(NETWORK)).start(), 3);
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int, c int, a int, b int, d int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'");
        for (String column : new String[]{ "a", "b" })
            cluster.schemaChange("CREATE INDEX ON " + TABLE + '(' + column + ") USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Before
    public void setPaxosVariant()
    {
        key = nextKey();
        String name = variant.name();
        cluster.forEach(node -> node.runOnInstance(() -> Paxos.setPaxosVariant(Config.PaxosVariant.valueOf(name))));
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    /**
     * The read finishes a conditional update that was accepted but isn't committed on any replica.
     */
    @Test
    public void testUncommittedUpdate()
    {
        for (ConsistencyLevel serial : new ConsistencyLevel[]{ SERIAL, LOCAL_SERIAL })
        {
            key = nextKey();
            insert(1, 1, 1, 1);
            cluster.filters().verbs(PAXOS_COMMIT_REQ.id, PAXOS2_COMMIT_REMOTE_REQ.id).drop();
            assertThatThrownBy(() -> update(1, QUORUM)).hasMessageContaining("CAS operation timed out");
            cluster.filters().reset();
            assertRows(cluster.coordinator(1).execute("SELECT d" + FILTER, serial, key), row(2));
        }
    }

    /**
     * The next page of a read, and an aggregation, see an update whose commit reached only one replica.
     */
    @Test
    public void testPagingAndAggregation()
    {
        for (int c = 0; c < 3; c++)
            insert(c, 1, 1, 1);

        Iterator<Object[]> rows = cluster.coordinator(1).executeWithPaging("SELECT d" + FILTER, SERIAL, 2, key);
        assertEquals(1, rows.next()[0]);
        assertEquals(1, rows.next()[0]);
        updateCommittedOnThirdNode(2);
        assertTrue(rows.hasNext());
        assertEquals(2, rows.next()[0]);

        updateCommittedOnThirdNode(1);
        assertRows(cluster.coordinator(1).executeWithPaging("SELECT sum(d)" + FILTER, SERIAL, 2, key), row(5));
    }

    /**
     * All replicas return the rows that match one of the columns too.
     */
    @Test
    public void testRowsMatchingOneColumn()
    {
        insert(1, 1, 2, 1);
        insert(2, 1, 1, 2);
        insert(3, 2, 1, 3);
        insert(4, 1, 1, 4);

        assertRows(cluster.coordinator(1).execute("SELECT c" + FILTER, SERIAL, key), row(2), row(4));
        assertRows(cluster.coordinator(1).execute("SELECT c" + FILTER + " LIMIT 1", SERIAL, key), row(2));
        assertRows(cluster.coordinator(1).executeWithPaging("SELECT c" + FILTER, SERIAL, 1, key), row(2), row(4));
        assertRows(cluster.coordinator(1).executeWithPaging("SELECT sum(d)" + FILTER, SERIAL, 1, key), row(6));
    }

    /**
     * No replica that is read has both values of the row, so each has to return its part of it. The coordinator isn't a replica.
     */
    @Test
    public void testValuesOnDifferentReplicas()
    {
        for (int node = 1; node <= 3; node++)
            cluster.get(node).executeInternal("INSERT INTO " + TABLE + " (k, c, " + (node == 1 ? "a" : "b") + ") VALUES (?, 1, 1)", key);

        // nodes 1 and 2 answer
        cluster.filters().verbs(PAXOS2_PREPARE_REQ.id).to(3).drop();
        assertRows(cluster.coordinator(4).execute("SELECT c" + FILTER, SERIAL, key), row(1));
    }

    /**
     * The first row that the replicas return only matches one of the columns, so they are asked for more. The rows are from
     * before or from after an update of the partition, but not from both sides.
     */
    @Test
    public void testLimitWithConcurrentUpdate()
    {
        insert(1, 1, 2, 1);
        insert(2, 1, 1, 1);
        insert(3, 1, 1, 1);

        AtomicInteger updates = updateAtFollowUpRead();
        assertRows(cluster.coordinator(1).execute("SELECT d" + FILTER + " LIMIT 2", SERIAL, key), row(2), row(2));
        assertTrue(updates.get() > 0);
    }

    /**
     * The same for a page of a query with IN. The values of row 4 are on different replicas.
     */
    @Test
    public void testPagedReadWithIn()
    {
        String query = "SELECT c, d FROM " + TABLE + " WHERE k IN (?, -1) AND ((a = 1 AND b = 1) OR (a = 7 AND b = 7))";
        insert(1, 1, 2, 1);
        insert(2, 1, 1, 1);
        insert(3, 1, 1, 1);

        AtomicInteger updates = updateAtFollowUpRead();
        assertRows(cluster.coordinator(1).executeWithPaging(query, SERIAL, 2, key), row(2, 2), row(3, 2));
        assertTrue(updates.get() > 0);
        cluster.filters().reset();

        for (int node = 1; node <= 3; node++)
            cluster.get(node).executeInternal("INSERT INTO " + TABLE + " (k, c, d, " + (node == 1 ? "a" : "b") + ") VALUES (?, 4, 2, 1)", key);
        assertRows(cluster.coordinator(1).executeWithPaging(query, SERIAL, 10, key), row(2, 2), row(3, 2), row(4, 2));
    }

    /**
     * Updates the rows 2 and 3 when node 1 asks another replica for more rows for the first time.
     */
    private static AtomicInteger updateAtFollowUpRead()
    {
        AtomicInteger updates = new AtomicInteger();
        cluster.filters().outbound().verbs(READ_REQ.id).from(1).messagesMatching((from, to, message) -> {
            if (CASTestBase.isFollowUpRead(cluster.get(1), message) && updates.getAndIncrement() == 0)
                assertRows(cluster.coordinator(4).execute("BEGIN BATCH " +
                                                          "UPDATE " + TABLE + " SET d = 2 WHERE k = ? AND c = 2 IF d = 1; " +
                                                          "UPDATE " + TABLE + " SET d = 2 WHERE k = ? AND c = 3 IF d = 1; " +
                                                          "APPLY BATCH", ALL, key, key),
                           row(true));
            return false;
        }).drop();
        return updates;
    }

    /**
     * The next key whose replicas are the nodes 1, 2 and 3. A quorum read by node 1 contacts the first two.
     */
    private static int nextKey()
    {
        int next = key;
        Token token;
        do
        {
            token = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(++next));
        }
        while (token.compareTo(cluster.tokens().get(0)) > 0);
        return next;
    }

    private static void insert(int c, int a, int b, int d)
    {
        cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, c, a, b, d) VALUES (?, ?, ?, ?, ?)", ALL, key, c, a, b, d);
    }

    private static void update(int c, ConsistencyLevel commit)
    {
        assertRows(cluster.coordinator(4).execute("UPDATE " + TABLE + " SET d = 2 WHERE k = ? AND c = ? IF d = 1", commit, key, c), row(true));
    }

    private static void updateCommittedOnThirdNode(int c)
    {
        cluster.filters().verbs(PAXOS_COMMIT_REQ.id, PAXOS2_COMMIT_REMOTE_REQ.id).to(1, 2).drop();
        update(c, ONE);
        cluster.filters().reset();
    }
}
