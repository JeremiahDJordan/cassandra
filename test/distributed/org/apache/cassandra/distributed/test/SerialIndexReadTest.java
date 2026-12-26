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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_SERIAL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_PROPOSE_REQ;
import static org.apache.cassandra.net.Verb.READ_REQ;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Serial reads of a partition that use an index.
 */
public class SerialIndexReadTest extends TestBaseImpl
{
    private static final ConsistencyLevel[] SERIAL_LEVELS = { SERIAL, LOCAL_SERIAL };
    private static final String[] TABLES = { KEYSPACE + ".legacy", KEYSPACE + ".custom" };

    private static Cluster cluster;
    private static int key;

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        cluster = init(Cluster.build(4).withConfig(config -> config.set("hinted_handoff_enabled", false)
                                                                   .set("dynamic_snitch", false)
                                                                   .set("cas_contention_timeout_in_ms", 5000L)
                                                                   .set("enable_sasi_indexes", true)
                                                                   .with(GOSSIP).with(NETWORK)).start(), 3);
        for (String table : TABLES)
            cluster.schemaChange("CREATE TABLE " + table + " (k int, c int, a int, b int, d int, PRIMARY KEY (k, c))" + (table.equals(TABLES[0]) ? "" : " WITH read_repair = 'NONE'"));
        for (String column : new String[]{ "a", "b" })
        {
            cluster.schemaChange("CREATE INDEX ON " + KEYSPACE + ".legacy(" + column + ')');
            cluster.schemaChange("CREATE CUSTOM INDEX ON " + KEYSPACE + ".custom(" + column + ") USING 'org.apache.cassandra.index.sasi.SASIIndex'");
        }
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

    /**
     * The read finishes a conditional update that was accepted but is not committed on any replica.
     */
    @Test
    public void testUncommittedUpdate()
    {
        for (String table : TABLES)
        {
            for (String filter : new String[]{ "a = 1", "a = 1 LIMIT 1", "a = 1 AND b = 1 ALLOW FILTERING" })
            {
                for (ConsistencyLevel serial : SERIAL_LEVELS)
                {
                    key++;
                    insert(table, 1, 1, 1, 1);
                    int[] replicas = replicas(KEYSPACE);

                    cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id).drop();
                    assertThatThrownBy(() -> update(table, 1, replicas[3], ConsistencyLevel.QUORUM)).hasMessageContaining("CAS operation timed out");
                    cluster.filters().reset();

                    assertRows(cluster.coordinator(replicas[0]).execute("SELECT d FROM " + table + " WHERE k = ? AND " + filter, serial, key), row(2));
                }
            }
        }
    }

    /**
     * The next page of a read, and an aggregation, see an update whose commit reached only one replica.
     */
    @Test
    public void testPagingAndAggregation()
    {
        String table = TABLES[0];
        key++;
        for (int c = 0; c < 3; c++)
            insert(table, c, 1, 1, 1);
        int[] replicas = replicas(KEYSPACE);

        // a quorum read goes to the first two replicas
        Iterator<Object[]> rows = cluster.coordinator(replicas[3]).executeWithPaging("SELECT d FROM " + table + " WHERE k = ? AND a = 1", SERIAL, 2, key);
        assertEquals(1, rows.next()[0]);
        assertEquals(1, rows.next()[0]);

        cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id).to(replicas[0], replicas[1]).drop();
        update(table, 2, replicas[3], ConsistencyLevel.ONE);
        cluster.filters().reset();
        assertTrue(rows.hasNext());
        assertEquals(2, rows.next()[0]);

        cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id).to(replicas[0], replicas[1]).drop();
        update(table, 1, replicas[3], ConsistencyLevel.ONE);
        cluster.filters().reset();
        assertRows(cluster.coordinator(replicas[3]).executeWithPaging("SELECT sum(d) FROM " + table + " WHERE k = ? AND a = 1", SERIAL, 2, key), row(5));
    }

    /**
     * The range read goes to replicas that missed a conditional update or its commit.
     */
    @Test
    public void testCommitOnOneReplica()
    {
        String table = TABLES[0];
        for (ConsistencyLevel serial : SERIAL_LEVELS)
        {
            key++;
            insert(table, 1, 1, 1, 1);
            int[] replicas = replicas(KEYSPACE);

            // the second replica misses the whole update, the first one its commit
            cluster.filters().outbound().verbs(PAXOS_PREPARE_REQ.id, PAXOS_PROPOSE_REQ.id).to(replicas[1]).drop();
            cluster.filters().outbound().verbs(PAXOS_COMMIT_REQ.id).to(replicas[0], replicas[1]).drop();
            update(table, 1, replicas[3], ConsistencyLevel.ONE);
            cluster.filters().reset();

            // a quorum read goes to the first two replicas
            cluster.filters().outbound().verbs(PAXOS_PREPARE_REQ.id).to(replicas[0]).drop();
            assertRows(cluster.coordinator(replicas[3]).execute("SELECT d FROM " + table + " WHERE k = ? AND a = 1", serial, key), row(2));
            cluster.filters().reset();
        }
    }

    /**
     * A read that asks a replica for more data returns rows from before or from after an update of the partition, but not
     * from both sides.
     */
    @Test
    public void testFollowUpReadWithConcurrentUpdate()
    {
        String table = TABLES[0];
        for (ConsistencyLevel serial : SERIAL_LEVELS)
        {
            key++;
            insert(table, 1, 1, 1, 0);
            insert(table, 2, 0, 1, 0);
            int[] replicas = replicas(KEYSPACE);
            // the other replicas don't return row 2, and are asked for it
            cluster.get(replicas[0]).executeInternal("UPDATE " + table + " SET a = 1 WHERE k = ? AND c = 2", key);

            AtomicInteger updates = new AtomicInteger();
            cluster.filters().outbound().verbs(READ_REQ.id).from(replicas[3]).messagesMatching((from, to, message) -> {
                int d = updates.get();
                if (d < 2 && CASTest.isFollowUpRead(cluster.get(replicas[3]), message))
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

            assertRows(cluster.coordinator(replicas[3]).execute("SELECT c, d FROM " + table + " WHERE k = ? AND a = 1", serial, key),
                       row(1, updates.get()), row(2, updates.get()));
            assertTrue(updates.get() > 0);
            cluster.filters().reset();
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
}
