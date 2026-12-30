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

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.commons.lang3.StringUtils;
import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * Two of three replicas get a request that contains a column or table which they don't know yet
 */
public class UnknownColumnTest extends TestBaseImpl
{
    @Test
    public void testReplicasCatchUp() throws Throwable
    {
        try (Cluster cluster = start())
        {
            changeSchemaAndCatchUp(cluster, "ALTER TABLE %s.tbl ADD a text");
            assertRows(execute(cluster, "SELECT k, v, a FROM %s.tbl WHERE k = 0"), row(0, 0, null));

            changeSchemaAndCatchUp(cluster, "ALTER TABLE %s.tbl ADD b text");
            assertRows(execute(cluster, "SELECT k, v, a, b FROM %s.tbl"), row(0, 0, null, null));

            changeSchemaAndCatchUp(cluster, "ALTER TABLE %s.tbl ADD c text");
            execute(cluster, "INSERT INTO %s.tbl (k, c) VALUES (0, 'c')");

            // a message of several frames
            String large = StringUtils.repeat('d', 200_000);
            changeSchemaAndCatchUp(cluster, "ALTER TABLE %s.tbl ADD d text");
            execute(cluster, "INSERT INTO %s.tbl (k, d) VALUES (0, '" + large + "')");

            changeSchemaAndCatchUp(cluster, "CREATE TABLE %s.tbl2 (k int PRIMARY KEY, v text)");
            execute(cluster, "INSERT INTO %s.tbl2 (k, v) VALUES (0, '" + large + "')");

            cluster.filters().reset();
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT k, v, a, b, c, d FROM %s.tbl"), ConsistencyLevel.ALL), row(0, 0, null, null, "c", large));
            assertRows(cluster.coordinator(3).execute(withKeyspace("SELECT k, v FROM %s.tbl2"), ConsistencyLevel.ALL), row(0, large));
        }
    }

    @Test
    public void testPausesAreSharedByPartitions() throws Throwable
    {
        try (Cluster cluster = start())
        {
            changeSchemaAndCatchUp(cluster, "ALTER TABLE %s.tbl ADD a text");

            // one pause for each partition would exceed the timeout
            StringBuilder batch = new StringBuilder("BEGIN UNLOGGED BATCH ");
            for (int k = 0; k < 500; k++)
                batch.append("INSERT INTO %1$s.tbl (k, a) VALUES (").append(k).append(", 'a'); ");
            execute(cluster, batch.append("APPLY BATCH").toString());

            assertRows(execute(cluster, "SELECT count(a) FROM %s.tbl"), row(500L));
        }
    }

    @Test
    public void testTopK() throws Throwable
    {
        try (Cluster cluster = start())
        {
            // each node has only a part of the data, so all of them are asked
            cluster.schemaChange("CREATE KEYSPACE ks1 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE ks1.tbl (k int PRIMARY KEY, v vector<float, 2>)");
            cluster.schemaChange("CREATE CUSTOM INDEX ON ks1.tbl(v) USING 'StorageAttachedIndex'");
            SAIUtil.waitForIndexQueryable(cluster, "ks1");
            for (int k = 0; k < 10; k++)
                execute(cluster, "INSERT INTO ks1.tbl (k, v) VALUES (" + k + ", [1, " + k + "])");

            changeSchemaAndCatchUp(cluster, "ALTER TABLE ks1.tbl ADD a text");
            assertEquals(10, execute(cluster, "SELECT k, a FROM ks1.tbl ORDER BY v ANN OF [1, 1] LIMIT 10").length);
        }
    }

    @Test
    public void testReplicasStayBehind() throws Throwable
    {
        try (Cluster cluster = start())
        {
            changeSchema(cluster, "ALTER TABLE %s.tbl ADD a text");
            cluster.filters().verbs(Verb.TCM_FETCH_PEER_LOG_REQ.id).drop();

            AtomicInteger requests = countWrites(cluster, () -> {});
            assertIncompatibleSchema(cluster, "INSERT INTO %s.tbl (k, a) VALUES (0, 'a')");
            // to two nodes, with five retries
            assertEquals(12, requests.get());
        }
    }

    @Test
    public void testNoRetryIfColumnIsDropped() throws Throwable
    {
        try (Cluster cluster = start())
        {
            changeSchema(cluster, "ALTER TABLE %s.tbl ADD a text");
            cluster.filters().verbs(Verb.TCM_FETCH_PEER_LOG_REQ.id).drop();

            AtomicInteger requests = countWrites(cluster, () -> execute(cluster, "ALTER TABLE %s.tbl DROP a"));
            assertIncompatibleSchema(cluster, "INSERT INTO %s.tbl (k, a) VALUES (0, 'a')");
            assertEquals(2, requests.get());
        }
    }

    private static AtomicInteger countWrites(Cluster cluster, Runnable onFirst)
    {
        AtomicInteger requests = new AtomicInteger();
        // a refused message isn't decoded, so inbound filters don't see it
        cluster.filters().outbound().verbs(Verb.MUTATION_REQ.id).from(1).messagesMatching((from, to, message) -> {
            if (requests.incrementAndGet() == 1)
                onFirst.run();
            return false;
        }).drop();
        return requests;
    }

    /**
     * The refusals reach node 1 once the node that sent them has fetched the change, however long that takes.
     */
    private static void changeSchemaAndCatchUp(Cluster cluster, String statement)
    {
        changeSchema(cluster, statement);
        long epoch = epoch(cluster, 1);
        cluster.filters().inbound().verbs(Verb.FAILURE_RSP.id).to(1).messagesMatching((from, to, message) -> {
            // without the 100 ms before the first check, as a batch has many refusals
            Awaitility.await().pollDelay(Duration.ZERO).atMost(1, TimeUnit.MINUTES).until(() -> epoch(cluster, from) >= epoch);
            return false;
        }).drop();
    }

    private static long epoch(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
    }

    // nodes 2 and 3 only learn of the change if they fetch it
    private static void changeSchema(Cluster cluster, String statement)
    {
        cluster.filters().reset();
        cluster.filters()
               .inbound()
               .verbs(Verb.TCM_REPLICATION.id, Verb.TCM_NOTIFY_REQ.id, Verb.GOSSIP_DIGEST_SYN.id, Verb.GOSSIP_DIGEST_ACK.id, Verb.GOSSIP_DIGEST_ACK2.id)
               .to(2, 3)
               .drop();
        execute(cluster, statement);
    }

    private static Cluster start() throws Throwable
    {
        Cluster cluster = init(Cluster.build(3).withDataDirCount(1).withConfig(c -> c.with(NETWORK, GOSSIP).set("write_request_timeout", "10s")).start());
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (0, 0)"), ConsistencyLevel.ALL);
        return cluster;
    }

    private static Object[][] execute(Cluster cluster, String statement)
    {
        return cluster.coordinator(1).execute(withKeyspace(statement), ConsistencyLevel.QUORUM);
    }

    private static void assertIncompatibleSchema(Cluster cluster, String statement)
    {
        assertThatThrownBy(() -> execute(cluster, statement)).hasMessageContaining("INCOMPATIBLE_SCHEMA");
    }
}
