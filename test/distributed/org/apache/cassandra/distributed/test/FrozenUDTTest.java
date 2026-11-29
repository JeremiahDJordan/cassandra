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
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

@RequiresClusterMetadataService
public class FrozenUDTTest extends TestBaseImpl
{
    @Test
    public void testAddAndUDTField() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(1).start()))
        {
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck))");
            for (int i = 0; i < 10; i++)
                cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(i) + ", ? )", ConsistencyLevel.ALL, i, i);

            for (int i = 0; i < 10; i++)
                assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(i), ConsistencyLevel.ALL, i),
                           row(i));

            cluster.schemaChange("alter type " + KEYSPACE + ".a add bar text");

            for (int i = 5; i < 15; i++)
                cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(i) + ", ? )", ConsistencyLevel.ALL, i, i);
            cluster.forEach(i -> i.flush(KEYSPACE));

            for (int i = 5; i < 15; i++)
                assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(i), ConsistencyLevel.ALL, i),
                           row(i));
        }
    }

    @Test
    public void testEmptyValue() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(1).start()))
        {
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck))");
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (1, system.from_json('{\"foo\":\"\"}'), 1)", ConsistencyLevel.ALL);
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (1, system.from_json('{\"foo\":\"a\"}'), 2)", ConsistencyLevel.ALL);
            cluster.forEach(i -> i.flush(KEYSPACE));

            Runnable check = () -> {
                assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = 1 and ck = system.from_json('{\"foo\":\"\"}')", ConsistencyLevel.ALL),
                           row(1));
                assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = 1 and ck = system.from_json('{\"foo\":\"a\"}')", ConsistencyLevel.ALL),
                           row(2));
            };

            check.run();
            cluster.schemaChange("alter type " + KEYSPACE + ".a add bar text");
            check.run();

            assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = 1 and ck = system.from_json('{\"foo\":\"\",\"bar\":\"\"}')", ConsistencyLevel.ALL));
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (1, system.from_json('{\"foo\":\"\",\"bar\":\"\"}'), 3)", ConsistencyLevel.ALL);
            check.run();
            assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = 1 and ck = system.from_json('{\"foo\":\"\",\"bar\":\"\"}')", ConsistencyLevel.ALL),
                       row(3));
        }
    }

    @Test
    public void testUpgradeSStables() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(1).start()))
        {
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck))");
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(1) + ", ? )", ConsistencyLevel.ALL, 1, 1);
            assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(1), ConsistencyLevel.ALL, 1), row(1));
            cluster.forEach(i -> i.flush(KEYSPACE));
            assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(1), ConsistencyLevel.ALL, 1), row(1));

            cluster.schemaChange("alter type " + KEYSPACE + ".a add bar text");
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(2) + ", ? )", ConsistencyLevel.ALL, 2, 2);
            cluster.forEach(i -> i.flush(KEYSPACE));
            assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(2), ConsistencyLevel.ALL, 2), row(2));

            cluster.forEach(i -> i.runOnInstance(() -> {
                try
                {
                    StorageService.instance.upgradeSSTables(KEYSPACE, false, "x");
                }
                catch (IOException | ExecutionException | InterruptedException e)
                {
                    throw new RuntimeException(e);
                }
            }));

            cluster.forEach(i -> i.forceCompact(KEYSPACE, "x"));

            for (int i = 1; i < 3; i++)
                assertRows(cluster.coordinator(1).execute("select i from " + KEYSPACE + ".x WHERE id = ? and ck = " + json(i), ConsistencyLevel.ALL, i),
                           row(i));
        }
    }

    /* See CASSANDRA-19764 */
    @Test
    public void testDivergentSchemas() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("hinted_handoff_enabled", true)
                                                                       .set("hints_flush_period", "1s"))
                                           .start()))
        {
            cluster.schemaChange("create type " + KEYSPACE + ".a (foo text)");
            cluster.schemaChange("create table " + KEYSPACE + ".x (id int, ck frozen<a>, i int, primary key (id, ck))");
            cluster.filters().verbs(Verb.TCM_REPLICATION.id).to(2).drop().on();
            cluster.coordinator(1).execute("alter type " + KEYSPACE + ".a add bar text", ConsistencyLevel.QUORUM);
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 2);

            // node 2 refuses the write from the later version of the type, and gets it from the hint once it has caught up
            try
            {
                cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(1, 1) + ", ? )", ConsistencyLevel.ALL,
                                               1, 1);
                Assert.fail("Expected node 2 to refuse the write");
            }
            catch (Exception e)
            {
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("REPLICA_BEHIND_SCHEMA from /127.0.0.2"));
            }
            cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (?, " + json(1, 2) + ", ? )", ConsistencyLevel.QUORUM,
                                           2, 2);
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> assertRows(cluster.get(2).executeInternal("select id, i from " + KEYSPACE + ".x"),
                                                      row(1, 1),
                                                      row(2, 2)));
            cluster.get(2).flush(KEYSPACE);
        }
    }

    @Test
    public void testDivergentSchemasCounterLeader() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(config -> config.with(NETWORK, GOSSIP)).start()))
        {
            String ks = KEYSPACE + "_rf1";
            cluster.schemaChange("create keyspace " + ks + " with replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("create type " + ks + ".a (foo text)");
            cluster.schemaChange("create table " + ks + ".c (id int, ck frozen<a>, n counter, primary key (id, ck))");
            int key = keyOwnedBy(cluster, ks, "c", "127.0.0.2");
            cluster.setUncaughtExceptionsFilter((node, t) -> node == 2 && t.getMessage() != null &&
                                                             t.getMessage().toLowerCase().contains("could not catch up"));
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            ClusterUtils.dropAllEntriesBeginningAt(cluster.get(2), ClusterUtils.getCurrentEpoch(cluster.get(1)).nextEpoch());
            cluster.get(1).schemaChangeInternal("alter type " + ks + ".a add bar text");
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1), 2);

            // node 2, the counter leader, decodes the increment before it catches up, and refuses it before it reads or
            // changes its counters
            cluster.filters().inbound().verbs(Verb.COUNTER_MUTATION_REQ.id).to(2).messagesMatching((from, to, message) -> {
                ClusterUtils.clearEntryFilters(cluster.get(2));
                return false;
            }).drop();
            String increment = "update " + ks + ".c set n = n + 1 where id = " + key + " and ck = " + json(1, 1);
            try
            {
                cluster.coordinator(1).execute(increment, ConsistencyLevel.ONE);
                Assert.fail("Expected node 2 to refuse the increment");
            }
            catch (Exception e)
            {
                Assert.assertTrue(e.getMessage(), e.getMessage().contains("REPLICA_BEHIND_SCHEMA from /127.0.0.2"));
            }
            cluster.filters().reset();
            ClusterUtils.waitForCMSToQuiesce(cluster, ClusterUtils.getCurrentEpoch(cluster.get(1)), true);
            cluster.coordinator(1).execute(increment, ConsistencyLevel.ONE);
            assertRows(cluster.coordinator(1).execute("select n from " + ks + ".c where id = " + key, ConsistencyLevel.ONE), row(1L));
        }
    }

    @Test
    public void testDivergentSchemasPaxosCommit() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("paxos_variant", "v2")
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

            // node 2 gets only the commit, refuses it, and gets it from the hint once it has caught up
            cluster.filters().verbs(Verb.PAXOS2_PREPARE_REQ.id, Verb.PAXOS2_PROPOSE_REQ.id).to(2).drop();
            long mark = cluster.get(2).logs().mark();
            assertRows(cluster.coordinator(1).execute("insert into " + KEYSPACE + ".x (id, ck, i) VALUES (1, " + json(1, 1) + ", 1) if not exists",
                                                      ConsistencyLevel.SERIAL, ConsistencyLevel.QUORUM),
                       row(true));
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .until(() -> !cluster.get(2).logs().grep(mark, "Replica was behind on the schema").getResult().isEmpty());
            cluster.filters().reset();
            ClusterUtils.clearEntryFilters(cluster.get(2));
            ClusterUtils.waitForCMSToQuiesce(cluster, ClusterUtils.getCurrentEpoch(cluster.get(1)), true);
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .untilAsserted(() -> assertRows(cluster.get(2).executeInternal("select id, i from " + KEYSPACE + ".x"), row(1, 1)));
        }
    }

    private static int keyOwnedBy(Cluster cluster, String keyspace, String table, String address)
    {
        for (int i = 0; ; i++)
        {
            String key = String.valueOf(i);
            List<String> replicas = cluster.get(1).callOnInstance(() -> StorageService.instance.getNaturalEndpointsWithPort(keyspace, table, key));
            if (replicas.size() == 1 && replicas.get(0).contains(address))
                return i;
        }
    }

    private String json(int i)
    {
        return String.format("system.from_json('{\"foo\":\"%d\"}')", i);
    }

    private String json(int i, int j)
    {
        return String.format("system.from_json('{\"foo\":\"%d\", \"bar\":\"%d\"}')", i, j);
    }
}
