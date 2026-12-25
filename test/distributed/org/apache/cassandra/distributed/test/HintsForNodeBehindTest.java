/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.cassandra.distributed.test;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.HINT_DISPATCH_INTERVAL_MS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.OutboundConnections.LARGE_MESSAGE_THRESHOLD;
import static org.apache.cassandra.net.Verb.FAILURE_RSP;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_ACK;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_ACK2;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_SYN;
import static org.apache.cassandra.net.Verb.HINT_REQ;
import static org.apache.cassandra.net.Verb.MUTATION_REQ;
import static org.apache.cassandra.net.Verb.TCM_REPLICATION;
import static org.junit.Assert.assertTrue;

/**
 * A node that gets a hint before it has caught up with the schema change that the hint was written after refuses it, catches up
 * and applies it later.
 */
public class HintsForNodeBehindTest extends TestBaseImpl
{
    @Test
    public void testTableCreated() throws Throwable
    {
        test("CREATE TABLE " + KEYSPACE + ".created (k int PRIMARY KEY, v int)",
             "INSERT INTO " + KEYSPACE + ".created (k, v) VALUES (1, 1)",
             "SELECT v FROM " + KEYSPACE + ".created WHERE k = 1",
             1);
    }

    @Test
    public void testTypeAltered() throws Throwable
    {
        test("ALTER TYPE " + KEYSPACE + ".t ADD b int",
             "INSERT INTO " + KEYSPACE + ".altered (k, v) VALUES (1, {a: 1, b: 1})",
             "SELECT v.b FROM " + KEYSPACE + ".altered WHERE k = 1",
             1);
    }

    @Test
    public void testLargeHint() throws Throwable
    {
        String value = "a".repeat(LARGE_MESSAGE_THRESHOLD);
        test("CREATE TABLE " + KEYSPACE + ".large (k int PRIMARY KEY, v text)",
             "INSERT INTO " + KEYSPACE + ".large (k, v) VALUES (1, '" + value + "')",
             "SELECT v FROM " + KEYSPACE + ".large WHERE k = 1",
             value);
    }

    private void test(String schemaChange, String insert, String select, Object expected) throws Throwable
    {
        try (WithProperties ignored = new WithProperties().set(HINT_DISPATCH_INTERVAL_MS, 1000);
             Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("write_request_timeout", "1s")
                                                             .set("hints_flush_period", "1s"))
                                           .start()))
        {
            cluster.schemaChange("CREATE TYPE " + KEYSPACE + ".t (a int)");
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".altered (k int PRIMARY KEY, v frozen<t>)");

            // node2 misses the write, and only the hint for it tells node2 that it is behind
            cluster.filters().outbound().verbs(MUTATION_REQ.id, TCM_REPLICATION.id, GOSSIP_DIGEST_SYN.id, GOSSIP_DIGEST_ACK.id, GOSSIP_DIGEST_ACK2.id).to(2).drop();
            Set<Long> hints = ConcurrentHashMap.newKeySet();
            cluster.filters().outbound().verbs(HINT_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
                hints.add(message.idAsLong());
                return false;
            }).drop();
            AtomicBoolean refused = new AtomicBoolean();
            cluster.filters().outbound().verbs(FAILURE_RSP.id).from(2).to(1).messagesMatching((from, to, message) -> {
                if (hints.contains(message.idAsLong()))
                    refused.set(true);
                return false;
            }).drop();

            cluster.coordinator(1).execute(schemaChange, ConsistencyLevel.ONE);
            cluster.coordinator(1).execute(insert, ConsistencyLevel.ONE);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).pollInterval(1, TimeUnit.SECONDS).ignoreExceptions()
                      .untilAsserted(() -> assertRows(cluster.get(2).executeInternal(select), row(expected)));
            assertTrue(refused.get());
        }
    }
}
