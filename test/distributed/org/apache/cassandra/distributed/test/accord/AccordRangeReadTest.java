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

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordRangeReadTest extends TestBaseImpl
{
    private static final int ROWS = 50;

    @Test
    public void testScansWithoutEphemeralReads() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(5)
                                             .withoutVNodes()
                                             .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                         .set("accord.ephemeral_reads", false))
                                             .start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY) WITH transactional_mode = 'full'"));
            List<Integer> expected = new ArrayList<>(ROWS);
            for (int k = 0; k < ROWS; k++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k) VALUES (?)"), ConsistencyLevel.QUORUM, k);
                expected.add(k);
            }

            for (int i = 0; i < 6; i++)
            {
                for (int coordinator = 1; coordinator <= cluster.size(); coordinator++)
                {
                    List<Integer> keys = new ArrayList<>(ROWS);
                    for (Object[] row : cluster.coordinator(coordinator).execute(withKeyspace("SELECT k FROM %s.t"), ConsistencyLevel.QUORUM))
                        keys.add((Integer) row[0]);
                    Collections.sort(keys);
                    assertEquals(expected, keys);
                }
            }
        }
    }

    @Test
    public void testLimitDoesNotWaitForWriteInLaterRange() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withoutVNodes()
                                             .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                         .set("accord.recover_txn", "120s"))
                                             .start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY) WITH transactional_mode = 'full'"));
            List<Integer> keys = keysByToken(ROWS);
            int first = keys.get(0), last = keys.get(ROWS - 1);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k) VALUES (?)"), ConsistencyLevel.QUORUM, first);

            // the other nodes have seen this write, but don't learn its outcome
            CountDownLatch seen = new CountDownLatch(1);
            cluster.filters().outbound().from(3).messagesMatching((from, to, message) -> {
                if (message.verb() == Verb.ACCORD_PRE_ACCEPT_REQ.id)
                    return false;
                if (message.verb() == Verb.ACCORD_ACCEPT_REQ.id || message.verb() == Verb.ACCORD_STABLE_THEN_READ_REQ.id || message.verb() == Verb.ACCORD_COMMIT_REQ.id || message.verb() == Verb.ACCORD_APPLY_REQ.id)
                    seen.countDown();
                return true;
            }).drop();
            cluster.coordinator(3).asyncExecuteWithResult(withKeyspace("INSERT INTO %s.t (k) VALUES (?)"), ConsistencyLevel.QUORUM, last);
            assertTrue(seen.await(1, TimeUnit.MINUTES));

            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.t LIMIT 1"), ConsistencyLevel.QUORUM), row(first));
        }
    }

    @Test
    public void testIndexQueryWithLimitReadsOneRange() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withTokenCount(8)
                                             .withConfig(config -> config.with(NETWORK, GOSSIP))
                                             .start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t (v) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            // the first range of the ring has a match
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, 0)"), ConsistencyLevel.QUORUM, keysByToken(1000).get(0));

            AtomicInteger transactions = new AtomicInteger();
            cluster.filters().outbound().from(1).to(2).verbs(Verb.ACCORD_GET_EPHMRL_READ_DEPS_REQ.id).messagesMatching((from, to, message) -> {
                transactions.incrementAndGet();
                return false;
            }).drop();
            assertEquals(1, cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.t WHERE v = 0 LIMIT 1"), ConsistencyLevel.QUORUM).length);
            assertEquals(1, transactions.get());
        }
    }

    @Test
    public void testEmptyRangesAfterMostRowsAreReadTogether() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withTokenCount(8)
                                             .withConfig(config -> config.with(NETWORK, GOSSIP))
                                             .start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY) WITH transactional_mode = 'full'"));
            for (int k : keysByToken(1000).subList(0, 10))
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k) VALUES (?)"), ConsistencyLevel.QUORUM, k);

            assertEquals(10, cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.t LIMIT 11"), ConsistencyLevel.QUORUM).length);
            // 24 tokens are 25 ranges, which are read as 1, 2, 4, 8 and the rest
            long batches = cluster.get(1).callOnInstance(() -> ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics.roundTrips.getSnapshot().getMax());
            assertTrue(batches + " batches", batches <= 6);
        }
    }

    private static List<Integer> keysByToken(int count)
    {
        List<Integer> keys = new ArrayList<>(count);
        for (int k = 0; k < count; k++)
            keys.add(k);
        keys.sort(Comparator.comparing(k -> Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k))));
        return keys;
    }
}
