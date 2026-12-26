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

import java.util.concurrent.TimeUnit;

import com.google.common.collect.Iterables;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Transactions that read a row with a client timestamp ahead of the servers' clock
 */
@RequiresClusterMetadataService
public class AccordClientTimestampAheadTest extends TestBaseImpl
{
    @Test
    public void testFull() throws Throwable
    {
        test("full");
    }

    @Test
    public void testMixedReads() throws Throwable
    {
        test("mixed_reads");
    }

    private static void test(String mode) throws Throwable
    {
        try (Cluster cluster = createCluster(3))
        {
            create(cluster, mode);
            int k = 0;
            for (long secondsAhead : new long[]{ 3, TimeUnit.DAYS.toSeconds(1) })
            {
                for (int coordinator = 1; coordinator <= 3; coordinator++)
                {
                    insertAhead(cluster, ++k, secondsAhead);
                    assertRows(conditionalUpdate(cluster, coordinator, k, 5), row(true));
                    cluster.coordinator(coordinator).execute(withKeyspace("UPDATE %s.tbl SET x = 1 WHERE k = ?"), ConsistencyLevel.QUORUM, k);
                    assertRows(read(cluster, k), row(k, 7, 5, 1));
                }
            }
        }
    }

    /**
     * The coordinator doesn't get the data that it needs to finish its transaction, so that another node has to recover it
     */
    @Test
    public void testRecovery() throws Throwable
    {
        try (Cluster cluster = createCluster(4))
        {
            create(cluster, "full");
            int k = keyNotOnNode4();
            insertAhead(cluster, k, TimeUnit.DAYS.toSeconds(1));

            IMessageFilters.Filter filter = cluster.filters().verbs(Verb.ACCORD_READ_RSP.id).to(4).drop();
            assertThatThrownBy(() -> conditionalUpdate(cluster, 4, k, 5)).isInstanceOf(Exception.class);
            filter.off();
            cluster.filters().allVerbs().from(4).drop();
            cluster.filters().allVerbs().to(4).drop();

            assertRows(read(cluster, k), row(k, 7, 5, null));
        }
    }

    private static Cluster createCluster(int nodes) throws Throwable
    {
        return init(Cluster.build(nodes)
                           .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(nodes))
                           .withConfig(c -> c.with(NETWORK, GOSSIP).set("read_request_timeout", "20s")).start(), 3);
    }

    private static void create(Cluster cluster, String mode)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int, w int, x int) WITH transactional_mode='" + mode + '\''));
    }

    private static void insertAhead(Cluster cluster, int k, long seconds)
    {
        long timestamp = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()) + TimeUnit.SECONDS.toMicros(seconds);
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, 7) USING TIMESTAMP ?"), ConsistencyLevel.QUORUM, k, timestamp);
    }

    // its replicas are nodes 1 to 3
    private static int keyNotOnNode4()
    {
        long token = Long.parseLong(Iterables.getOnlyElement(TokenSupplier.evenlyDistributedTokens(4).tokens(1)));
        int k = 0;
        while (Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k)).getLongValue() >= token)
            k++;
        return k;
    }

    private static Object[][] conditionalUpdate(Cluster cluster, int coordinator, int k, int w)
    {
        return cluster.coordinator(coordinator).execute(withKeyspace("UPDATE %s.tbl SET w = ? WHERE k = ? IF v = 7"), ConsistencyLevel.QUORUM, w, k);
    }

    private static Object[][] read(Cluster cluster, int k)
    {
        return cluster.coordinator(1).execute(withKeyspace("SELECT k, v, w, x FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k);
    }
}
