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

import java.util.Arrays;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.consensus.TransactionalMode;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

@RequiresClusterMetadataService
public class AccordListTest extends TestBaseImpl
{
    private static final String SELECT = withKeyspace("SELECT l FROM %s.tbl WHERE k = 0");

    // only node 1 has the write that it has coordinated, and node 2 executes the transaction again
    @Test
    public void testPrependIsRecovered() throws Throwable
    {
        try (Cluster cluster = createCluster())
        {
            AtomicBoolean isolated = new AtomicBoolean();
            IMessageFilters.Filter from = cluster.filters().outbound().allVerbs().from(1).messagesMatching((sender, to, message) -> {
                if (message.verb() == Verb.ACCORD_APPLY_REQ.id || message.verb() == Verb.ACCORD_APPLY_AND_WAIT_REQ.id)
                    isolated.set(true);
                return isolated.get();
            }).drop();
            cluster.coordinator(1).execute(withKeyspace("BEGIN TRANSACTION UPDATE %s.tbl SET l = [1, 2] + l WHERE k = 0; COMMIT TRANSACTION"), ConsistencyLevel.QUORUM);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).untilTrue(isolated);
            Awaitility.await()
                      .atMost(1, TimeUnit.MINUTES)
                      .ignoreExceptions()
                      .untilAsserted(() -> assertRows(cluster.coordinator(2).execute(SELECT, ConsistencyLevel.SERIAL), row(Arrays.asList(1, 2))));
            from.off();

            cluster.get(1).nodetoolResult("repair", "-full", KEYSPACE).asserts().success();
            assertRows(cluster.coordinator(2).execute(SELECT, ConsistencyLevel.SERIAL), row(Arrays.asList(1, 2)));
        }
    }

    @Test
    public void testConditionalBatch() throws Throwable
    {
        try (Cluster cluster = createCluster())
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v, l) VALUES (0, 0, [5])"), ConsistencyLevel.QUORUM);
            assertRows(cluster.coordinator(1).execute(withKeyspace("BEGIN BATCH\n" +
                                                                   "  UPDATE %s.tbl SET l = l + [6, 7] WHERE k = 0 IF v = 0;\n" +
                                                                   "  UPDATE %<s.tbl SET l = l + [8] WHERE k = 0;\n" +
                                                                   "  UPDATE %<s.tbl SET l = [3, 4] + l WHERE k = 0;\n" +
                                                                   "  UPDATE %<s.tbl SET l = [2] + l WHERE k = 0;\n" +
                                                                   "APPLY BATCH"), ConsistencyLevel.QUORUM), row(true));
            assertRows(cluster.coordinator(1).execute(SELECT, ConsistencyLevel.SERIAL), row(Arrays.asList(2, 3, 4, 5, 6, 7, 8)));

            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.tbl SET l = [1] + l WHERE k = 0 IF v = 0"), ConsistencyLevel.QUORUM);
            assertRows(cluster.coordinator(1).execute(SELECT, ConsistencyLevel.SERIAL), row(Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8)));
        }
    }

    @Test
    public void testConditionalBatchWithTimestamps() throws Throwable
    {
        try (Cluster cluster = createCluster())
        {
            testConditionalBatchWithTimestamp(cluster, 1, 1);
            // nanoseconds
            testConditionalBatchWithTimestamp(cluster, 2, 1800000000000000000L);
        }
    }

    private static void testConditionalBatchWithTimestamp(Cluster cluster, int key, long timestamp)
    {
        cluster.coordinator(1).execute(withKeyspace("UPDATE %s.tbl SET v = 0, l = l + [3] WHERE k = " + key), ConsistencyLevel.QUORUM);
        for (int i = 0; i < 2; i++)
        {
            assertRows(cluster.coordinator(1).execute(withKeyspace("BEGIN BATCH\n" +
                                                                   "  UPDATE %s.tbl SET v = " + (i + 1) + " WHERE k = " + key + " IF v = " + i + ";\n" +
                                                                   "  UPDATE %<s.tbl USING TIMESTAMP " + timestamp + " SET l = [" + (2 - i) + "] + l WHERE k = " + key + ";\n" +
                                                                   "  UPDATE %<s.tbl USING TIMESTAMP " + timestamp + " SET l = l + [" + (4 + i) + "] WHERE k = " + key + ";\n" +
                                                                   "APPLY BATCH"), ConsistencyLevel.QUORUM), row(true));
        }
        assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT l FROM %s.tbl WHERE k = " + key), ConsistencyLevel.SERIAL), row(Arrays.asList(1, 2, 3, 4, 5)));
    }

    private static Cluster createCluster() throws Throwable
    {
        Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)).start());
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int, l list<int>) WITH " + TransactionalMode.full.asCqlParam()));
        return cluster;
    }
}
