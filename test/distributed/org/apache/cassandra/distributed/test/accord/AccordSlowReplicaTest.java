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
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordSlowReplicaTest extends TestBaseImpl
{
    @Test
    public void testContendedWritesWithReplicaNotAnsweringAccept() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(NETWORK, GOSSIP)
                                                                       // shorter than accord.expire_txn, when an unanswered request fails
                                                                       .set("write_request_timeout", "4s")).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (0, 0)"), ConsistencyLevel.QUORUM);

            AtomicInteger dropped = new AtomicInteger();
            cluster.filters().verbs(Verb.ACCORD_ACCEPT_REQ.id).to(3).messagesMatching((from, to, message) -> {
                dropped.incrementAndGet();
                return true;
            }).drop();

            ExecutorService executor = Executors.newFixedThreadPool(20);
            try
            {
                List<Future<?>> writes = new ArrayList<>();
                for (int i = 0; i < 100; i++)
                {
                    int node = 1 + i % 2;
                    int v = i;
                    writes.add(executor.submit(() -> cluster.coordinator(node).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (0, ?)"), ConsistencyLevel.QUORUM, v)));
                }
                for (Future<?> write : writes)
                    write.get();
            }
            finally
            {
                executor.shutdown();
                executor.awaitTermination(1, TimeUnit.MINUTES);
            }
            assertTrue(dropped.get() > 0);
        }
    }
}
