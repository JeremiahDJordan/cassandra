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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

@RequiresClusterMetadataService
public class AccordRestartTogetherTest extends TestBaseImpl
{
    @Test
    public void testNodesAnswerEachOtherWhileTheyStart() throws Throwable
    {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        // the catch-up can wait for long if all nodes start together
        try (Cluster cluster = init(Cluster.build(2)
                                           .withoutVNodes()
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("accord.catchup_on_start", false))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));

            long[] marks = new long[3];
            for (int i = 1; i <= 2; i++)
                marks[i] = cluster.get(i).logs().mark();
            for (IInvokableInstance node : cluster)
                ClusterUtils.stopUnchecked(node);

            List<CompletableFuture<Void>> starts = new ArrayList<>();
            for (IInvokableInstance node : cluster)
                starts.add(CompletableFuture.runAsync(node::startup, executor));
            for (CompletableFuture<Void> start : starts)
                start.get(5, TimeUnit.MINUTES);

            for (int i = 1; i <= 2; i++)
            {
                assertThat(cluster.get(i).logs().grep(marks[i], "Failed to fetch epochs").getResult()).isEmpty();
                assertThat(cluster.get(i).logs().grep(marks[i], "Fetched topologies").getResult()).isNotEmpty();
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }
}
