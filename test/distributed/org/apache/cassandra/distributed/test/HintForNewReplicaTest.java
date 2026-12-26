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

import java.util.concurrent.Callable;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.metrics.HintsServiceMetrics;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.Verb;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.getNextEpoch;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeEnacting;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseEnactment;
import static org.awaitility.Awaitility.await;

@RequiresClusterMetadataService
public class HintForNewReplicaTest extends TestBaseImpl
{
    private static final int ROWS = 20;

    @Test
    public void testReplicaThatDoesNotKnowItIsOneYet() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(2)
                                        .withConfig(config -> config.with(NETWORK, GOSSIP))
                                        .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY)"));
            IInvokableInstance sender = cluster.get(1);
            IInvokableInstance receiver = cluster.get(2);

            Callable<?> paused = pauseBeforeEnacting(receiver, getNextEpoch(sender));
            try
            {
                sender.schemaChangeInternal(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
                paused.call();

                cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(2).drop();
                for (int i = 0; i < ROWS; i++)
                    cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k) VALUES (?)"), ConsistencyLevel.ONE, i);
                await().atMost(1, MINUTES).until(() -> sender.callOnInstance(() -> StorageMetrics.totalHints.getCount()) == ROWS);
                await().atMost(1, MINUTES).until(() -> sender.callOnInstance(() -> HintsServiceMetrics.hintsFailed.getCount() > 0 ||
                                                                                   HintsServiceMetrics.hintsSucceeded.getCount() == ROWS));
            }
            finally
            {
                unpauseEnactment(receiver);
            }
            await().atMost(2, MINUTES).until(() -> receiver.executeInternal(withKeyspace("SELECT * FROM %s.t")).length == ROWS);
            await().atMost(1, MINUTES).until(() -> sender.callOnInstance(() -> HintsServiceMetrics.hintsFileSize.getValue()) == 0);
        }
    }
}
