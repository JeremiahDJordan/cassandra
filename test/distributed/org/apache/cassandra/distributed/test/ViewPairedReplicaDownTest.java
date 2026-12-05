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

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstance;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.service.StorageService;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;

public class ViewPairedReplicaDownTest extends TestBaseImpl
{
    @Test
    public void testBaseWriteWithPairedViewReplicaDown() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP).set("enable_materialized_views", true))
                                           .start(), 1))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %<s.t WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)"));

            // the base row is on node 1 and its view row on node 2
            int k = keyOwnedBy(cluster.get(1));
            int v = keyOwnedBy(cluster.get(2));

            cluster.get(2).shutdown().get();
            awaitRingStatus(cluster.get(1), cluster.get(2), "Down");
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ONE, k, v);

            cluster.get(2).startup();
            awaitRingStatus(cluster.get(1), cluster.get(2), "Up");
            await().atMost(1, MINUTES)
                   .untilAsserted(() -> assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.mv WHERE v = ?"), ONE, v),
                                                   row(k)));
        }
    }

    private static int keyOwnedBy(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> {
            int key = 0;
            while (StorageService.instance.getNaturalReplicasForToken(KEYSPACE, "t", String.valueOf(key)).selfIfPresent() == null)
                key++;
            return key;
        });
    }

    private static void awaitRingStatus(IInstance instance, IInstance expectedInRing, String status)
    {
        String address = expectedInRing.config().broadcastAddress().getAddress().getHostAddress();
        await().atMost(1, MINUTES)
               .until(() -> ClusterUtils.ring(instance).stream().anyMatch(d -> d.getAddress().equals(address) && d.getStatus().equals(status)));
    }
}
