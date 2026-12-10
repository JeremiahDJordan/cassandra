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
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.SpeculativeRetryInflationTest.SlowReplica;
import org.apache.cassandra.service.StorageProxy;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Replica 3 answers every read 300 ms late, and node 1 coordinates QUORUM reads eight at a time, without speculative
 * retries or the dynamic snitch. The snitch puts replica 3 second for about a third of the keys; with
 * read_replica_load_balancing_enabled replica 2 takes its place while replica 3 has a few reads in flight, and replica 3
 * gets reads again once it answers in time.
 */
public class ReplicaLoadBalancingTest extends TestBaseImpl
{
    @Test
    public void testReadsLeaveSlowReplica() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.set("dynamic_snitch", false))
                                           .withInstanceInitializer(SlowReplica::install)
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.kv (k int PRIMARY KEY, v int) WITH speculative_retry = 'NONE'"));
            for (int k = 0; k < 100; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.kv (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k);
            cluster.get(3).runOnInstance(() -> SlowReplica.allLateMs = 300);

            int off = readsOnReplica3(cluster);
            assertThat(off).as("reads on replica 3").isGreaterThanOrEqualTo(80);

            cluster.get(1).runOnInstance(() -> StorageProxy.instance.setReadReplicaLoadBalancingEnabled(true));
            int on = readsOnReplica3(cluster);
            assertThat(on).as("reads on replica 3, %s without the setting", off).isLessThan(off / 2);
            cluster.get(1).runOnInstance(() -> assertThat(StorageProxy.instance.getReplicaReadsOutstanding().values()).containsOnly(0L));

            cluster.get(3).runOnInstance(() -> SlowReplica.allLateMs = 0);
            assertThat(readsOnReplica3(cluster)).as("reads on replica 3 once it isn't slow, %s while it was", on).isGreaterThan(Math.max(on, off / 4));
        }
    }

    private static int readsOnReplica3(Cluster cluster) throws Exception
    {
        return SpeculativeRetryInflationTest.readsOnReplica3(cluster, 8, 400);
    }
}
