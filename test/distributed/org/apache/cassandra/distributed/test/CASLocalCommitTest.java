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

import java.util.concurrent.TimeUnit;

import org.junit.Assert;
import org.junit.Test;

import org.awaitility.Awaitility;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.LOCAL_QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class CASLocalCommitTest extends TestBaseImpl
{
    // a commit at a datacenter-local consistency fails as soon as the local datacenter can't reach it, not at its deadline
    @Test
    public void testLocalCommitFailsWhenLocalQuorumIsLost() throws Throwable
    {
        try (Cluster cluster = Cluster.build(4)
                                      .withDCs(2)
                                      .withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP)
                                                                  .set("paxos_variant", "v2")
                                                                  .set("write_request_timeout", "60s")
                                                                  .set("cas_contention_timeout", "10s"))
                                      .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 2, 'datacenter2': 2}");
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (k int, c int, v int, PRIMARY KEY (k, c))");

            InetAddressAndPort down = InetAddressAndPort.getByAddress(cluster.get(2).broadcastAddress());
            cluster.get(2).shutdown().get();
            Awaitility.waitAtMost(1, TimeUnit.MINUTES).until(() -> !cluster.get(1).callOnInstance(() -> FailureDetector.instance.isAlive(down)));

            // {2} is down, so the commit can't reach LOCAL_QUORUM (2) in datacenter1, while the consensus at SERIAL (3) can
            long start = System.nanoTime();
            assertThatThrownBy(() -> cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".tbl (k, c, v) VALUES (1, 1, 1) IF NOT EXISTS", SERIAL, LOCAL_QUORUM))
            .hasMessageContaining("of 2 required responses");
            Assert.assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(30));
        }
    }
}
