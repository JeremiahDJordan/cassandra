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

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.utils.AssertionUtils;

import static org.apache.cassandra.Util.spinUntilSuccess;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The replication factor is lowered and raised again, so that ranges go back to nodes that lost them shortly before.
 */
@RequiresClusterMetadataService
public class AccordAlterReturnsRangesTest extends AccordDecommissionTestBase
{
    @Test
    public void testRaiseAtOnce() throws Throwable
    {
        try (Cluster cluster = start(3, 3))
        {
            alterReplicationFactor(cluster, 1);
            alterReplicationFactor(cluster, 3);
            assertReadsAndWrites(cluster, 1, 0);
        }
    }

    @Test
    public void testReplicaDown() throws Throwable
    {
        try (Cluster cluster = start(4, 3))
        {
            keepFromSyncing(cluster, 3);
            alterReplicationFactor(cluster, 2);
            cluster.get(3).shutdown(false).get(2, TimeUnit.MINUTES);
            awaitAlive(cluster.get(1), cluster.get(3), false);
            long epoch = epoch(cluster.get(1));
            assertThatThrownBy(() -> alterReplicationFactor(cluster, 3)).is(AssertionUtils.isInstanceof(InvalidRequestException.class))
                                                                         .hasMessageContaining("The replication is not changed")
                                                                         .hasMessageContaining(String.valueOf(cluster.get(3).broadcastAddress().getAddress()));
            assertThat(epoch(cluster.get(1))).isEqualTo(epoch);

            cluster.filters().reset();
            cluster.get(3).startup();
            awaitAlive(cluster.get(1), cluster.get(3), true);
            // it can take longer than one statement waits
            spinUntilSuccess(() -> alterReplicationFactor(cluster, 3), (int) WAIT_SECONDS);
            assertReadsAndWrites(cluster, 1, 0);
        }
    }

    private static void alterReplicationFactor(Cluster cluster, int rf)
    {
        // not schemaChange, which also asks nodes that are down
        cluster.coordinator(1).execute(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + rf + "}"), ConsistencyLevel.ONE);
    }
}
