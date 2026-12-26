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

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.AssertionUtils;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordReadyEpochTest extends TestBaseImpl
{
    private static final String INSERT = withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)");
    private static final String SELECT = withKeyspace("SELECT v FROM %s.tbl WHERE k = ?");

    /**
     * Nodes 1 and 2 have an acknowledged write that node 3, the third replica, hasn't. The replication factor is raised
     * while Accord can't bring the write to the other nodes. These must not decide without nodes 1 and 2, also after a
     * schema change that has nothing to do with it.
     */
    @Test
    public void testSchemaChangeWhileReplicasAreNotReady() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(5)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("read_request_timeout", "5s")
                                                             .set("accord.topology_watermark_interval", "1s"))
                                           .start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            int k = keyOfNodes1To3(cluster);
            cluster.coordinator(1).execute(INSERT, ConsistencyLevel.ALL, k, 1);
            assertRows(cluster.coordinator(3).execute(SELECT, ConsistencyLevel.SERIAL, k), row(1));

            cluster.filters().outbound().allVerbs().from(1, 2).to(3, 4, 5).messagesMatching((from, to, message) -> isAccord(message.verb())).drop();
            cluster.filters().outbound().allVerbs().from(3, 4, 5).to(1, 2).messagesMatching((from, to, message) -> isAccord(message.verb())).drop();
            cluster.coordinator(1).execute(INSERT, ConsistencyLevel.QUORUM, k, 2);

            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 5}"));
            assertNotOutdated(cluster, k);

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.other (k int PRIMARY KEY)"));
            // the nodes exchange once per second which epochs are ready
            Thread.sleep(15000);
            assertNotOutdated(cluster, k);
        }
    }

    private static void assertNotOutdated(Cluster cluster, int k)
    {
        try
        {
            assertRows(cluster.coordinator(3).execute(SELECT, ConsistencyLevel.SERIAL, k), row(2));
        }
        catch (RuntimeException e)
        {
            assertTrue(e.toString(), AssertionUtils.isInstanceof(RequestExecutionException.class).matches(e));
        }
    }

    private static int keyOfNodes1To3(Cluster cluster)
    {
        for (int k = 0; ; k++)
        {
            boolean replicas = true;
            for (int node = 1; node <= 5; node++)
                replicas &= isReplica(cluster, node, k) == node <= 3;
            if (replicas)
                return k;
        }
    }

    private static boolean isReplica(Cluster cluster, int node, int k)
    {
        return cluster.get(node).callOnInstance(() -> StorageService.instance.getNaturalReplicasForToken(KEYSPACE, Int32Type.instance.decompose(k))
                                                                                                          .endpoints().contains(FBUtilities.getBroadcastAddressAndPort()));
    }

    private static boolean isAccord(int verb)
    {
        return Verb.fromId(verb).name().startsWith("ACCORD_");
    }
}
