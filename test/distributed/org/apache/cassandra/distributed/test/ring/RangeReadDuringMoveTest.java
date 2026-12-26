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

package org.apache.cassandra.distributed.test.ring;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.transformations.PrepareMove;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeCommit;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseCommits;
import static org.apache.cassandra.distributed.shared.ClusterUtils.waitForCMSToQuiesce;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class RangeReadDuringMoveTest extends TestBaseImpl
{
    // node 2 moves from the second token to NEW_TOKEN. Nodes 2, 3 and 4 keep the range up to NEW_TOKEN, and nodes 3, 4 and 5
    // have the rest of its old range
    private static final long[] TOKENS = { -4_000_000_000_000_000_000L, -2_000_000_000_000_000_000L, 0L, 2_000_000_000_000_000_000L, 4_000_000_000_000_000_000L };
    private static final long NEW_TOKEN = -3_000_000_000_000_000_000L;

    @Test
    public void testRangeReadsBeforeLastStep() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(5)
                                             .withTokenSupplier(node -> TOKENS[node - 1])
                                             .withTokenCount(1)
                                             .withConfig(config -> config.with(NETWORK, GOSSIP).set("hinted_handoff_enabled", false))
                                             .start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH read_repair = 'NONE'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX ON %s.t(v) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

            List<Integer> keys = keysBetween(TOKENS[0], NEW_TOKEN, 12);
            List<Integer> onAllReplicas = keys.subList(0, 10);
            write(cluster, ALL, onAllReplicas);
            write(cluster, QUORUM, keys.subList(10, 11), 3);
            write(cluster, QUORUM, keys.subList(11, 12), 4);

            IInvokableInstance cms = cluster.get(1);
            Callable<?> pending = pauseBeforeCommit(cms, e -> e instanceof PrepareMove.FinishMove);
            Future<?> move = cluster.get(2).asyncRunsOnInstance(() -> StorageService.instance.move(Long.toString(NEW_TOKEN))).call();
            try
            {
                pending.call();
                waitForCMSToQuiesce(cluster, cms);

                String oldRange = " token(k) > " + TOKENS[0] + " AND token(k) <= " + TOKENS[1];
                for (int coordinator = 1; coordinator <= cluster.size(); coordinator++)
                {
                    assertTrue(read(cluster, coordinator, ONE, "SELECT k FROM %s.t WHERE" + oldRange).containsAll(onAllReplicas));
                    assertEquals(keys, read(cluster, coordinator, QUORUM, "SELECT k FROM %s.t WHERE" + oldRange));
                    assertEquals(keys, read(cluster, coordinator, QUORUM, "SELECT k FROM %s.t"));
                    assertEquals(keys, read(cluster, coordinator, QUORUM, "SELECT k FROM %s.t WHERE v = 1"));
                }
            }
            finally
            {
                unpauseCommits(cms);
            }
            move.get();
        }
    }

    private static List<Integer> keysBetween(long left, long right, int count)
    {
        List<Integer> keys = new ArrayList<>(count);
        for (int k = 0; keys.size() < count; k++)
        {
            long token = Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k)).getLongValue();
            if (token > left && token <= right)
                keys.add(k);
        }
        return keys;
    }

    private static void write(Cluster cluster, ConsistencyLevel cl, List<Integer> keys, int... withoutNodes)
    {
        if (withoutNodes.length > 0)
            cluster.filters().verbs(Verb.MUTATION_REQ.id).to(withoutNodes).drop();
        for (int k : keys)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, 1)"), cl, k);
        cluster.filters().reset();
    }

    private static List<Integer> read(Cluster cluster, int coordinator, ConsistencyLevel cl, String query)
    {
        List<Integer> keys = new ArrayList<>();
        for (Object[] row : cluster.coordinator(coordinator).execute(withKeyspace(query), cl))
            keys.add((Integer) row[0]);
        Collections.sort(keys);
        return keys;
    }
}
