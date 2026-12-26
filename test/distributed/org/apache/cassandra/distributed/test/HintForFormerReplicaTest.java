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

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Test;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.metrics.StorageMetrics;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.transformations.PrepareMove;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeCommit;
import static org.apache.cassandra.distributed.shared.ClusterUtils.pauseBeforeEnacting;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseCommits;
import static org.apache.cassandra.distributed.shared.ClusterUtils.unpauseEnactment;
import static org.awaitility.Awaitility.await;

public class HintForFormerReplicaTest extends TestBaseImpl
{
    // node 5 moves to NEW_TOKEN and takes the range from the first token to NEW_TOKEN over from node 4
    private static final long[] TOKENS = { -4_000_000_000_000_000_000L, -2_000_000_000_000_000_000L, 0L, 2_000_000_000_000_000_000L, 4_000_000_000_000_000_000L };
    private static final long NEW_TOKEN = -3_000_000_000_000_000_000L;
    private static final int ROWS = 10;

    @Test
    public void testReplicaThatDoesNotKnowAboutTheMoveYet() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(5)
                                             .withTokenSupplier(node -> TOKENS[node - 1])
                                             .withTokenCount(1)
                                             .withConfig(config -> config.with(NETWORK, GOSSIP).set("progress_barrier_timeout", "20s"))
                                             .start(), 3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY) WITH read_repair = 'NONE'"));
            IInvokableInstance sender = cluster.get(1);
            IInvokableInstance formerReplica = cluster.get(4);

            IMessageFilters.Filter hints = cluster.filters().verbs(Verb.HINT_REQ.id).drop();
            IMessageFilters.Filter writes = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).to(4).drop();
            for (int k : keysBetween(TOKENS[0], NEW_TOKEN, ROWS))
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k) VALUES (?)"), ConsistencyLevel.QUORUM, k);
            await().atMost(1, MINUTES).until(() -> sender.callOnInstance(() -> StorageMetrics.totalHints.getCount()) >= ROWS);
            writes.off();

            Callable<Epoch> pending = pauseBeforeCommit(sender, e -> e instanceof PrepareMove.StartMove);
            Future<?> move = cluster.get(5).asyncRunsOnInstance(() -> StorageService.instance.move(Long.toString(NEW_TOKEN))).call();
            Callable<?> paused = pauseBeforeEnacting(formerReplica, pending.call().nextEpoch());
            unpauseCommits(sender);
            try
            {
                paused.call();
                move.get(5, MINUTES);

                Set<Long> received = ConcurrentHashMap.newKeySet();
                AtomicBoolean answered = new AtomicBoolean();
                cluster.filters().verbs(Verb.HINT_REQ.id).from(1).to(4).messagesMatching((from, to, message) -> {
                    received.add(message.idAsLong());
                    return false;
                }).drop();
                cluster.filters().verbs(Verb.HINT_RSP.id, Verb.FAILURE_RSP.id).from(4).to(1).messagesMatching((from, to, message) -> {
                    if (received.contains(message.idAsLong()))
                        answered.set(true);
                    return false;
                }).drop();
                hints.off();
                await().atMost(1, MINUTES).until(answered::get);
            }
            finally
            {
                unpauseEnactment(formerReplica);
            }
            await().atMost(2, MINUTES).until(() -> cluster.get(5).executeInternal(withKeyspace("SELECT * FROM %s.t")).length == ROWS);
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
}
