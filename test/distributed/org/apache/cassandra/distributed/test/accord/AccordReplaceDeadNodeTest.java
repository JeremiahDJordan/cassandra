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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.accord.AccordOperations;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.AccordMarkHardRemoved;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.Util.spinUntilSuccess;
import static org.apache.cassandra.Util.spinUntilTrue;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.ACCORD_ACCEPT_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_ACCEPT_RSP;
import static org.apache.cassandra.net.Verb.ACCORD_PRE_ACCEPT_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_PRE_ACCEPT_RSP;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RequiresClusterMetadataService
public class AccordReplaceDeadNodeTest extends TestBaseImpl
{
    private static final int KEYS = 24;
    // the first keys are written by many transactions at a time, the others by one
    private static final int CONTENDED_KEYS = 4;
    private static final int CONTENDED_WRITES = 20;

    @Test
    public void testReplicationFactor2() throws Throwable
    {
        try (Cluster cluster = start("5s*attempts,attempts=20"))
        {
            List<Integer> keys = keysOf(cluster, 2);
            for (int k : keys)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v, s) VALUES (?, 0, {})"), ConsistencyLevel.QUORUM, k);

            // the other replicas only vote, they don't learn the outcome
            for (Verb verb : Verb.values())
            {
                if (!verb.name().startsWith("ACCORD_"))
                    continue;
                if (verb != ACCORD_PRE_ACCEPT_REQ && verb != ACCORD_ACCEPT_REQ)
                    cluster.filters().verbs(verb.id).from(2).to(1, 3, 4).drop();
                if (verb != ACCORD_PRE_ACCEPT_RSP && verb != ACCORD_ACCEPT_RSP)
                    cluster.filters().verbs(verb.id).from(1, 3, 4).to(2).drop();
            }
            Map<Integer, Set<Integer>> acknowledged = write(cluster.get(2), keys);

            String id = nodeId(cluster.get(2));
            cluster.get(1).nodetoolResult("accord", "mark_hard_removed", id).asserts().failure().errorContains("it is up");
            ClusterUtils.stopAbrupt(cluster, cluster.get(2));
            cluster.filters().reset();
            awaitDown(cluster.get(1));
            cluster.get(1).nodetoolResult("accord", "mark_hard_removed", id).asserts().failure().errorContains("not being replaced or removed");

            int unknown = 0;
            for (Map.Entry<Integer, Set<Integer>> e : acknowledged.entrySet())
            {
                Set<Integer> found = new HashSet<>();
                for (int node : new int[]{ 1, 3 })
                    found.addAll(elements(cluster.get(node).executeInternal(withKeyspace("SELECT v, s FROM %s.tbl WHERE k = ?"), e.getKey())));
                for (int i : e.getValue())
                    unknown += found.contains(i) ? 0 : 1;
            }
            assertThat(unknown).describedAs("Acknowledged writes that only the dead node has").isPositive();

            CompletableFuture<Void> replacement = CompletableFuture.runAsync(() -> ClusterUtils.replaceHostAndStart(cluster, cluster.get(2)));
            awaitNeedsReplacedNode(cluster, id);
            assertThat(replacement).isNotDone();
            cluster.get(1).nodetoolResult("accord", "mark_hard_removed", id).asserts().success().stdoutContains("cannot be undone");
            cluster.get(1).nodetoolResult("accord", "mark_hard_removed", id).asserts().failure().errorContains("it already is");
            replacement.get(10, TimeUnit.MINUTES);

            for (int node : new int[]{ 1, 3, 4, 5 })
            {
                for (Map.Entry<Integer, Set<Integer>> e : acknowledged.entrySet())
                {
                    Object[][] rows = cluster.coordinator(node).execute(withKeyspace("SELECT v, s FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, e.getKey());
                    assertThat(elements(rows)).containsAll(e.getValue());
                    // each transaction was applied once
                    assertThat(rows[0][0]).isEqualTo(elements(rows).size());
                }
            }
        }
    }

    @Test
    public void testReplacedNodeIsStillRunning() throws Throwable
    {
        try (Cluster cluster = start("5s*attempts,attempts=20"))
        {
            List<Integer> keys = keysOf(cluster, 2);
            for (int k : keys)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v, s) VALUES (?, 0, {})"), ConsistencyLevel.QUORUM, k);

            String id = nodeId(cluster.get(2));
            cluster.filters().allVerbs().from(2).to(1, 3, 4, 5).drop();
            cluster.filters().allVerbs().from(1, 3, 4, 5).to(2).drop();
            awaitDown(cluster.get(1));
            CompletableFuture<Void> replacement = CompletableFuture.runAsync(() -> ClusterUtils.replaceHostAndStart(cluster, cluster.get(2)));
            awaitNeedsReplacedNode(cluster, id);
            cluster.get(1).nodetoolResult("accord", "mark_hard_removed", id).asserts().success();
            replacement.get(10, TimeUnit.MINUTES);

            // the replaced node learns that it is not a member any more
            cluster.filters().reset();
            long epoch = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
            cluster.get(2).runOnInstance(() -> spinUntilTrue(() -> ClusterMetadata.current().epoch.getEpoch() >= epoch, 60));
            assertThat(write(cluster.get(2), keys)).allSatisfy((k, elements) -> assertThat(elements).isEmpty());
            for (int k : keys)
                assertRows(cluster.coordinator(5).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k), row(k, 0));
        }
    }

    @Test
    public void testAbortedReplacement() throws Throwable
    {
        try (Cluster cluster = start("1s,attempts=1"))
        {
            for (int k = 0; k < KEYS; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, 0)"), ConsistencyLevel.QUORUM, k);

            String id = nodeId(cluster.get(2));
            ClusterUtils.stopUnchecked(cluster.get(2));
            awaitDown(cluster.get(1));
            IInvokableInstance failed = ClusterUtils.replaceHostAndStart(cluster, cluster.get(2));
            assertThat(failed.logs().grep("no quorum without the replaced node " + id + ' ').getResult()).isNotEmpty();
            cluster.get(1).nodetoolResult("accord", "mark_hard_removed", id).asserts().success();

            String failedId = nodeId(failed);
            ClusterUtils.stopUnchecked(failed);
            String address = failed.config().broadcastAddress().getAddress().getHostAddress();
            cluster.get(1).runOnInstance(() -> spinUntilTrue(() -> Gossiper.instance.getLiveMembers().stream().noneMatch(e -> e.getHostAddress(false).equals(address)), 60));
            // the epochs of the replacement count the aborted node as a replica, and both nodes are a quorum of the three
            cluster.get(1).nodetoolResult("abortbootstrap", "--node", failedId).asserts().failure().errorContains("has been aborted").errorContains("--accept-data-loss");
            spinUntilSuccess(() -> cluster.get(1).nodetoolResult("accord", "mark_hard_removed", failedId).asserts().failure().errorContains("--accept-data-loss"), 60);
            // also if the node that sends the mark has not seen the other one
            assertThatThrownBy(() -> cluster.get(3).runOnInstance(() -> ClusterMetadataService.instance().commit(new AccordMarkHardRemoved(Collections.singleton(NodeId.fromString(failedId)), false))))
                .hasMessageContaining("--accept-data-loss");
            cluster.get(1).nodetoolResult("accord", "mark_hard_removed", "--accept-data-loss", failedId).asserts().success();

            // that is no reason to refuse a mark for other ranges
            String otherId = nodeId(cluster.get(4));
            cluster.get(1).runOnInstance(() -> spinUntilTrue(() -> AccordOperations.checkReplicasRemain(ClusterMetadata.current(), Collections.singleton(NodeId.fromString(otherId)), false) == null, 60));

            // the replaced node owns its ranges again, but its votes don't count any more
            assertThatThrownBy(() -> cluster.get(2).startup()).hasStackTraceContaining("mark_hard_removed and can't start again");
            ClusterUtils.stopUnchecked(cluster.get(2));
            awaitDown(cluster.get(1));

            ClusterUtils.replaceHostAndStart(cluster, cluster.get(2));
            for (int k = 0; k < KEYS; k++)
                assertRows(cluster.coordinator(6).execute(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k), row(k, 0));
        }
    }

    private static Cluster start(String retryJoinBootstrap) throws Throwable
    {
        TokenSupplier tokens = TokenSupplier.evenlyDistributedTokens(4, 1);
        Cluster cluster = init(Cluster.build(4)
                                      .withTokenSupplier((TokenSupplier) node -> tokens.tokens(node > 4 ? 2 : node))
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("accord.retry_join_bootstrap", retryJoinBootstrap)
                                                        .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                      .start(), 2);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int, s set<int>) WITH transactional_mode='full'"));
        return cluster;
    }

    private static List<Integer> keysOf(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(() -> {
            List<Integer> keys = new ArrayList<>();
            for (int k = 0; keys.size() < KEYS; k++)
            {
                if (StorageService.instance.getNaturalReplicasForToken(KEYSPACE, "tbl", Integer.toString(k)).endpoints().contains(FBUtilities.getBroadcastAddressAndPort()))
                    keys.add(k);
            }
            return keys;
        });
    }

    /**
     * @return the elements added by the transactions that were acknowledged, by key
     */
    private static Map<Integer, Set<Integer>> write(IInvokableInstance coordinator, List<Integer> keys) throws InterruptedException
    {
        Map<Integer, List<Future<?>>> writes = new HashMap<>();
        for (int i = 0; i < CONTENDED_WRITES; i++)
        {
            for (int k : i == 0 ? keys : keys.subList(0, CONTENDED_KEYS))
            {
                String txn = withKeyspace("BEGIN TRANSACTION\n" +
                                          "  UPDATE %s.tbl SET v += 1, s += {" + i + "} WHERE k = " + k + ";\n" +
                                          "COMMIT TRANSACTION");
                writes.computeIfAbsent(k, ignore -> new ArrayList<>()).add(coordinator.coordinator().asyncExecuteWithResult(txn, ConsistencyLevel.QUORUM));
            }
        }

        Map<Integer, Set<Integer>> acknowledged = new HashMap<>();
        for (Map.Entry<Integer, List<Future<?>>> e : writes.entrySet())
        {
            Set<Integer> elements = new HashSet<>();
            for (int i = 0; i < e.getValue().size(); i++)
            {
                try
                {
                    e.getValue().get(i).get();
                    elements.add(i);
                }
                catch (ExecutionException ignore)
                {
                    // contended writes can fail
                }
            }
            acknowledged.put(e.getKey(), elements);
        }
        return acknowledged;
    }

    private static Set<Integer> elements(Object[][] rows)
    {
        return rows.length == 0 || rows[0][1] == null ? Collections.emptySet() : (Set<Integer>) rows[0][1];
    }

    private static String nodeId(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> Integer.toString(ClusterMetadata.current().myNodeId().id()));
    }

    private static void awaitNeedsReplacedNode(Cluster cluster, String id)
    {
        spinUntilTrue(() -> cluster.size() == 5 && !cluster.get(5).logs().grep("no quorum without the replaced node " + id + ' ').getResult().isEmpty(), 180);
    }

    private static void awaitDown(IInvokableInstance instance)
    {
        instance.runOnInstance(() -> spinUntilTrue(() -> Gossiper.instance.getUnreachableMembers().size() == 1, 60));
    }
}
