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
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import accord.local.durability.DurabilityService.SyncLocal;
import accord.local.durability.DurabilityService.SyncReadable;
import accord.local.durability.DurabilityService.SyncRemote;
import accord.primitives.Ranges;
import accord.primitives.TxnId;
import accord.topology.EpochReady;

import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.topology.AccordTopology;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.RESET_BOOTSTRAP_PROGRESS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_WRITE_SURVEY;
import static org.apache.cassandra.distributed.action.GossipHelper.withProperty;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

public class AccordResumeBootstrapTest extends TestBaseImpl
{
    private static final int KEYS = 20;

    @Test
    public void testRestartWhileBootstrappingGainedRanges() throws Throwable
    {
        TokenSupplier tokens = TokenSupplier.evenlyDistributedTokens(5);
        try (Cluster cluster = init(Cluster.build(5)
                                           .withTokenSupplier(tokens)
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("accord.catchup_on_start", "false")).start(), 3))
        {
            createAndPopulate(cluster);

            // node 4 gains a range when node 2 moves between nodes 4 and 5, but can't fetch its data
            List<Integer> gained = keysNotReplicatedBy(cluster.get(4));
            IMessageFilters.Filter fetch = cluster.filters().verbs(Verb.ACCORD_FETCH_DATA_REQ.id).from(4).drop();
            cluster.get(2).nodetoolResult("move", Long.toString(tokens.token(4) / 2 + tokens.token(5) / 2)).asserts().success();
            awaitMoveSeenByAccord(cluster);
            gained.removeAll(keysNotReplicatedBy(cluster.get(4)));
            assertFalse(gained.isEmpty());
            for (int k : gained)
                assertRows(readLocally(cluster.get(4), k));

            cluster.get(4).shutdown().get();
            fetch.off();
            cluster.get(4).startup();
            for (int k : gained)
                Awaitility.await().atMost(2, TimeUnit.MINUTES).untilAsserted(() -> assertRows(readLocally(cluster.get(4), k), row(k, 0)));
            syncAllReplicas(cluster.get(1), gained);
        }
    }

    @Test
    public void testRestartBeforeJoining() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                             .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                             .withConfig(c -> c.with(NETWORK, GOSSIP)).start(), 2))
        {
            createAndPopulate(cluster);

            // in write survey mode the node has bootstrapped, but does not join
            IInvokableInstance joining = cluster.bootstrap(cluster.newInstanceConfig().set("auto_bootstrap", true).set(Constants.KEY_DTEST_FULL_STARTUP, true));
            withProperty(TEST_WRITE_SURVEY, true, () -> joining.startup());
            assertState(joining, NodeState.BOOTSTRAPPING);

            joining.shutdown().get();
            withProperty(RESET_BOOTSTRAP_PROGRESS, false, () -> withProperty(TEST_WRITE_SURVEY, true, () -> joining.startup()));
            joining.nodetoolResult("join").asserts().success();
            assertState(joining, NodeState.JOINED);
        }
    }

    private static void createAndPopulate(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
        for (int k = 0; k < KEYS; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, 0)"), ConsistencyLevel.QUORUM, k);
    }

    private static List<Integer> keysNotReplicatedBy(IInvokableInstance instance)
    {
        String keyspace = KEYSPACE;
        return instance.callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            KeyspaceMetadata ks = metadata.schema.getKeyspaceMetadata(keyspace);
            List<Integer> keys = new ArrayList<>();
            for (int k = 0; k < KEYS; k++)
            {
                if (!metadata.placements().get(ks.params.replication).writes.forToken(token(k)).get().endpoints().contains(FBUtilities.getBroadcastAddressAndPort()))
                    keys.add(k);
            }
            return keys;
        });
    }

    private static Token token(int k)
    {
        return Murmur3Partitioner.instance.getToken(Int32Type.instance.decompose(k));
    }

    private static Object[][] readLocally(IInvokableInstance instance, int k)
    {
        return instance.executeInternal(withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?"), k);
    }

    // the move only waits until a quorum has seen it, which may not include node 4
    private static void awaitMoveSeenByAccord(Cluster cluster)
    {
        Epoch moved = ClusterUtils.getClusterMetadataVersion(cluster.get(2));
        ClusterUtils.waitForCMSToQuiesce(cluster, moved, true);
        long epoch = moved.getEpoch();
        cluster.get(4).runOnInstance(() -> AccordBootstrapTestBase.awaitEpoch(epoch, EpochReady::active));
    }

    private static void syncAllReplicas(IInvokableInstance instance, List<Integer> keys)
    {
        String keyspace = KEYSPACE;
        instance.runOnInstance(() -> {
            TableId tableId = Schema.instance.getTableMetadata(keyspace, "tbl").id;
            List<Range<Token>> tokens = new ArrayList<>();
            for (int k : keys)
            {
                Token token = token(k);
                tokens.add(new Range<>(token.decreaseSlightly(), token));
            }
            Ranges ranges = AccordTopology.toAccordRanges(tableId, tokens);
            TxnId min = TxnId.minForEpoch(AccordService.instance().topology().epoch());
            AccordService.toFuture(AccordService.instance().sync("test", min, ranges, null, null, SyncLocal.NoLocal, SyncRemote.All, SyncReadable.UnknownReadable, 2, TimeUnit.MINUTES))
                         .awaitThrowUncheckedOnInterrupt().rethrowIfFailed();
        });
    }

    private static void assertState(IInvokableInstance instance, NodeState state)
    {
        instance.runOnInstance(() -> {
            assertEquals(state, ClusterMetadata.current().myNodeState());
            assertEquals(SystemKeyspace.BootstrapState.COMPLETED, SystemKeyspace.getBootstrapState());
        });
    }
}
