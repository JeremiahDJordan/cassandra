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

package org.apache.cassandra.locator;

import com.google.common.base.Predicates;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.apache.cassandra.utils.FBUtilities;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;

import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.apache.cassandra.db.ConsistencyLevel.LOCAL_ONE;
import static org.apache.cassandra.db.ConsistencyLevel.LOCAL_QUORUM;
import static org.apache.cassandra.db.ConsistencyLevel.ONE;
import static org.apache.cassandra.db.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.locator.Replica.fullReplica;
import static org.apache.cassandra.locator.ReplicaUtils.*;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RunWith(BMUnitRunner.class)
public class ReplicaPlansTest
{

    static
    {
        DatabaseDescriptor.daemonInitialization();
    }

    static class Snitch extends AbstractNetworkTopologySnitch
    {
        final Set<InetAddressAndPort> dc1;
        Snitch(Set<InetAddressAndPort> dc1)
        {
            this.dc1 = dc1;
        }
        @Override
        public String getRack(InetAddressAndPort endpoint)
        {
            return dc1.contains(endpoint) ? "R1" : "R2";
        }

        @Override
        public String getDatacenter(InetAddressAndPort endpoint)
        {
            return dc1.contains(endpoint) ? "DC1" : "DC2";
        }
    }

    private static Keyspace ks(Set<InetAddressAndPort> dc1, Map<String, String> replication)
    {
        replication = ImmutableMap.<String, String>builder().putAll(replication).put("class", "NetworkTopologyStrategy").build();
        Keyspace keyspace = Keyspace.mockKS(KeyspaceMetadata.create("blah", KeyspaceParams.create(false, replication)));
        Snitch snitch = new Snitch(dc1);
        DatabaseDescriptor.setEndpointSnitch(snitch);
        keyspace.getReplicationStrategy().snitch = snitch;
        return keyspace;
    }

    private static Replica full(InetAddressAndPort ep) { return fullReplica(ep, R1); }



    @Test
    public void testWriteEachQuorum()
    {
        IEndpointSnitch stash = DatabaseDescriptor.getEndpointSnitch();
        final Token token = tk(1L);
        try
        {
            {
                // all full natural
                Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3", "DC2", "3"));
                EndpointsForToken natural = EndpointsForToken.of(token, full(EP1), full(EP2), full(EP3), full(EP4), full(EP5), full(EP6));
                EndpointsForToken pending = EndpointsForToken.empty(token);
                ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(ks, ConsistencyLevel.EACH_QUORUM, natural, pending, Predicates.alwaysTrue(), ReplicaPlans.writeNormal);
                assertEquals(natural, plan.liveAndDown);
                assertEquals(natural, plan.live);
                assertEquals(natural, plan.contacts());
            }
            {
                // all natural and up, one transient in each DC
                Keyspace ks = ks(ImmutableSet.of(EP1, EP2, EP3), ImmutableMap.of("DC1", "3", "DC2", "3"));
                EndpointsForToken natural = EndpointsForToken.of(token, full(EP1), full(EP2), trans(EP3), full(EP4), full(EP5), trans(EP6));
                EndpointsForToken pending = EndpointsForToken.empty(token);
                ReplicaPlan.ForWrite plan = ReplicaPlans.forWrite(ks, ConsistencyLevel.EACH_QUORUM, natural, pending, Predicates.alwaysTrue(), ReplicaPlans.writeNormal);
                assertEquals(natural, plan.liveAndDown);
                assertEquals(natural, plan.live);
                EndpointsForToken expectContacts = EndpointsForToken.of(token, full(EP1), full(EP2), full(EP4), full(EP5));
                assertEquals(expectContacts, plan.contacts());
            }
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(stash);
        }

        {
            // test simple

        }
    }

    @Test
    @BMRule(name = "FailureDetector sees all nodes as live",
            targetClass = "FailureDetector",
            targetMethod = "isAlive",
            action = "return true;")
    public void testReadSortsOnlyUsableReplicas() throws UnknownHostException
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        List<InetAddressAndPort> dc1 = ImmutableList.of(self, InetAddressAndPort.getByName("127.0.0.2"), InetAddressAndPort.getByName("127.0.0.3"));
        List<InetAddressAndPort> dc2 = ImmutableList.of(InetAddressAndPort.getByName("127.0.0.4"), InetAddressAndPort.getByName("127.0.0.5"), InetAddressAndPort.getByName("127.0.0.6"));
        String localDc = DatabaseDescriptor.getLocalDataCenter();
        IEndpointSnitch subsnitch = new AbstractNetworkTopologySnitch()
        {
            public String getRack(InetAddressAndPort endpoint)
            {
                return "rack" + endpoint.addressBytes[3];
            }

            public String getDatacenter(InetAddressAndPort endpoint)
            {
                return dc1.contains(endpoint) ? localDc : "datacenter2";
            }
        };
        IEndpointSnitch savedSnitch = DatabaseDescriptor.getEndpointSnitch();
        double savedBadnessThreshold = DatabaseDescriptor.getDynamicBadnessThreshold();
        DatabaseDescriptor.setDynamicBadnessThreshold(1.0);
        StorageService.instance.unsafeInitialize();
        // scores are only updated by the test
        int updateInterval = DatabaseDescriptor.getDynamicUpdateInterval();
        DatabaseDescriptor.setDynamicUpdateInterval(1000000);
        DynamicEndpointSnitch dsnitch = new DynamicEndpointSnitch(subsnitch, "testReadSortsOnlyUsableReplicas");
        DatabaseDescriptor.setDynamicUpdateInterval(updateInterval);
        DatabaseDescriptor.setEndpointSnitch(dsnitch);
        // the token metadata takes each node's datacenter from the snitch
        TokenMetadata tokenMetadata = StorageService.instance.getTokenMetadata();
        tokenMetadata.clearUnsafe();
        try
        {
            for (int i = 0; i < 3; i++)
            {
                tokenMetadata.updateNormalToken(new Murmur3Partitioner.LongToken(20 * i), dc1.get(i));
                tokenMetadata.updateNormalToken(new Murmur3Partitioner.LongToken(20 * i + 10), dc2.get(i));
            }
            Keyspace keyspace = Keyspace.mockKS(KeyspaceMetadata.create("sorted", KeyspaceParams.nts(localDc, 3, "datacenter2", 3)));
            // the local replica is slower than the others but within the threshold; the other datacenter has no timings
            for (int i = 0; i < 10; i++)
            {
                dsnitch.receiveTiming(dc1.get(0), 3, TimeUnit.MILLISECONDS);
                dsnitch.receiveTiming(dc1.get(1), 2, TimeUnit.MILLISECONDS);
                dsnitch.receiveTiming(dc1.get(2), 2, TimeUnit.MILLISECONDS);
            }
            dsnitch.updateScores();
            Token token = new Murmur3Partitioner.LongToken(0);

            // local reads keep the subsnitch order, which puts the local replica first
            Assert.assertEquals(self, ReplicaPlans.forRead(keyspace, token, null, LOCAL_ONE, NeverSpeculativeRetryPolicy.INSTANCE).contacts().get(0).endpoint());
            Range<PartitionPosition> range = Range.makeRowRange(new Murmur3Partitioner.LongToken(-10), token);
            Assert.assertEquals(self, ReplicaPlans.forRangeRead(keyspace, null, LOCAL_QUORUM, range, 1).contacts().get(0).endpoint());

            // a read that can use the other datacenter puts a replica without timings first, so that it gets timed
            Assert.assertTrue(dc2.contains(ReplicaPlans.forRead(keyspace, token, null, QUORUM, NeverSpeculativeRetryPolicy.INSTANCE).contacts().get(0).endpoint()));

            // the other datacenter's indexes are not queryable, so an indexed read compares only the local replicas
            Index index = Mockito.mock(Index.class);
            Mockito.when(index.getIndexMetadata()).thenReturn(IndexMetadata.fromSchemaMetadata("idx", IndexMetadata.Kind.CUSTOM, null));
            Mockito.when(index.isQueryable(Mockito.any())).thenAnswer(invocation -> invocation.getArgument(0) != Index.Status.BUILD_FAILED);
            Index.QueryPlan indexQueryPlan = Mockito.mock(Index.QueryPlan.class);
            Mockito.when(indexQueryPlan.getIndexes()).thenReturn(ImmutableSet.of(index));
            dc1.forEach(endpoint -> IndexStatusManager.instance.peerIndexStatus.put(endpoint, ImmutableMap.of("sorted.idx", Index.Status.BUILD_SUCCEEDED)));
            dc2.forEach(endpoint -> IndexStatusManager.instance.peerIndexStatus.put(endpoint, ImmutableMap.of("sorted.idx", Index.Status.BUILD_FAILED)));
            Assert.assertEquals(dc1, ReplicaPlans.forRead(keyspace, token, indexQueryPlan, ONE, NeverSpeculativeRetryPolicy.INSTANCE).readCandidates().endpointList());
            Assert.assertEquals(dc1, ReplicaPlans.forRangeRead(keyspace, indexQueryPlan, ONE, range, 1).readCandidates().endpointList());

            // live replicas whose indexes are not queryable fail a read they keep short of its consistency level
            assertThatThrownBy(() -> ReplicaPlans.forRead(keyspace, token, indexQueryPlan, QUORUM, NeverSpeculativeRetryPolicy.INSTANCE)).isInstanceOf(ReadFailureException.class);

            // replicas whose index is queryable but not built go last
            IndexStatusManager.instance.peerIndexStatus.put(self, ImmutableMap.of("sorted.idx", Index.Status.UNKNOWN));
            Assert.assertEquals(ImmutableList.of(dc1.get(1), dc1.get(2), self),
                                ReplicaPlans.forRead(keyspace, token, indexQueryPlan, ONE, NeverSpeculativeRetryPolicy.INSTANCE).readCandidates().endpointList());
            Assert.assertEquals(ImmutableList.of(dc1.get(1), dc1.get(2), self),
                                ReplicaPlans.forRangeRead(keyspace, indexQueryPlan, ONE, range, 1).readCandidates().endpointList());

            // the order follows the status the filter read, even if the index finishes building before the sort
            Mockito.when(index.isQueryable(Index.Status.UNKNOWN)).thenAnswer(invocation -> {
                IndexStatusManager.instance.peerIndexStatus.put(self, ImmutableMap.of("sorted.idx", Index.Status.BUILD_SUCCEEDED));
                return true;
            });
            Assert.assertEquals(ImmutableList.of(dc1.get(1), dc1.get(2), self),
                                ReplicaPlans.forRead(keyspace, token, indexQueryPlan, ONE, NeverSpeculativeRetryPolicy.INSTANCE).readCandidates().endpointList());
            IndexStatusManager.instance.peerIndexStatus.put(self, ImmutableMap.of("sorted.idx", Index.Status.UNKNOWN));
            Assert.assertEquals(ImmutableList.of(dc1.get(1), dc1.get(2), self),
                                ReplicaPlans.forRangeRead(keyspace, indexQueryPlan, ONE, range, 1).readCandidates().endpointList());
        }
        finally
        {
            IndexStatusManager.instance.peerIndexStatus.clear();
            dsnitch.close();
            DatabaseDescriptor.setEndpointSnitch(savedSnitch);
            DatabaseDescriptor.setDynamicBadnessThreshold(savedBadnessThreshold);
            tokenMetadata.clearUnsafe();
        }
    }
}
