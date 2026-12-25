/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.cassandra.locator;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.CassandraTestBase;
import org.apache.cassandra.CassandraTestBase.PrepareServerNoRegister;
import org.apache.cassandra.CassandraTestBase.UseMurmur3Partitioner;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.db.ConsistencyLevel.LOCAL_QUORUM;
import static org.apache.cassandra.db.ConsistencyLevel.ONE;
import static org.apache.cassandra.db.ConsistencyLevel.QUORUM;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The dynamic snitch only compares the replicas that a read can use.
 */
@PrepareServerNoRegister
@UseMurmur3Partitioner
public class ReadReplicaSortingTest extends CassandraTestBase
{
    private static final String KEYSPACE = "read_replica_sorting_test";
    private static final TableId TABLE_ID = TableId.generate();
    // owned by the second node, so the local node isn't the first of the natural replicas
    private static final Token TOKEN = new LongToken(20);

    private static List<InetAddressAndPort> dc1;
    private static List<InetAddressAndPort> dc2;

    private final NodeProximity proximity = DatabaseDescriptor.getNodeProximity();
    private final double badnessThreshold = DatabaseDescriptor.getDynamicBadnessThreshold();
    private DynamicEndpointSnitch snitch;

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        dc1 = ImmutableList.of(FBUtilities.getBroadcastAddressAndPort(), InetAddressAndPort.getByName("127.0.0.2"), InetAddressAndPort.getByName("127.0.0.3"));
        dc2 = ImmutableList.of(InetAddressAndPort.getByName("127.0.0.4"), InetAddressAndPort.getByName("127.0.0.5"), InetAddressAndPort.getByName("127.0.0.6"));
        for (int i = 0; i < 3; i++)
        {
            ClusterMetadataTestHelper.addEndpoint(dc1.get(i), new LongToken(20 * i), "datacenter1", "rack" + i);
            ClusterMetadataTestHelper.addEndpoint(dc2.get(i), new LongToken(20 * i + 10), "datacenter2", "rack" + i);
        }
        SchemaTestUtil.announceNewKeyspace(KeyspaceMetadata.create(KEYSPACE, KeyspaceParams.nts("datacenter1", 3, "datacenter2", 3)));
        StorageService.instance.unsafeInitialize();
    }

    @Before
    public void setUp()
    {
        Gossiper.instance.clearUnsafe();
        for (InetAddressAndPort endpoint : Iterables.concat(dc1, dc2))
            Gossiper.instance.initializeNodeUnsafe(endpoint, UUID.randomUUID(), 1);

        // the scores are only updated here
        int updateInterval = DatabaseDescriptor.getDynamicUpdateInterval();
        DatabaseDescriptor.setDynamicUpdateInterval(1000000);
        DatabaseDescriptor.setDynamicBadnessThreshold(1.0);
        snitch = new DynamicEndpointSnitch(new NetworkTopologyProximity(), KEYSPACE);
        DatabaseDescriptor.setDynamicUpdateInterval(updateInterval);
        DatabaseDescriptor.setNodeProximity(snitch);

        // The local replica is slower than the others, but within the threshold. The other datacenter has no timings.
        for (int i = 0; i < 10; i++)
        {
            snitch.receiveTiming(dc1.get(0), 3, TimeUnit.MILLISECONDS);
            snitch.receiveTiming(dc1.get(1), 2, TimeUnit.MILLISECONDS);
            snitch.receiveTiming(dc1.get(2), 2, TimeUnit.MILLISECONDS);
        }
        snitch.updateScores();
    }

    @After
    public void restoreSnitch()
    {
        snitch.close();
        DatabaseDescriptor.setNodeProximity(proximity);
        DatabaseDescriptor.setDynamicBadnessThreshold(badnessThreshold);
        IndexStatusManager.instance.peerIndexStatus.clear();
    }

    @Test
    public void testReplicasOfOtherDatacenter()
    {
        assertCandidates(dc1, null, LOCAL_QUORUM);

        // a read that can use the other datacenter goes to a replica without timings first, so that it gets timings
        assertTrue(dc2.contains(candidates(null, QUORUM).get(0)));
    }

    @Test
    public void testDeadReplicas()
    {
        dc2.forEach(endpoint -> Gossiper.instance.getEndpointStateForEndpoint(endpoint).markDead());
        assertCandidates(dc1, null, ONE);
    }

    @Test
    public void testReplicasWithoutQueryableIndex()
    {
        Index index = Mockito.mock(Index.class);
        Mockito.when(index.getIndexMetadata()).thenReturn(IndexMetadata.fromSchemaMetadata("idx", IndexMetadata.Kind.CUSTOM, null));
        Mockito.when(index.isQueryable(Mockito.any())).thenAnswer(invocation -> invocation.getArgument(0) != Index.Status.BUILD_FAILED);
        Index.QueryPlan indexQueryPlan = Mockito.mock(Index.QueryPlan.class);
        Mockito.when(indexQueryPlan.getIndexes()).thenReturn(ImmutableSet.of(index));

        dc1.forEach(endpoint -> setStatus(endpoint, Index.Status.BUILD_SUCCEEDED));
        dc2.forEach(endpoint -> setStatus(endpoint, Index.Status.BUILD_FAILED));
        assertCandidates(dc1, indexQueryPlan, ONE);

        // a replica whose index is queryable but not known to be built goes last
        setStatus(dc1.get(0), Index.Status.UNKNOWN);
        assertCandidates(ImmutableList.of(dc1.get(1), dc1.get(2), dc1.get(0)), indexQueryPlan, ONE);
    }

    private static void setStatus(InetAddressAndPort endpoint, Index.Status status)
    {
        Map<String, Index.Status> statuses = ImmutableMap.of(KEYSPACE + ".idx", status);
        IndexStatusManager.instance.peerIndexStatus.put(endpoint, statuses);
    }

    private static void assertCandidates(List<InetAddressAndPort> expected, Index.QueryPlan indexQueryPlan, ConsistencyLevel consistencyLevel)
    {
        assertEquals(expected, candidates(indexQueryPlan, consistencyLevel));

        Range<PartitionPosition> range = Range.makeRowRange(new LongToken(10), TOKEN);
        assertEquals(expected, ReplicaPlans.forRangeRead(Keyspace.open(KEYSPACE), TABLE_ID, indexQueryPlan, consistencyLevel, range, 1).readCandidates().endpointList());
    }

    private static List<InetAddressAndPort> candidates(Index.QueryPlan indexQueryPlan, ConsistencyLevel consistencyLevel)
    {
        return ReplicaPlans.forRead(Keyspace.open(KEYSPACE), TABLE_ID, TOKEN, indexQueryPlan, consistencyLevel, NeverSpeculativeRetryPolicy.INSTANCE, ReadCoordinator.DEFAULT).readCandidates().endpointList();
    }
}
