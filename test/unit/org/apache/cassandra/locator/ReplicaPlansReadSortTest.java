/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.locator;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;

import org.apache.cassandra.CassandraTestBase;
import org.apache.cassandra.CassandraTestBase.PrepareServerNoRegister;
import org.apache.cassandra.CassandraTestBase.UseMurmur3Partitioner;
import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.db.ConsistencyLevel.LOCAL_ONE;
import static org.apache.cassandra.db.ConsistencyLevel.LOCAL_QUORUM;
import static org.apache.cassandra.db.ConsistencyLevel.ONE;
import static org.apache.cassandra.db.ConsistencyLevel.QUORUM;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
@BMRule(name = "FailureDetector sees all nodes as live",
        targetClass = "FailureDetector",
        targetMethod = "isAlive",
        action = "return true;")
@PrepareServerNoRegister
@UseMurmur3Partitioner
public class ReplicaPlansReadSortTest extends CassandraTestBase
{
    private static final String DC1 = SimpleLocationProvider.LOCATION.datacenter;
    private static final String DC2 = "datacenter2";
    private static final String KEYSPACE = "read_sort_ks";
    private static final String TABLE = "tbl";
    private static final Token TOKEN = new Murmur3Partitioner.LongToken(0);

    private static final List<InetAddressAndPort> dc1 = new ArrayList<>();
    private static final List<InetAddressAndPort> dc2 = new ArrayList<>();

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        dc1.add(FBUtilities.getBroadcastAddressAndPort());
        for (int i = 2; i <= 3; i++)
            dc1.add(InetAddressAndPort.getByName("127.1.0." + i));
        for (int i = 4; i <= 6; i++)
            dc2.add(InetAddressAndPort.getByName("127.1.0." + i));
        for (int i = 0; i < 3; i++)
        {
            ClusterMetadataTestHelper.addEndpoint(dc1.get(i), new Murmur3Partitioner.LongToken(20 * i), DC1, "rack" + i);
            ClusterMetadataTestHelper.addEndpoint(dc2.get(i), new Murmur3Partitioner.LongToken(20 * i + 10), DC2, "rack" + i);
        }
        SchemaTestUtil.announceNewKeyspace(KeyspaceMetadata.create(KEYSPACE,
                                                                   KeyspaceParams.nts(DC1, 3, DC2, 3),
                                                                   Tables.of(SchemaLoader.standardCFMD(KEYSPACE, TABLE).build())));
        // the dynamic snitch computes scores once the node is initialized
        StorageService.instance.unsafeInitialize();
    }

    @Test
    public void testReadSortsOnlyUsableReplicas()
    {
        NodeProximity proximity = DatabaseDescriptor.getNodeProximity();
        double badnessThreshold = DatabaseDescriptor.getDynamicBadnessThreshold();
        int updateInterval = DatabaseDescriptor.getDynamicUpdateInterval();
        DatabaseDescriptor.setDynamicBadnessThreshold(1.0);
        // scores are only updated by the test
        DatabaseDescriptor.setDynamicUpdateInterval(1000000);
        DynamicEndpointSnitch dsnitch = new DynamicEndpointSnitch(new NetworkTopologyProximity(), "testReadSortsOnlyUsableReplicas");
        DatabaseDescriptor.setDynamicUpdateInterval(updateInterval);
        DatabaseDescriptor.setNodeProximity(dsnitch);
        try
        {
            // the local replica is slower than the others but within the threshold; the other datacenter has no timings
            for (int i = 0; i < 10; i++)
            {
                dsnitch.receiveTiming(dc1.get(0), 3, TimeUnit.MILLISECONDS);
                dsnitch.receiveTiming(dc1.get(1), 2, TimeUnit.MILLISECONDS);
                dsnitch.receiveTiming(dc1.get(2), 2, TimeUnit.MILLISECONDS);
            }
            dsnitch.updateScores();
            Keyspace keyspace = Keyspace.open(KEYSPACE);
            TableId table = keyspace.getColumnFamilyStore(TABLE).metadata.id;

            // local reads keep the subsnitch order, which puts the local replica first
            ReplicaPlan.ForTokenRead read = ReplicaPlans.forRead(keyspace, table, TOKEN, null, LOCAL_ONE, NeverSpeculativeRetryPolicy.INSTANCE, ReadCoordinator.DEFAULT);
            assertEquals(dc1.get(0), read.contacts().get(0).endpoint());
            Range<PartitionPosition> range = new Range<>(new Murmur3Partitioner.LongToken(-10).maxKeyBound(), TOKEN.maxKeyBound());
            ReplicaPlan.ForRangeRead rangeRead = ReplicaPlans.forRangeRead(keyspace, table, null, LOCAL_QUORUM, range, 1);
            assertEquals(dc1.get(0), rangeRead.contacts().get(0).endpoint());

            // a read that can use the other datacenter puts a replica without timings first, so that it gets timed
            read = ReplicaPlans.forRead(keyspace, table, TOKEN, null, QUORUM, NeverSpeculativeRetryPolicy.INSTANCE, ReadCoordinator.DEFAULT);
            assertTrue(dc2.contains(read.contacts().get(0).endpoint()));

            // the other datacenter's indexes are not queryable, so an indexed read compares only the local replicas
            Index index = Mockito.mock(Index.class);
            Mockito.when(index.getIndexMetadata()).thenReturn(IndexMetadata.fromSchemaMetadata("idx", IndexMetadata.Kind.CUSTOM, null));
            Mockito.when(index.isQueryable(Mockito.any())).thenAnswer(invocation -> invocation.getArgument(0) != Index.Status.BUILD_FAILED);
            Index.QueryPlan indexQueryPlan = Mockito.mock(Index.QueryPlan.class);
            Mockito.when(indexQueryPlan.getIndexes()).thenReturn(ImmutableSet.of(index));
            dc1.forEach(endpoint -> IndexStatusManager.instance.peerIndexStatus.put(endpoint, ImmutableMap.of(KEYSPACE + ".idx", Index.Status.BUILD_SUCCEEDED)));
            dc2.forEach(endpoint -> IndexStatusManager.instance.peerIndexStatus.put(endpoint, ImmutableMap.of(KEYSPACE + ".idx", Index.Status.BUILD_FAILED)));
            read = ReplicaPlans.forRead(keyspace, table, TOKEN, indexQueryPlan, ONE, NeverSpeculativeRetryPolicy.INSTANCE, ReadCoordinator.DEFAULT);
            assertEquals(dc1, read.readCandidates().endpointList());
            rangeRead = ReplicaPlans.forRangeRead(keyspace, table, indexQueryPlan, ONE, range, 1);
            assertEquals(dc1, rangeRead.readCandidates().endpointList());

            // live replicas whose indexes are not queryable fail a read they keep short of its consistency level
            assertThatThrownBy(() -> ReplicaPlans.forRead(keyspace, table, TOKEN, indexQueryPlan, QUORUM, NeverSpeculativeRetryPolicy.INSTANCE, ReadCoordinator.DEFAULT))
                .isInstanceOf(ReadFailureException.class);

            // replicas whose index is queryable but not built go last
            IndexStatusManager.instance.peerIndexStatus.put(dc1.get(0), ImmutableMap.of(KEYSPACE + ".idx", Index.Status.UNKNOWN));
            read = ReplicaPlans.forRead(keyspace, table, TOKEN, indexQueryPlan, ONE, NeverSpeculativeRetryPolicy.INSTANCE, ReadCoordinator.DEFAULT);
            assertEquals(ImmutableList.of(dc1.get(1), dc1.get(2), dc1.get(0)), read.readCandidates().endpointList());
            rangeRead = ReplicaPlans.forRangeRead(keyspace, table, indexQueryPlan, ONE, range, 1);
            assertEquals(ImmutableList.of(dc1.get(1), dc1.get(2), dc1.get(0)), rangeRead.readCandidates().endpointList());

            // the order follows the status the filter read, even if the index finishes building before the sort
            Mockito.when(index.isQueryable(Index.Status.UNKNOWN)).thenAnswer(invocation -> {
                IndexStatusManager.instance.peerIndexStatus.put(dc1.get(0), ImmutableMap.of(KEYSPACE + ".idx", Index.Status.BUILD_SUCCEEDED));
                return true;
            });
            read = ReplicaPlans.forRead(keyspace, table, TOKEN, indexQueryPlan, ONE, NeverSpeculativeRetryPolicy.INSTANCE, ReadCoordinator.DEFAULT);
            assertEquals(ImmutableList.of(dc1.get(1), dc1.get(2), dc1.get(0)), read.readCandidates().endpointList());
            IndexStatusManager.instance.peerIndexStatus.put(dc1.get(0), ImmutableMap.of(KEYSPACE + ".idx", Index.Status.UNKNOWN));
            rangeRead = ReplicaPlans.forRangeRead(keyspace, table, indexQueryPlan, ONE, range, 1);
            assertEquals(ImmutableList.of(dc1.get(1), dc1.get(2), dc1.get(0)), rangeRead.readCandidates().endpointList());
        }
        finally
        {
            IndexStatusManager.instance.peerIndexStatus.clear();
            dsnitch.close();
            DatabaseDescriptor.setNodeProximity(proximity);
            DatabaseDescriptor.setDynamicBadnessThreshold(badnessThreshold);
        }
    }
}
