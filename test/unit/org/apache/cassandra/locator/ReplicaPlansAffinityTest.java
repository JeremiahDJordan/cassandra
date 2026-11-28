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

import java.util.HashMap;
import java.util.Map;
import java.util.function.Predicate;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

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
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.db.ConsistencyLevel.ANY;
import static org.apache.cassandra.db.ConsistencyLevel.ONE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Replica plans for a keyspace keep only the replicas that {@link NodeProximity} gives affinity to the keyspace, for
 * reads and for writes.
 */
@RunWith(BMUnitRunner.class)
@BMRule(name = "FailureDetector sees all nodes as live",
        targetClass = "FailureDetector",
        targetMethod = "isAlive",
        action = "return true;")
@PrepareServerNoRegister
@UseMurmur3Partitioner
public class ReplicaPlansAffinityTest extends CassandraTestBase
{
    private static final String DC = "datacenter1";
    private static final String KEYSPACE1 = "affinity_ks1";
    private static final String KEYSPACE2 = "affinity_ks2";
    private static final String TABLE = "tbl";
    private static final Token TOKEN = new Murmur3Partitioner.LongToken(0);

    private static final Map<InetAddressAndPort, String> readAffinity = new HashMap<>();
    private static final Map<InetAddressAndPort, String> writeAffinity = new HashMap<>();

    @BeforeClass
    public static void setUpClass() throws Throwable
    {
        for (int i = 0; i < 6; i++)
        {
            InetAddressAndPort endpoint = InetAddressAndPort.getByName("127.1.0." + (255 - i));
            ClusterMetadataTestHelper.addEndpoint(endpoint, new Murmur3Partitioner.LongToken(i), DC, "rack1");
            readAffinity.put(endpoint, i % 2 == 0 ? KEYSPACE1 : KEYSPACE2);
            writeAffinity.put(endpoint, i % 2 == 0 ? KEYSPACE2 : KEYSPACE1);
        }
        ClusterMetadataTestHelper.register(FBUtilities.getBroadcastAddressAndPort(), SimpleLocationProvider.LOCATION);

        for (String keyspace : new String[]{ KEYSPACE1, KEYSPACE2 })
            SchemaTestUtil.announceNewKeyspace(KeyspaceMetadata.create(keyspace,
                                                                       KeyspaceParams.nts(DC, 3),
                                                                       Tables.of(SchemaLoader.standardCFMD(keyspace, TABLE).build())));
    }

    @Test
    public void testFilterByAffinity()
    {
        NodeProximity proximity = DatabaseDescriptor.getNodeProximity();
        DatabaseDescriptor.setNodeProximity(new KeyspaceAffinityProximity());
        try
        {
            for (String keyspaceName : new String[]{ KEYSPACE1, KEYSPACE2 })
            {
                Keyspace keyspace = Keyspace.open(keyspaceName);
                TableId table = keyspace.getColumnFamilyStore(TABLE).metadata.id;

                ReplicaPlan.ForTokenRead read = ReplicaPlans.forRead(keyspace, table, TOKEN, null, ONE, NeverSpeculativeRetryPolicy.INSTANCE, ReadCoordinator.DEFAULT);
                assertAffinity(readAffinity, keyspaceName, read.readCandidates());

                Range<PartitionPosition> range = new Range<>(new Murmur3Partitioner.LongToken(-1).maxKeyBound(), TOKEN.maxKeyBound());
                ReplicaPlan.ForRangeRead rangeRead = ReplicaPlans.forRangeRead(keyspace, table, null, ONE, range, 1);
                assertAffinity(readAffinity, keyspaceName, rangeRead.readCandidates());

                ReplicaPlan.ForWrite write = ReplicaPlans.forWrite(keyspace, ANY, TOKEN, ReplicaPlans.writeNormal);
                assertAffinity(writeAffinity, keyspaceName, write.live());
            }
        }
        finally
        {
            DatabaseDescriptor.setNodeProximity(proximity);
        }
    }

    private static void assertAffinity(Map<InetAddressAndPort, String> affinity, String keyspace, ReplicaCollection<?> replicas)
    {
        assertFalse(replicas.isEmpty());
        for (Replica replica : replicas)
            assertEquals(replica.toString(), keyspace, affinity.get(replica.endpoint()));
    }

    private static class KeyspaceAffinityProximity extends NoOpProximity
    {
        @Override
        public Predicate<Replica> filterByAffinityForReads(String keyspace)
        {
            return replica -> keyspace.equals(readAffinity.get(replica.endpoint()));
        }

        @Override
        public Predicate<InetAddressAndPort> filterByAffinityForWrites(String keyspace)
        {
            return endpoint -> keyspace.equals(writeAffinity.get(endpoint));
        }
    }
}
