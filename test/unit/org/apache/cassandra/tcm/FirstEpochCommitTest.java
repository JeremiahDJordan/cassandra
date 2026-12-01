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
package org.apache.cassandra.tcm;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.metrics.TCMMetrics;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.log.Entry;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.migration.CMSInitializationRequest;
import org.apache.cassandra.tcm.migration.Election;
import org.apache.cassandra.tcm.ownership.UniformRangePlacement;
import org.apache.cassandra.tcm.transformations.CustomTransformation;
import org.apache.cassandra.tcm.transformations.cms.Initialize;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Commits on a log whose only entry is the first entry of the metadata service's initialization.
 */
public class FirstEpochCommitTest
{
    private Processor processor;

    @BeforeClass
    public static void setUpClass() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.cleanupAndLeaveDirs();
        CommitLog.instance.start();
    }

    @Before
    public void setUp()
    {
        LocalLog log = LocalLog.logSpec()
                               .sync()
                               .withInitialState(new ClusterMetadata(DatabaseDescriptor.getPartitioner()))
                               .withStorage(new AtomicLongBackedProcessor.InMemoryStorage())
                               .createLog();
        processor = new AtomicLongBackedProcessor(log);
        ClusterMetadataService cms = new ClusterMetadataService(new UniformRangePlacement(),
                                                                MetadataSnapshots.NO_OP,
                                                                log,
                                                                processor,
                                                                Commit.Replicator.NO_OP,
                                                                false);
        ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(cms);
        log.readyUnchecked();
        log.unsafeBootstrapForTesting(FBUtilities.getBroadcastAddressAndPort());
    }

    @After
    public void tearDown() throws Exception
    {
        initiator().set(null);
    }

    @Test
    public void testOnlyInitializationCommitsAtFirstEpochOfMigration() throws Exception
    {
        assertEquals(Epoch.FIRST, ClusterMetadata.current().epoch);
        // this node initializes the metadata service of its gossip mode cluster
        initiator().set(new CMSInitializationRequest.Initiator(FBUtilities.getBroadcastAddressAndPort(), UUID.randomUUID()));

        long start = System.nanoTime();
        String failure = ClusterMetadataService.instance().commit(new CustomTransformation(CustomTransformation.PokeInt.NAME, new CustomTransformation.PokeInt(1)),
                                                                  metadata -> null,
                                                                  (code, message) -> message);
        assertTrue(failure, failure.contains("while the metadata service is being initialized"));
        assertTrue(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) < 5);
        assertEquals(Epoch.FIRST, ClusterMetadata.current().epoch);
        // nor does a committer that knows no epoch get the first entry back
        Commit.Result result = processor.commit(new Entry.Id(1),
                                                new CustomTransformation(CustomTransformation.PokeInt.NAME, new CustomTransformation.PokeInt(1)),
                                                Epoch.EMPTY,
                                                Retry.untilElapsed(TimeUnit.SECONDS.toNanos(5), TCMMetrics.instance.commitRetries));
        assertTrue(result.isFailure());
        assertTrue(result.logState().isEmpty());

        NodeAddresses addresses = NodeAddresses.current();
        ClusterMetadata initial = ClusterMetadata.current().forceInitializedState(addresses.broadcastAddress.hashCode(),
                                                                                  addresses,
                                                                                  NodeVersion.CURRENT,
                                                                                  new Location("dc1", "rack1"));
        ClusterMetadataService.instance().commit(new Initialize(initial));
        assertEquals(Epoch.FIRST.nextEpoch(), ClusterMetadata.current().epoch);
    }

    @Test
    public void testCommitAtFirstEpochOutsideMigration()
    {
        // as a log bootstrapped without a migration from gossip mode, by tests and tools
        ClusterMetadataService.instance().commit(new CustomTransformation(CustomTransformation.PokeInt.NAME, new CustomTransformation.PokeInt(1)));
        assertEquals(Epoch.FIRST.nextEpoch(), ClusterMetadata.current().epoch);
    }

    @SuppressWarnings("unchecked")
    private static AtomicReference<CMSInitializationRequest.Initiator> initiator() throws Exception
    {
        Field field = Election.class.getDeclaredField("initiator");
        field.setAccessible(true);
        return (AtomicReference<CMSInitializationRequest.Initiator>) field.get(Election.instance);
    }
}
