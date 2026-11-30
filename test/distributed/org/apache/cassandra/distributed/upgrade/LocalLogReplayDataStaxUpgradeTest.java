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
package org.apache.cassandra.distributed.upgrade;

import java.io.IOException;
import java.io.UncheckedIOException;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;

import static org.apache.cassandra.config.CassandraRelevantProperties.DISCARD_INCOMPLETE_CMS_INITIALIZATION;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * Starts of a node of this release next to a DataStax 5.0 node, from the dtest jar in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}, whose commit log replay restores part of a local metadata log, and
 * the recovery each refusal names.
 */
public class LocalLogReplayDataStaxUpgradeTest extends DataStaxUpgradeTestBase
{
    @Test
    public void testLogEntryRestoredByReplayStopsStart() throws Throwable
    {
        try (UpgradeableCluster cluster = StartupAdmissionDataStaxUpgradeTest.start(builder(2, dataStax50Version(), StartupAdmissionDataStaxUpgradeTest::config)))
        {
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            IUpgradeableInstance node = cluster.get(1);
            // the first entry of an initialization, in the commit log only
            insertPreInitialize(node, "127.0.0.1");
            node.shutdown().get();
            // the local log looks empty before the replay
            assertStartupRefused(node, "holds an incomplete initialization of the cluster metadata service", "abortinitialization --initiator",
                                 "Startup.checkLocalLogAfterReplay");
            // the next start reads the restored entry before its replay, and the discard start its message names works
            assertStartupRefused(node, "holds an incomplete initialization of the cluster metadata service", "StartupMode.get");
            try (WithProperties properties = new WithProperties().set(DISCARD_INCOMPLETE_CMS_INITIALIZATION, true))
            {
                node.startup();
            }
            node.shutdown().get();
            node.startup();
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, v FROM %s.t WHERE k = 1"), ALL), row(1, 1));
        }
    }

    @Test
    public void testOtherInitiatorEntryRestoredByReplay() throws Throwable
    {
        try (UpgradeableCluster cluster = StartupAdmissionDataStaxUpgradeTest.start(builder(2, dataStax50Version(), StartupAdmissionDataStaxUpgradeTest::config)))
        {
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            IUpgradeableInstance node = cluster.get(1);
            // the first entry of an initialization that another node started, in the commit log only
            insertPreInitialize(node, "127.0.0.2");
            node.shutdown().get();
            // moving the local log's sstables aside wouldn't help, as the kept segments restore the entry again
            for (int start = 0; start < 2; start++)
                assertStartupRefused(node, "started by /127.0.0.2:7012", "replace this node with the ordinary procedure",
                                     "Startup.checkLocalLogAfterReplay");
        }
    }

    private static void insertPreInitialize(IUpgradeableInstance node, String initiator)
    {
        ((IInvokableInstance) node).runOnInstance(() -> {
            try
            {
                PreInitialize preInitialize = PreInitialize.withFirstCMS(InetAddressAndPort.getByNameUnchecked(initiator), DatabaseDescriptor.getLocalDataCenter());
                executeInternal("INSERT INTO system.local_metadata_log (epoch, entry_id, transformation, kind) VALUES (1, 1, ?, ?)",
                                Transformation.Kind.PRE_INITIALIZE_CMS.toVersionedBytes(preInitialize), Transformation.Kind.PRE_INITIALIZE_CMS.id);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        });
    }
}
