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

package org.apache.cassandra.distributed.upgrade;

import java.io.IOException;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.DISCARD_INCOMPLETE_CMS_INITIALIZATION;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.junit.Assert.assertTrue;


public class ClusterMetadataUpgradeCleanupPreInitializeTest extends UpgradeTestBase
{

    @Test
    public void cleanupPreInitializeTest() throws Throwable
    {
        new TestCase()
        .nodes(3)
        .nodesToUpgrade(1, 2, 3)
        .withConfig((cfg) -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                                .set(Constants.KEY_DTEST_FULL_STARTUP, true)
                                .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
        .upgradesToCurrentFrom(v41)
        .setup((cluster) -> {
            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor':2}"));
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        })
        .runAfterClusterUpgrade((cluster) -> {
            restartThroughUpgradingToNone(cluster);
            IUpgradeableInstance node = cluster.get(1);
            // the first entry of an initialization that node 1 started
            ((IInvokableInstance) node).runOnInstance(() -> {
                PreInitialize preInitialize = PreInitialize.withFirstCMS(FBUtilities.getBroadcastAddressAndPort(), DatabaseDescriptor.getLocalDataCenter());
                try
                {
                    executeInternal("INSERT INTO system.local_metadata_log (epoch, entry_id, transformation, kind) VALUES (1, 1, ?, ?)",
                                    Transformation.Kind.PRE_INITIALIZE_CMS.toVersionedBytes(preInitialize), Transformation.Kind.PRE_INITIALIZE_CMS.id);
                }
                catch (IOException e)
                {
                    throw new RuntimeException(e);
                }
                Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.METADATA_LOG).forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            });
            node.shutdown().get();
            assertStartupRefused(node, "holds an incomplete initialization of the cluster metadata service", "Follow the steps for this error");
            try (WithProperties properties = new WithProperties().set(DISCARD_INCOMPLETE_CMS_INITIALIZATION, true))
            {
                node.startup();
            }
            node.logs().watchFor("Discarding the incomplete initialization of the cluster metadata service");
            node.nodetoolResult("cms", "initialize").asserts().success();
            node.shutdown().get();
            node.startup();
            boolean seenPreInit = false;
            boolean seenInit = false;
            boolean seenSnapshot = false;
            for (Object [] row : node.executeInternal("SELECT epoch, kind FROM system.local_metadata_log"))
            {
                switch (Transformation.Kind.fromId((Integer)row[1]))
                {
                    case PRE_INITIALIZE_CMS:
                        seenPreInit = true;
                        break;
                    case INITIALIZE_CMS:
                        seenInit = true;
                        break;
                    case TRIGGER_SNAPSHOT:
                        seenSnapshot = true;
                        break;
                }
            }
            assertTrue(seenPreInit);
            assertTrue(seenInit);
            assertTrue(seenSnapshot);
        }).run();
    }
}
