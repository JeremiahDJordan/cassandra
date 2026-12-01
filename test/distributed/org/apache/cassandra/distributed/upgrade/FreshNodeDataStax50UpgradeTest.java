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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.impl.InstanceConfig;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.locator.SimpleSeedProvider;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;

import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node started for the first time at the lowest address next to a cluster upgraded from DataStax 5.0 whose metadata
 * service isn't initialized: refused in NONE, it joins the ring through gossip in HCD_2 without any election, and the
 * metadata service initialized later from another node includes it.
 */
public class FreshNodeDataStax50UpgradeTest extends TopologyDriveTestBase
{
    @Test
    public void testFreshNodeAtLowestAddress() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = builder(3, earlier, config -> config.set("seed_provider", seeds("127.0.0.1,127.0.0.2,127.0.0.3")))
                                          .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                          .start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            cluster.get(1).nodetoolResult("decommission", "--force").asserts().success();
            cluster.get(1).shutdown().get();
            upgrade(cluster, earlier, (c, n) -> {});

            IUpgradeableInstance fresh = cluster.get(1);
            List<File> directories = new ArrayList<>(ClusterUtils.getDirectories(fresh));
            directories.add(ClusterUtils.getMetadataDirectory(fresh));
            for (File directory : directories)
            {
                if (directory.exists())
                    PathUtils.deleteRecursive(directory.toPath());
            }
            ((InstanceConfig) fresh.config()).setHostId(UUID.randomUUID());
            fresh.config()
                 .set("seed_provider", seeds("127.0.0.2,127.0.0.3"))
                 .set("storage_compatibility_mode", "NONE")
                 .set("auto_bootstrap", true)
                 .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
            fresh.setVersion(CURRENT_VERSION);
            assertStartupRefused(fresh, "This node is new to a cluster whose cluster metadata service isn't initialized",
                                 "start it in HCD_2, or the mode the cluster upgrades from");

            fresh.config().set("storage_compatibility_mode", "HCD_2");
            fresh.startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            for (int n = 2; n <= 3; n++)
                ClusterUtils.awaitRingJoin(cluster.get(n), fresh);
            assertThat(fresh.logs().grep("No previous migration detected").getResult()).isEmpty();
            restart(cluster, 1, CURRENT_VERSION, "UPGRADING");
            restart(cluster, 1, CURRENT_VERSION, "NONE");
            for (IUpgradeableInstance node : cluster)
                assertThat(((IInvokableInstance) node).callOnInstance(() -> ClusterMetadataService.state().name())).isEqualTo("GOSSIP");
            assertOnReplicas(cluster, keys);

            cluster.get(2).nodetoolResult("cms", "initialize").asserts().success();
            for (IUpgradeableInstance node : cluster)
            {
                IInvokableInstance instance = (IInvokableInstance) node;
                Awaitility.await()
                          .atMost(1, TimeUnit.MINUTES)
                          .until(() -> instance.callOnInstance(() -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST)
                                                                     && !ClusterMetadataService.instance().isMigrating()));
                assertThat(instance.callOnInstance(() -> ClusterMetadata.current().directory.allJoinedEndpoints().size())).isEqualTo(3);
            }
            assertOnReplicas(cluster, keys);
        }
    }

    private static IInstanceConfig.ParameterizedClass seeds(String seeds)
    {
        return new IInstanceConfig.ParameterizedClass(SimpleSeedProvider.class.getName(), Collections.singletonMap("seeds", seeds));
    }
}
