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

import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.SKIP_OLDER_PEERS_CHECK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitRingStatus;

public class ClusterMetadataUpgradeIgnoreHostsTest extends UpgradeTestBase
{
    @Test
    public void upgradeIgnoreHostsTest() throws Throwable
    {
        new TestCase()
        .nodes(3)
        .nodesToUpgrade(1, 2, 3)
        .withConfig((cfg) -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                                .set(Constants.KEY_DTEST_FULL_STARTUP, true))
        .upgradesToCurrentFrom(v41)
        .setup((cluster) -> {
            cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor':2}"));
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        })
        .runAfterClusterUpgrade((cluster) -> {
            // node 3 stays in its compatibility mode, as a down node does
            restartThroughUpgradingToNone(cluster, IUpgradeableInstance::startup, 1, 2);
            // todo; isolate node 3 - actually shutting it down makes us throw exceptions when test finishes
            cluster.filters().allVerbs().to(3).drop();
            cluster.filters().allVerbs().from(3).drop();
            cluster.get(1).nodetoolResult("cms", "initialize").asserts().failure(); // node3 unreachable
            cluster.get(1).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.1").asserts().failure(); // can't ignore localhost
            // an ignored node must be down
            awaitRingStatus(cluster.get(1), cluster.get(3), "Down");
            cluster.get(1).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.3").asserts().success();
            cluster.get(1).nodetoolResult("cms", "reconfigure", "2").asserts().success();
        }).run();
    }

    @Test
    public void upgradeIgnoreHostsNonUpgradedTest() throws Throwable
    {
        new TestCase()
                .nodes(3)
                .nodesToUpgrade(1, 2)
                .withConfig((cfg) -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                        .set(Constants.KEY_DTEST_FULL_STARTUP, true)
                        .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                .upgradesToCurrentFrom(v41)
                .setup((cluster) -> {
                    cluster.schemaChange(withKeyspace("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor':2}"));
                    cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
                })
                .runAfterClusterUpgrade((cluster) -> {
                    cluster.filters().allVerbs().to(3).drop();
                    cluster.filters().allVerbs().from(3).drop();
                    // node 3 is still on Apache 4.1: the other nodes start in UPGRADING and NONE only with the override
                    IUpgradeableInstance first = cluster.get(1);
                    first.shutdown().get();
                    first.config().set("storage_compatibility_mode", "UPGRADING");
                    assertStartupRefused(first, "Nodes of an earlier release are in the cluster", "/127.0.0.3:7012");
                    restartThroughUpgradingToNone(cluster, node -> {
                        try (WithProperties properties = new WithProperties().set(SKIP_OLDER_PEERS_CHECK, true))
                        {
                            node.startup();
                        }
                    }, 1, 2);
                    // a node started with the override can't initialize the metadata service, and without it the nodes
                    // in NONE can't start while node 3 runs the earlier release
                    cluster.get(1).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.3").asserts().failure()
                           .errorContains("which was started with " + SKIP_OLDER_PEERS_CHECK.getKey() + "=true");
                }).run();
    }
}
