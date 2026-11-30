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

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.upgrade.StartupAdmissionDataStaxUpgradeTest.OLDER_PEERS;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The starts of a DataStax 4.0 node in this release that admission refuses, and the recovery each refusal names. The
 * DataStax 4.0 dtest jar is in the directory named by {@code cassandra.test.datastax_40_dtest_jar_dir}.
 */
public class StartupAdmissionDataStax40UpgradeTest extends DataStaxUpgradeTestBase
{
    @Test
    public void testDataStax40NodeStartedInNoneRefused() throws Throwable
    {
        Version earlier = dataStax40Version();
        try (UpgradeableCluster cluster = StartupAdmissionDataStaxUpgradeTest.start(builder(2, earlier, StartupAdmissionDataStaxUpgradeTest::config)))
        {
            IUpgradeableInstance node = cluster.get(2);
            node.shutdown().get();
            node.config().set("storage_compatibility_mode", "NONE");
            node.setVersion(CURRENT_VERSION);
            assertStartupRefused(node, "This node has no record of the release it upgrades from",
                                 "HCD_1 from DataStax 4.0",
                                 "This start wrote commit log segments in the NONE format and may have flushed tables in that format; a start in the " +
                                 "mode of the release the node upgraded from replays and then removes the segments");

            restart(cluster, 2, CURRENT_VERSION, "HCD_1");
            assertThat(StartupAdmissionDataStaxUpgradeTest.record(node)).isEqualTo("HCD_1");

            // with the record, a start in UPGRADING next to the DataStax 4.0 node keeps the 4.0 node files too
            node.shutdown().get();
            node.config().set("storage_compatibility_mode", "UPGRADING");
            assertStartupRefused(node, OLDER_PEERS, "/127.0.0.1:7012");

            restart(cluster, 2, CURRENT_VERSION, "HCD_1");
            node.nodetoolResult("upgradesstables", "-a").asserts().success();
            node.nodetoolResult("drain").asserts().success();
            restart(cluster, 2, earlier, earlierMode(earlier));
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT k, v FROM %s.t WHERE k = 1"), ALL), row(1, 1));
        }
    }
}
