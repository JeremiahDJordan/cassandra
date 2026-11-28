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

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.tcm.ClusterMetadataService;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_50_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.impl.AbstractCluster.SHARED_PREDICATE;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;

/**
 * DETERMINISTIC and MONOTONIC functions created on DataStax 5.0, whose dtest jar is in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}, along the upgrade to 6.0 in HCD_2, then UPGRADING, then NONE, and
 * the initialization of the cluster metadata service.
 */
public class FunctionFlagsDataStax50UpgradeTest extends UpgradeTestBase
{
    private static final int NODES = 2;

    @Test
    public void testUpgrade() throws Throwable
    {
        Version datastax50 = ApacheMixedClusterTestBase.dtestJarVersion(TEST_DATASTAX_50_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = UpgradeableCluster.build(NODES)
                                                           .withVersion(datastax50)
                                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                                       .set("user_defined_functions_enabled", true)
                                                                                       .set("user_defined_functions_threads_enabled", false)
                                                                                       .set("allow_insecure_udfs", true)
                                                                                       .set("storage_compatibility_mode", "NONE"))
                                                           // the JNA wrapper of the earlier builds has other method signatures than this build's
                                                           .withSharedClasses(s -> !s.startsWith("org.apache.cassandra.utils.NativeLibrary") && SHARED_PREDICATE.test(s))
                                                           .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.grouped (k int, c int, v int, PRIMARY KEY (k, c))"));
            cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.f_monotonic (input int) CALLED ON NULL INPUT RETURNS int " +
                                              "DETERMINISTIC MONOTONIC LANGUAGE java AS 'return input / 2;'"));
            cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.f_monotonic_on (input int, divisor int) CALLED ON NULL INPUT RETURNS int " +
                                              "MONOTONIC ON input LANGUAGE java AS 'return input / divisor;'"));
            for (int c = 0; c < 4; c++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.grouped (k, c, v) VALUES (1, ?, 1)"), ALL, c);
            assertFunctions(cluster);

            for (String mode : new String[]{ "HCD_2", "UPGRADING", "NONE" })
            {
                for (int n = NODES; n >= 1; n--)
                    restart(cluster.get(n), mode);
            }
            assertFunctions(cluster);

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            for (int n = 1; n <= NODES; n++)
            {
                IUpgradeableInstance node = cluster.get(n);
                await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadataService.state() != ClusterMetadataService.State.GOSSIP));
            }
            assertFunctions(cluster);

            for (int n = NODES; n >= 1; n--)
            {
                cluster.get(n).shutdown().get();
                cluster.get(n).startup();
            }
            assertFunctions(cluster);
        }
    }

    private static void restart(IUpgradeableInstance node, String mode) throws Exception
    {
        node.shutdown().get();
        node.config().set("storage_compatibility_mode", mode);
        node.setVersion(CURRENT_VERSION);
        node.startup();
    }

    private static void assertFunctions(UpgradeableCluster cluster)
    {
        for (int n = 1; n <= NODES; n++)
        {
            assertRows(cluster.get(n).executeInternal(withKeyspace("SELECT function_name, deterministic, monotonic, monotonic_on FROM system_schema.functions " +
                                                                   "WHERE keyspace_name = '%s'")),
                       row("f_monotonic", true, true, Collections.singletonList("input")),
                       row("f_monotonic_on", false, false, Collections.singletonList("input")));
            assertRows(cluster.coordinator(n).execute(withKeyspace("SELECT k, %s.f_monotonic(c), count(*) FROM %<s.grouped WHERE k = 1 GROUP BY k, %<s.f_monotonic(c)"), ALL),
                       row(1, 0, 2L), row(1, 1, 2L));
            assertRows(cluster.coordinator(n).execute(withKeyspace("SELECT k, %s.f_monotonic_on(c, 2), count(*) FROM %<s.grouped WHERE k = 1 GROUP BY k, %<s.f_monotonic_on(c, 2)"), ALL),
                       row(1, 0, 2L), row(1, 1, 2L));
        }
    }
}
