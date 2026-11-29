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
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.junit.Test;

import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.NoPayload;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_50_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.impl.AbstractCluster.SHARED_PREDICATE;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The schema version of this release's nodes before the metadata service is initialized, next to DataStax 5.0 nodes,
 * whose dtest jar is in the directory named by {@code cassandra.test.datastax_50_dtest_jar_dir}: the version DataStax
 * 5.0 computes is the expected value, in gossip, in {@code system.local} and {@code system.peers_v2}, and in answers
 * to schema version requests, along the upgrade to 6.0 in HCD_2, a restart of a 6.0 node that had stored another
 * version, and a rollback of one node to DataStax 5.0.
 */
public class GossipSchemaDataStax50UpgradeTest extends UpgradeTestBase
{
    private static final int NODES = 3;
    private static final Pattern GOSSIPED_SCHEMA = Pattern.compile("^\\s*SCHEMA:\\d+:(\\S+)$", Pattern.MULTILINE);

    @Test
    public void testSchemaVersionOfDataStax50() throws Throwable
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
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"));
            cluster.schemaChange(withKeyspace("CREATE TYPE %s.address (street text, zip int)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, a frozen<address>, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC) AND comment = 't'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX t_v_idx ON %s.t(v) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.twice (input int) CALLED ON NULL INPUT RETURNS int DETERMINISTIC LANGUAGE java AS 'return input == null ? null : input * 2;'"));
            cluster.schemaChange(withKeyspace("CREATE FUNCTION %s.plus (state int, input int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return input == null ? state : state + input;'"));
            cluster.schemaChange(withKeyspace("CREATE AGGREGATE %s.total (int) SFUNC plus STYPE int INITCOND 0"));
            cluster.schemaChange("ALTER KEYSPACE system_distributed WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            for (int k = 0; k < 10; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v) VALUES (?, 0, ?)"), ConsistencyLevel.ALL, k, k);

            String expected = localSchemaVersion(cluster.get(1));
            assertSchemaVersion(cluster, expected);

            for (int n = NODES; n >= 1; n--)
            {
                IUpgradeableInstance node = cluster.get(n);
                node.shutdown().get();
                node.config().set("storage_compatibility_mode", "HCD_2");
                node.setVersion(CURRENT_VERSION);
                node.startup();
                cluster.forEach(ClusterUtils::awaitRingHealthy);
                assertSchemaVersion(cluster, expected);
            }

            // a stored version that isn't the digest of the rows
            IInvokableInstance restarted = (IInvokableInstance) cluster.get(2);
            restarted.runOnInstance(() -> SystemKeyspace.updateSchemaVersion(UUID.randomUUID()));
            restarted.shutdown().get();
            restarted.startup();
            cluster.forEach(ClusterUtils::awaitRingHealthy);
            assertSchemaVersion(cluster, expected);

            IUpgradeableInstance rolledBack = cluster.get(1);
            rolledBack.shutdown().get();
            rolledBack.config().set("storage_compatibility_mode", "NONE");
            rolledBack.setVersion(datastax50);
            rolledBack.startup();
            cluster.forEach(ClusterUtils::awaitRingHealthy);
            assertSchemaVersion(cluster, expected);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, v FROM %s.t WHERE k = 3"), ConsistencyLevel.ALL), row(3, 3));
        }
    }

    /**
     * Every node has the expected schema version in {@code system.local}, every node's gossip states and
     * {@code system.peers_v2} rows show it for every node, and the nodes of this release answer schema version
     * requests with it, as every node answers theirs.
     */
    private static void assertSchemaVersion(UpgradeableCluster cluster, String expected)
    {
        List<String> addresses = new ArrayList<>();
        for (IUpgradeableInstance node : cluster)
            addresses.add(node.config().broadcastAddress().getAddress().getHostAddress());

        for (IUpgradeableInstance node : cluster)
        {
            assertThat(localSchemaVersion(node)).as("system.local of node %d", node.config().num()).isEqualTo(expected);
            await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> {
                assertThat(gossipedSchemaVersions(node)).as("gossip states on node %d", node.config().num())
                                                        .hasSize(NODES)
                                                        .containsOnly(expected);
                for (Object[] peer : node.executeInternal("SELECT peer, schema_version FROM system.peers_v2"))
                    assertThat(peer[1].toString()).as("system.peers_v2 row of %s on node %d", peer[0], node.config().num()).isEqualTo(expected);
            });
            if (!node.getReleaseVersionString().startsWith("5."))
            {
                IInvokableInstance current = (IInvokableInstance) node;
                assertThat(current.callOnInstance(() -> Schema.instance.getVersion().toString())).isEqualTo(expected);
                assertThat(schemaVersionResponses(current, addresses)).as("schema version responses to node %d", node.config().num())
                                                                      .containsOnly(expected);
            }
        }
    }

    private static String localSchemaVersion(IUpgradeableInstance node)
    {
        Object[][] rows = node.executeInternal("SELECT schema_version FROM system.local WHERE key = 'local'");
        return ((UUID) rows[0][0]).toString();
    }

    private static List<String> gossipedSchemaVersions(IUpgradeableInstance node)
    {
        List<String> versions = new ArrayList<>();
        Matcher schema = GOSSIPED_SCHEMA.matcher(node.nodetoolResult("gossipinfo").getStdout());
        while (schema.find())
            versions.add(schema.group(1));
        return versions;
    }

    private static List<String> schemaVersionResponses(IInvokableInstance node, List<String> addresses)
    {
        return node.callOnInstance(() -> {
            List<String> versions = new ArrayList<>();
            for (String address : addresses)
            {
                Message<NoPayload> request = Message.out(Verb.SCHEMA_VERSION_REQ, NoPayload.noPayload);
                try
                {
                    Message<UUID> response = MessagingService.instance().<NoPayload, UUID>sendWithResult(request, InetAddressAndPort.getByNameUnchecked(address))
                                                             .get(1, TimeUnit.MINUTES);
                    versions.add(response.payload.toString());
                }
                catch (Exception e)
                {
                    throw new RuntimeException(e);
                }
            }
            return versions;
        });
    }
}
