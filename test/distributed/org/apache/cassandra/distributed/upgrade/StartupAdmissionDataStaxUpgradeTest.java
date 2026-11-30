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

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Objects;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.migration.UpgradeSourceRecord;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.SKIP_OLDER_PEERS_CHECK;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_MAX_ATTEMPTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_TIMEOUT;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The starts of this release's nodes that admission refuses next to DataStax 5.0 nodes, whose dtest jars are in the
 * directory named by {@code cassandra.test.datastax_50_dtest_jar_dir}, and the recovery each refusal names, and a start
 * whose commit log replay restores part of a local metadata log.
 */
public class StartupAdmissionDataStaxUpgradeTest extends DataStaxUpgradeTestBase
{
    static final String OLDER_PEERS = "Nodes of an earlier release are in the cluster";

    @Test
    public void testRefusedNextToLiveDataStax50Nodes() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = start(builder(3, earlier, StartupAdmissionDataStaxUpgradeTest::config).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))))
        {
            IUpgradeableInstance node = cluster.get(3);
            restart(cluster, 3, CURRENT_VERSION, "HCD_2");
            assertThat(record(node)).isEqualTo("HCD_2");

            node.shutdown().get();
            for (String mode : new String[]{ "UPGRADING", "NONE" })
            {
                node.config().set("storage_compatibility_mode", mode);
                int segments = commitLogSegments(node);
                assertStartupRefused(node, OLDER_PEERS, "/127.0.0.1:7012", "/127.0.0.2:7012",
                                     "-D" + SKIP_OLDER_PEERS_CHECK.getKey() + "=true",
                                     "This start wrote commit log segments in the " + mode + " format and may have flushed tables in that format; start the node once in HCD_2");
                assertThat(commitLogSegments(node)).isGreaterThan(segments);
            }

            // the recovery the refusal names: one start in the mode the node upgrades from, a rewrite of the sstables, a
            // drain, then the release
            restart(cluster, 3, CURRENT_VERSION, "HCD_2");
            node.nodetoolResult("upgradesstables", "-a").asserts().success();
            node.nodetoolResult("drain").asserts().success();
            restart(cluster, 3, earlier, earlierMode(earlier));
            assertRows(cluster.coordinator(3).execute(withKeyspace("SELECT k, v FROM %s.t WHERE k = 1"), ALL), row(1, 1));

            // a new node of this release in NONE, then in UPGRADING, next to the ring
            IInstanceConfig config = cluster.newInstanceConfig();
            config.networkTopology().put(config.broadcastAddress(), NetworkTopology.dcAndRack(cluster.get(1).config().localDatacenter(),
                                                                                            cluster.get(1).config().localRack()));
            config.set("storage_compatibility_mode", "NONE");
            StartupAdmissionDataStaxUpgradeTest.config(config);
            IUpgradeableInstance fresh = cluster.bootstrap(config, CURRENT_VERSION);
            assertStartupRefused(fresh, "This node is new to a cluster whose cluster metadata service isn't initialized",
                                 "start it in HCD_2, or the mode the cluster upgrades from");
            fresh.config().set("storage_compatibility_mode", "UPGRADING");
            assertStartupRefused(fresh, "This node is new to a cluster whose cluster metadata service isn't initialized",
                                 "storage_compatibility_mode: UPGRADING");
        }
    }

    @Test
    public void testRefusedNextToStoredDataStax50Nodes() throws Throwable
    {
        Version earlier = dataStax50Version();
        try (UpgradeableCluster cluster = start(builder(3, earlier, StartupAdmissionDataStaxUpgradeTest::config)))
        {
            restart(cluster, 3, CURRENT_VERSION, "HCD_2");
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            // the DataStax 5.0 node is down, and gossip has its state
            cluster.get(2).shutdown().get();
            IUpgradeableInstance node = cluster.get(3);
            node.shutdown().get();
            node.config().set("storage_compatibility_mode", "NONE");
            assertStartupRefused(node, OLDER_PEERS, "/127.0.0.2:7012");

            // no seed answers: the stored peers show the DataStax 5.0 node
            cluster.get(1).shutdown().get();
            try (WithProperties properties = new WithProperties().set(TCM_SHADOW_ROUND_TIMEOUT, 2000).set(TCM_SHADOW_ROUND_MAX_ATTEMPTS, 2))
            {
                assertStartupRefused(node, OLDER_PEERS, "/127.0.0.2:7012 (release 5.0");

                // the override admits one start, and only that one
                try (WithProperties override = new WithProperties().set(SKIP_OLDER_PEERS_CHECK, true))
                {
                    node.startup();
                }
                node.logs().watchFor("Starting with -D" + SKIP_OLDER_PEERS_CHECK.getKey() + "=true although nodes of an earlier release are in the cluster");
                node.shutdown().get();
                assertStartupRefused(node, OLDER_PEERS, "/127.0.0.2:7012 (release 5.0");

                // the node of this release that is the seed starts from its stored peers
                cluster.get(1).startup();
            }

            node.config().set("storage_compatibility_mode", "HCD_2");
            node.startup();
            cluster.get(2).startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            awaitPeersUp(cluster);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT k, v FROM %s.t WHERE k = 1"), ALL), row(1, 1));
        }
    }

    @Test
    public void testLogEntryRestoredByReplayStopsStart() throws Throwable
    {
        try (UpgradeableCluster cluster = start(builder(2, dataStax50Version(), StartupAdmissionDataStaxUpgradeTest::config)))
        {
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            IUpgradeableInstance node = cluster.get(1);
            // the first entry of an initialization, in the commit log only
            ((IInvokableInstance) node).runOnInstance(() -> {
                try
                {
                    PreInitialize preInitialize = PreInitialize.withFirstCMS(FBUtilities.getBroadcastAddressAndPort(), DatabaseDescriptor.getLocalDataCenter());
                    executeInternal("INSERT INTO system.local_metadata_log (epoch, entry_id, transformation, kind) VALUES (1, 1, ?, ?)",
                                    Transformation.Kind.PRE_INITIALIZE_CMS.toVersionedBytes(preInitialize), Transformation.Kind.PRE_INITIALIZE_CMS.id);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });
            node.shutdown().get();
            // the local log looks empty before the replay
            assertStartupRefused(node, "holds an incomplete initialization of the cluster metadata service", "Follow the steps for this error",
                                 "Startup.checkLocalLogAfterReplay");
        }
    }

    static void config(IInstanceConfig config)
    {
        config.set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false)
              .set(Constants.KEY_DTEST_FULL_STARTUP, false);
    }

    static UpgradeableCluster start(UpgradeableCluster.Builder builder) throws Throwable
    {
        UpgradeableCluster cluster = builder.start();
        try
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            for (int k = 0; k < 10; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ALL, k, k);
            return cluster;
        }
        catch (Throwable t)
        {
            cluster.close();
            throw t;
        }
    }

    static String record(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> Objects.toString(UpgradeSourceRecord.read(), null));
    }

    private static int commitLogSegments(IUpgradeableInstance node)
    {
        File[] segments = new File(node.config().getString("commitlog_directory")).listFiles((dir, name) -> name.endsWith(".log"));
        return segments == null ? 0 : segments.length;
    }
}
