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
import java.lang.management.ManagementFactory;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.impl.AbstractCluster;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.IGNORED_SCHEMA_CHECK_VERSIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.JOIN_RING;
import static org.apache.cassandra.config.CassandraRelevantProperties.MIGRATION_DELAY;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

/**
 * Base for tests of clusters that mix nodes of this build with Apache Cassandra nodes, connected by real internode
 * and native connections. The Apache nodes run from the single dtest jar in the directory named by
 * {@code cassandra.test.apache_dtest_jar_dir}; without that property the tests are skipped.
 */
public abstract class ApacheMixedClusterTestBase extends UpgradeTestBase
{
    protected static final Version CURRENT = AbstractCluster.CURRENT_VERSION;

    /**
     * The Apache Cassandra version of the dtest jar in the configured directory.
     */
    protected static Version apacheVersion()
    {
        return dtestJarVersion(TEST_APACHE_DTEST_JAR_DIR);
    }

    /**
     * Starts a cluster whose node {@code n} runs {@code versions[n - 1]}, with tokens and topology for
     * {@code maxNodes} nodes so that later nodes can be added with {@link #bootstrapNode}.
     */
    protected static UpgradeableCluster startCluster(int maxNodes, Consumer<IInstanceConfig> configUpdater, Version... versions) throws IOException
    {
        UpgradeableCluster cluster = UpgradeableCluster.build(1)
                                                       .withVersion(versions[0])
                                                       .withSharedClasses(DataStaxUpgradeTestBase.SHARED_CLASSES)
                                                       .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(maxNodes))
                                                       .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(maxNodes, "dc0", "rack0"))
                                                       .withConfig(config -> {
                                                           config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL);
                                                           if (config.num() == 1)
                                                               configureFor(config, versions[0]);
                                                           configUpdater.accept(config);
                                                       })
                                                       .createWithoutStarting();
        for (int i = 1; i < versions.length; i++)
        {
            IInstanceConfig config = cluster.newInstanceConfig();
            configureFor(config, versions[i]);
            cluster.bootstrap(config, versions[i]);
        }
        cluster.startup();
        // The harness records the negotiated minimum. Apache decides whom to push to by the advertised version.
        ClusterUtils.recordOwnMessagingVersions(cluster);
        for (int i = 0; i < versions.length; i++)
            checkMode(cluster.get(i + 1), versions[i]);
        return cluster;
    }

    /** Young JVMs pull immediately from every peer. Exercise schema exchange after that startup window. */
    protected static void awaitMigrationDelay()
    {
        int delay = MIGRATION_DELAY.getInt();
        await().atMost(delay + 5000L, TimeUnit.MILLISECONDS).until(() -> ManagementFactory.getRuntimeMXBean().getUptime() >= delay);
    }

    /**
     * Adds a node running {@code version} and bootstraps it into the ring.
     */
    protected static IUpgradeableInstance bootstrapNode(UpgradeableCluster cluster, Version version)
    {
        IInstanceConfig config = cluster.newInstanceConfig();
        configureFor(config, version);
        config.set("auto_bootstrap", true);
        IUpgradeableInstance instance = cluster.bootstrap(config, version);
        instance.startup(cluster);
        ClusterUtils.recordOwnMessagingVersions(cluster);
        checkMode(instance, version);
        return instance;
    }

    /**
     * Apache 5.0 can hear a schema version in gossip before it receives the push. It then waits for a pull from
     * that version even after applying the push, but won't pull from 6.0. Load the schema before bootstrapping.
     */
    protected static IUpgradeableInstance bootstrapFirstApache50Node(UpgradeableCluster cluster)
    {
        ClusterUtils.awaitGossipSchemaMatch(cluster);
        UUID agreed = cluster.get(1).schemaVersion();
        try (WithProperties properties = new WithProperties().set(JOIN_RING, false)
                                                              .set(IGNORED_SCHEMA_CHECK_VERSIONS, agreed.toString()))
        {
            IUpgradeableInstance replacement = bootstrapNode(cluster, apacheVersion());
            await().atMost(1, TimeUnit.MINUTES).until(() -> agreed.equals(replacement.schemaVersion()));
            replacement.nodetoolResult("join").asserts().success();
            cluster.forEach(node -> ClusterUtils.awaitRingJoin(node, replacement));
            ClusterUtils.awaitGossipSchemaMatch(cluster);
            assertEquals(agreed, replacement.schemaVersion());
            return replacement;
        }
    }

    /**
     * Replaces settings of this build's test configuration that the Apache node of {@code version} doesn't accept, and
     * gives a node of this build next to Apache Cassandra nodes the mode of the upgrade from their release.
     */
    protected static void configureFor(IInstanceConfig config, Version version)
    {
        if (version != CURRENT)
            config.set("storage_compatibility_mode", "NONE");
        else if (hasUpgradeMode(apacheVersion().version))
            useUpgradeMode(config, apacheVersion().version);
    }

    private static void checkMode(IUpgradeableInstance node, Version version)
    {
        if (version == CURRENT && hasUpgradeMode(apacheVersion().version))
            assertUpgradeMode(node, apacheVersion().version);
    }
}
