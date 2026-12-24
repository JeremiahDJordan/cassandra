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
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.policies.RoundRobinPolicy;
import com.datastax.driver.core.policies.WhiteListPolicy;
import com.vdurmont.semver4j.Semver;

import org.apache.commons.lang3.ArrayUtils;
import org.junit.Assume;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.impl.InstanceConfig;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.migration.UpgradeSourceRecord;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_40_DTEST_JAR_DIR;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_50_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.impl.AbstractCluster.SHARED_PREDICATE;

/**
 * Tests of the gossip-mode upgrade with real builds. Apache Cassandra 5.0 nodes in NONE move to this release
 * in CASSANDRA_5, then UPGRADING, then NONE, or back from CASSANDRA_5 to Apache. DataStax 5.0 nodes in
 * NONE move to this release in HCD_2, then UPGRADING, then NONE, each step a rolling restart, or back from HCD_2 to
 * DataStax 5.0; DataStax 4.0 nodes move to this release in HCD_1, then UPGRADING, then NONE, or back from HCD_1 to
 * DataStax 4.0. Going back from HCD_2 takes a DataStax 5.0 build that reads the bti "da" sstables HCD_2 writes: one
 * with the DataStax 5.0 change "Read every supported SSTable version as Apache Cassandra does".
 * <p>
 * The earlier builds run from the single dtest jar in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir} (DataStax 5.0) or {@code cassandra.test.datastax_40_dtest_jar_dir}
 * (DataStax 4.0) or {@code cassandra.test.apache_dtest_jar_dir} (Apache 5.0). Without the property a test is skipped.
 */
public abstract class DataStaxUpgradeTestBase extends UpgradeTestBase
{
    /** The classes the nodes of the earlier builds share: their JNA wrapper has other method signatures than this build's. */
    static final Predicate<String> SHARED_CLASSES = name -> !name.startsWith("org.apache.cassandra.utils.NativeLibrary") && SHARED_PREDICATE.test(name);

    protected static Version dataStax50Version() throws IOException
    {
        return version(TEST_DATASTAX_50_DTEST_JAR_DIR);
    }

    protected static Version dataStax40Version() throws IOException
    {
        return version(TEST_DATASTAX_40_DTEST_JAR_DIR);
    }

    /**
     * The version of the single dtest jar in the directory that the given property names, found by its major and minor
     * so that a suffix in the jar's name doesn't matter, skipping without the property or with it empty, with the given
     * classes of this build after the jar's classes.
     */
    protected static Version version(CassandraRelevantProperties directory, Class<?>... classes) throws IOException
    {
        Assume.assumeFalse("No dtest jar directory set with -D" + directory.getKey(), "".equals(directory.getString()));
        File jar = dtestJar(directory);
        Version version = Versions.find(jar.getParentFile()).getLatest(new Semver(versionInName(jar), Semver.SemverType.LOOSE));
        return classes.length == 0 ? version : new Version(version.version, ArrayUtils.add(version.classpath, jar(classes)));
    }

    /**
     * A jar of the given classes alone. The nodes of earlier builds get no other class of this build: the harness
     * would take one that an earlier build lacks for that build's own.
     */
    private static URL jar(Class<?>... classes) throws IOException
    {
        Path jar = Files.createTempFile("datastax-upgrade", ".jar");
        jar.toFile().deleteOnExit();
        try (JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar)))
        {
            for (Class<?> c : classes)
            {
                String name = c.getName().replace('.', '/') + ".class";
                try (InputStream in = c.getClassLoader().getResourceAsStream(name))
                {
                    out.putNextEntry(new JarEntry(name));
                    in.transferTo(out);
                    out.closeEntry();
                }
            }
        }
        return jar.toUri().toURL();
    }

    /**
     * A cluster of {@code nodes} nodes of the earlier build in the mode the upgrade procedure starts from, with real
     * internode connections and gossip, whose nodes of this release start as the daemon does, with {@code config}
     * applied to the config of each node. A node a test adds later gets the earlier build's mode from this config, and
     * must be given the mode it joins in; once it has started, the test calls
     * {@link ClusterUtils#recordOwnMessagingVersions}, as {@link #restart} does.
     */
    protected static UpgradeableCluster.Builder builder(int nodes, Version earlier, Consumer<IInstanceConfig> config)
    {
        return UpgradeableCluster.build(nodes)
                                 .withVersion(earlier)
                                 .withConfig(c -> {
                                     if (isDataStax40(earlier))
                                         removeSettings40Rejects(c);
                                     c.with(NETWORK, GOSSIP).set(Constants.KEY_DTEST_FULL_STARTUP, true);
                                     setMode(c, earlierMode(earlier));
                                     config.accept(c);
                                 })
                                 .withSharedClasses(SHARED_CLASSES);
    }

    /**
     * Removes the settings of this build's test configuration that a DataStax 4.0 node can't take: the latest
     * configuration's memtable configurations, which 4.0 fails to apply to its tables, and the storage compatibility
     * mode, which 4.0 doesn't have. The node keeps that config when it moves to this build, so that it can move back.
     */
    static void removeSettings40Rejects(IInstanceConfig config)
    {
        ((InstanceConfig) config).remove("memtable");
        ((InstanceConfig) config).remove("storage_compatibility_mode");
    }

    /** A driver that sends every request to the given node, which coordinates it. */
    protected static Cluster driver(IUpgradeableInstance node)
    {
        InetSocketAddress address = ClusterUtils.getNativeInetSocketAddress(node);
        return Cluster.builder()
                      .addContactPointsWithPorts(address)
                      .withLoadBalancingPolicy(new WhiteListPolicy(new RoundRobinPolicy(), Collections.singletonList(address)))
                      .build();
    }

    /** The mode of this release that a node of the earlier build moves to. */
    protected static String compatibilityMode(Version earlier)
    {
        return isDataStax40(earlier) ? "HCD_1" : "HCD_2";
    }

    /** The mode the earlier build runs in, or null for DataStax 4.0, which has no such setting. */
    protected static String earlierMode(Version earlier)
    {
        return isDataStax40(earlier) ? null : "NONE";
    }

    private static boolean isDataStax40(Version version)
    {
        return version.version.getMajor() == 4;
    }

    private static void setMode(IInstanceConfig config, String mode)
    {
        if (mode == null)
            ((InstanceConfig) config).remove("storage_compatibility_mode");
        else
            config.set("storage_compatibility_mode", mode);
    }

    /**
     * Moves every running node of the earlier build to this release in the compatibility mode, then every running node
     * to UPGRADING, then to NONE, each a rolling restart, running {@code afterRestart} after each node restarts.
     */
    protected static void upgrade(UpgradeableCluster cluster, Version earlier, RunOnClusterAndNode afterRestart) throws Throwable
    {
        rollingRestart(cluster, CURRENT_VERSION, compatibilityMode(earlier), afterRestart);
        rollingRestart(cluster, CURRENT_VERSION, "UPGRADING", afterRestart);
        rollingRestart(cluster, CURRENT_VERSION, "NONE", afterRestart);
    }

    /**
     * Moves every running node, in the compatibility mode, back to the earlier build, a rolling restart, running
     * {@code afterRestart} after each node restarts.
     */
    protected static void rollBack(UpgradeableCluster cluster, Version earlier, RunOnClusterAndNode afterRestart) throws Throwable
    {
        rollingRestart(cluster, earlier, earlierMode(earlier), afterRestart);
    }

    /**
     * Restarts every running node, the highest first, on {@code version} in storage_compatibility_mode {@code mode},
     * running {@code afterRestart} after each.
     */
    protected static void rollingRestart(UpgradeableCluster cluster, Version version, String mode, RunOnClusterAndNode afterRestart) throws Throwable
    {
        List<Integer> nodes = new ArrayList<>();
        for (int n = cluster.size(); n >= 1; n--)
        {
            if (!cluster.get(n).isShutdown())
                nodes.add(n);
        }
        for (int n : nodes)
        {
            restart(cluster, n, version, mode);
            afterRestart.run(cluster, n);
        }
    }

    /**
     * Restarts the node on {@code version} in storage_compatibility_mode {@code mode}, or without the setting for a
     * null mode, checks the mode it runs in, records every node at its peers' own messaging versions, and waits until
     * every running node sees every other one up. A node of an earlier build is checked to run in that build's mode
     * before it restarts too.
     */
    protected static void restart(UpgradeableCluster cluster, int node, Version version, String mode) throws Exception
    {
        restartWithoutAwaitingPeers(cluster, node, version, mode);
        awaitPeersUp(cluster);
    }

    /** {@link #restart}, without waiting for the peers, for a cluster with a node outside the ring. */
    protected static void restartWithoutAwaitingPeers(UpgradeableCluster cluster, int node, Version version, String mode) throws Exception
    {
        IUpgradeableInstance instance = cluster.get(node);
        if (!instance.isShutdown() && !isCurrent(instance))
            assertEarlierMode(instance);
        if (!instance.isShutdown())
            instance.shutdown().get();
        setMode(instance.config(), mode);
        instance.setVersion(version);
        instance.startup();
        if (!isCurrent(instance))
        {
            assertEarlierMode(instance);
        }
        else if (mode != null)
        {
            String actual = storageCompatibilityMode(instance);
            if (!mode.equals(actual))
                throw new AssertionError("Node " + node + " restarted in storage_compatibility_mode " + mode + " runs in " + actual);
        }
        ClusterUtils.recordOwnMessagingVersions(cluster);
    }

    /**
     * Checks that the running node of DataStax 5.0 runs in NONE, or the node of DataStax 4.0 without the setting, as
     * the upgrade procedure has them.
     */
    private static void assertEarlierMode(IUpgradeableInstance node)
    {
        Object[][] rows = node.executeInternal("SELECT value FROM system_views.settings WHERE name = 'storage_compatibility_mode'");
        String expected = node.getReleaseVersionString().startsWith("4.") ? null : "NONE";
        String actual = rows.length == 0 ? null : (String) rows[0][0];
        if (!Objects.equals(expected, actual))
            throw new AssertionError("Node " + node.config().num() + " of " + node.getReleaseVersionString() + " runs in storage_compatibility_mode " + actual);
    }

    protected static boolean isCurrent(IUpgradeableInstance node)
    {
        return node.getReleaseVersionString().startsWith("6.");
    }

    /** The mode of the earlier release that the node of this release upgrades from, as recorded at its first start. */
    protected static String record(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> Objects.toString(UpgradeSourceRecord.read(), null));
    }

    /** Waits until every running node sees every other running node up. */
    protected static void awaitPeersUp(UpgradeableCluster cluster)
    {
        for (IUpgradeableInstance node : cluster)
        {
            for (IUpgradeableInstance peer : cluster)
            {
                if (node != peer && !node.isShutdown() && !peer.isShutdown())
                    ClusterUtils.awaitRingStatus(node, peer, "Up");
            }
        }
    }

    /**
     * A started cluster of nodes of this release in {@code mode}, HCD_2, UPGRADING or NONE, without an initialized
     * metadata service: the DataStax 5.0 nodes of {@code builder}, after {@code setup}, moved along the upgrade
     * procedure. For tests that need such a cluster before in-JVM clusters of this release start in gossip mode.
     */
    protected static UpgradeableCluster gossipEraCluster(UpgradeableCluster.Builder builder, String mode, RunOnCluster setup) throws Throwable
    {
        List<String> steps = Arrays.asList("HCD_2", "UPGRADING", "NONE");
        if (!steps.contains(mode))
            throw new IllegalArgumentException("No gossip era cluster in " + mode);
        UpgradeableCluster cluster = builder.start();
        try
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            setup.run(cluster);
            for (String step : steps)
            {
                rollingRestart(cluster, CURRENT_VERSION, step, (c, n) -> {});
                if (step.equals(mode))
                    break;
            }
            for (IUpgradeableInstance node : cluster)
            {
                String state = ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadataService.state().name());
                if (!state.equals("GOSSIP"))
                    throw new AssertionError("Node " + node.config().num() + " moved to " + mode + " has metadata service state " + state);
            }
            return cluster;
        }
        catch (Throwable t)
        {
            try
            {
                cluster.close();
            }
            catch (Throwable e)
            {
                t.addSuppressed(e);
            }
            throw t;
        }
    }
}
