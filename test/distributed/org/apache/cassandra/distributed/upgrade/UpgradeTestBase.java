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

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.base.Throwables;
import com.google.common.hash.Hashing;
import com.google.common.io.MoreFiles;
import com.vdurmont.semver4j.Semver;
import com.vdurmont.semver4j.Semver.SemverType;

import org.junit.After;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.ICluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.DistributedTestBase;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.ThrowingRunnable;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.SimpleGraph;

import static org.apache.cassandra.config.CassandraRelevantProperties.DTEST_ACCORD_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.SKIP_GC_INSPECTOR;
import static org.apache.cassandra.distributed.shared.Versions.Version;
import static org.apache.cassandra.distributed.shared.Versions.find;
import static org.apache.cassandra.utils.SimpleGraph.sortedVertices;

// checkstyle: suppress below 'blockSystemPropertyUsage'
public class UpgradeTestBase extends DistributedTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(UpgradeTestBase.class);

    @After
    public void afterEach()
    {
        triggerGC();
    }

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        ICluster.setup();
        SKIP_GC_INSPECTOR.setBoolean(true);
        DTEST_ACCORD_ENABLED.setBoolean(false);
    }


    public UpgradeableCluster.Builder builder()
    {
        return UpgradeableCluster.build();
    }

    public static interface RunOnCluster
    {
        public void run(UpgradeableCluster cluster) throws Throwable;
    }

    public static interface RunOnClusterAndNode
    {
        public void run(UpgradeableCluster cluster, int node) throws Throwable;
    }

    public static final Semver v40 = new Semver("4.0-alpha1", SemverType.LOOSE);
    public static final Semver v41 = new Semver("4.1-alpha1", SemverType.LOOSE);
    public static final Semver v42 = new Semver("4.2-alpha1", SemverType.LOOSE);
    public static final Semver v50 = new Semver("5.0-alpha1", SemverType.LOOSE);
    public static final Semver v60 = new Semver("6.0-alpha1", SemverType.LOOSE);

    protected static final SimpleGraph<Semver> SUPPORTED_UPGRADE_PATHS = new SimpleGraph.Builder<Semver>()
                                                                         .addEdge(v40, v41)
                                                                         .addEdge(v40, v50)
                                                                         .addEdge(v40, v60)
                                                                         .addEdge(v41, v50)
                                                                         .addEdge(v41, v60)
                                                                         .addEdge(v50, v60)
                                                                         .build();

    // the last is always the current
    public static final Semver CURRENT = SimpleGraph.max(SUPPORTED_UPGRADE_PATHS);
    public static final Semver OLDEST = SimpleGraph.min(SUPPORTED_UPGRADE_PATHS);

    public static class TestVersions
    {
        final Version initial;
        final List<Version> upgrade;
        final List<Semver> upgradeVersions;

        public TestVersions(Version initial, List<Version> upgrade)
        {
            this.initial = initial;
            this.upgrade = upgrade;
            this.upgradeVersions = upgrade.stream().map(v -> v.version).collect(Collectors.toList());
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            TestVersions that = (TestVersions) o;
            return Objects.equals(initial.version, that.initial.version) && Objects.equals(upgradeVersions, that.upgradeVersions);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(initial.version, upgradeVersions);
        }

        @Override
        public String toString()
        {
            StringBuilder sb = new StringBuilder();
            sb.append(initial.version).append(" -> ");
            sb.append(upgradeVersions);
            return sb.toString();
        }
    }

    public static class TestCase implements ThrowingRunnable
    {
        private final Versions versions;
        private final List<TestVersions> upgrade = new ArrayList<>();
        private int nodeCount = 3;
        private RunOnCluster setup;
        private RunOnClusterAndNode runBeforeNodeRestart;
        private RunOnClusterAndNode runAfterNodeUpgrade;
        private RunOnCluster runBeforeClusterUpgrade;
        private RunOnCluster runAfterClusterUpgrade;
        private final Set<Integer> nodesToUpgrade = new LinkedHashSet<>();
        private boolean noNodesToUpgrade = false;
        private Consumer<IInstanceConfig> configConsumer;
        private Consumer<UpgradeableCluster.Builder> builderConsumer;
        private TokenSupplier tokenSupplier;
        private Map<Integer, NetworkTopology.DcAndRack> nodeIdTopology;
        private UpgradeListener upgradeListener = new UpgradeListener()
        {
            @Override
            public void shutdown(int i)
            {
            }

            @Override
            public void startup(int i)
            {
            }
        };

        public TestCase()
        {
            this(find());
        }

        public TestCase(Versions versions)
        {
            this.versions = versions;
        }

        public TestCase nodes(int nodeCount)
        {
            this.nodeCount = nodeCount;
            return this;
        }

        /** performs all supported upgrade paths that exist in between lowerBound and end on CURRENT (inclusive)
         * {@code upgradesToCurrentFrom(3.0); // produces: 3.0 -> CURRENT, 3.11 -> CURRENT, …}
         **/
        public TestCase upgradesToCurrentFrom(Semver lowerBound)
        {
            return upgradesTo(lowerBound, CURRENT);
        }

        /**
         * performs all supported upgrade paths to the "to" target; example
         * {@code upgradesTo(3.0, 4.0); // produces: 3.0 -> 4.0, 3.11 -> 4.0}
         */
        public TestCase upgradesTo(Semver lowerBound, Semver to)
        {
            List<TestVersions> upgrade = new ArrayList<>();
            NavigableSet<Semver> vertices = sortedVertices(SUPPORTED_UPGRADE_PATHS);
            for (Semver start : vertices.subSet(lowerBound, true, to, false))
            {
                // only include pairs that are allowed, and start or end on CURRENT
                if (SUPPORTED_UPGRADE_PATHS.hasEdge(start, to) && edgeTouchesTarget(start, to, CURRENT))
                    upgrade.add(new TestVersions(versions.getLatest(start), Collections.singletonList(versions.getLatest(to))));
            }
            logger.info("Adding upgrades of\n{}", upgrade.stream().map(TestVersions::toString).collect(Collectors.joining("\n")));
            this.upgrade.addAll(upgrade);
            return this;
        }

        /**
         * performs all supported upgrade paths from the "from" target; example
         * {@code upgradesFrom(4.0, 4.2); // produces: 4.0 -> 4.1, 4.0 -> 4.2}
         */
        public TestCase upgradesFrom(Semver from, Semver upperBound)
        {
            List<TestVersions> upgrade = new ArrayList<>();
            NavigableSet<Semver> vertices = sortedVertices(SUPPORTED_UPGRADE_PATHS);
            for (Semver end : vertices.subSet(from, false, upperBound, true))
            {
                // only include pairs that are allowed, and start or end on CURRENT
                if (SUPPORTED_UPGRADE_PATHS.hasEdge(from, end) && edgeTouchesTarget(from, end, CURRENT))
                    upgrade.add(new TestVersions(versions.getLatest(from), Collections.singletonList(versions.getLatest(end))));
            }
            logger.info("Adding upgrades of\n{}", upgrade.stream().map(TestVersions::toString).collect(Collectors.joining("\n")));
            this.upgrade.addAll(upgrade);
            return this;
        }

        /**
         * performs all supported upgrade paths that exist in between from and to that include the current version.
         * This call is equivalent to calling {@code upgradesTo(from, CURRENT).upgradesFrom(CURRENT, to)}.
         **/
        public TestCase upgrades(Semver lowerBound, Semver upperBound)
        {
            Assume.assumeTrue("Unable to do any upgrades in bounds (" + lowerBound + ", " + upperBound + "); does not cover CURRENT=" + CURRENT, rangeCoversTarget(lowerBound, upperBound, CURRENT));
            if (lowerBound.compareTo(CURRENT) < 0)
                upgradesTo(lowerBound, CURRENT);
            if (CURRENT.compareTo(upperBound) < 0)
                upgradesFrom(CURRENT, upperBound);
            return this;
        }

        private static boolean rangeCoversTarget(Semver lowerBound, Semver upperBound, Semver target)
        {
            // target >= from && target <= to
            return target.isGreaterThanOrEqualTo(lowerBound) && target.isLowerThanOrEqualTo(upperBound);
        }

        /** returns true if the target version has the same major and minor as either the from or the to version **/
        private static boolean edgeTouchesTarget(Semver from, Semver to, Semver target)
        {
            switch (from.diff(target))
            {
                default:
                    return true;
                case MAJOR:
                case MINOR:
                    // fall through
            }
            switch (to.diff(target))
            {
                default:
                    return true;
                case MAJOR:
                case MINOR:
                    return false;
            }
        }

        /** Will test this specific upgrade path **/
        public TestCase singleUpgradeToCurrentFrom(Semver from)
        {
            if (!SUPPORTED_UPGRADE_PATHS.hasEdge(from, CURRENT))
                throw new AssertionError("Upgrading from " + from + " to " + CURRENT + " isn't directly supported and must go through other versions first; supported paths: " + SUPPORTED_UPGRADE_PATHS.findPaths(from, CURRENT));
            TestVersions tests = new TestVersions(this.versions.getLatest(from), Arrays.asList(this.versions.getLatest(CURRENT)));
            logger.info("Adding upgrade of {}", tests);
            this.upgrade.add(tests);
            return this;
        }

        /** Will test this specific upgrade path **/
        public TestCase strictSingleUpgradeToCurrent(Semver from)
        {
            TestVersions tests = new TestVersions(this.versions.get(from), Arrays.asList(this.versions.getLatest(CURRENT)));
            logger.info("Adding upgrade of {}", tests);
            this.upgrade.add(tests);
            return this;
        }

        public TestCase setup(RunOnCluster setup)
        {
            this.setup = setup;
            return this;
        }

        public TestCase runBeforeNodeRestart(RunOnClusterAndNode runBeforeNodeRestart)
        {
            this.runBeforeNodeRestart = runBeforeNodeRestart;
            return this;
        }

        public TestCase runAfterNodeUpgrade(RunOnClusterAndNode runAfterNodeUpgrade)
        {
            this.runAfterNodeUpgrade = runAfterNodeUpgrade;
            return this;
        }

        public TestCase runBeforeClusterUpgrade(RunOnCluster runBeforeClusterUpgrade)
        {
            this.runBeforeClusterUpgrade = runBeforeClusterUpgrade;
            return this;
        }

        public TestCase runAfterClusterUpgrade(RunOnCluster runAfterClusterUpgrade)
        {
            this.runAfterClusterUpgrade = runAfterClusterUpgrade;
            return this;
        }

        public TestCase withConfig(Consumer<IInstanceConfig> config)
        {
            this.configConsumer = config;
            return this;
        }

        public TestCase withBuilder(Consumer<UpgradeableCluster.Builder> builder)
        {
            this.builderConsumer = builder;
            return this;
        }

        public TestCase withUpgradeListener(UpgradeListener listener)
        {
            this.upgradeListener = listener;
            return this;
        }

        public TestCase withTokenSupplier(TokenSupplier tokenSupplier)
        {
            this.tokenSupplier = tokenSupplier;
            return this;
        }

        public TestCase withNodeIdTopology(Map<Integer, NetworkTopology.DcAndRack> nodeIdTopology)
        {
            this.nodeIdTopology = nodeIdTopology;
            return this;
        }

        public void run() throws Throwable
        {
            if (setup == null)
                throw new AssertionError();
            if (upgrade.isEmpty())
                throw new AssertionError("no upgrade paths have been specified (or exist)");
            if (runAfterClusterUpgrade == null && runAfterNodeUpgrade == null)
                throw new AssertionError();
            if (runBeforeNodeRestart == null)
                runBeforeNodeRestart = (c, n) -> {};
            if (runBeforeClusterUpgrade == null)
                runBeforeClusterUpgrade = (c) -> {};
            if (runAfterClusterUpgrade == null)
                runAfterClusterUpgrade = (c) -> {};
            if (runAfterNodeUpgrade == null)
                runAfterNodeUpgrade = (c, n) -> {};
            if (nodesToUpgrade.isEmpty() && !noNodesToUpgrade)
                for (int n = 1; n <= nodeCount; n++)
                    nodesToUpgrade.add(n);

            int offset = 0;
            for (TestVersions upgrade : this.upgrade)
            {
                logger.info("testing upgrade from {} to {}", upgrade.initial.version, upgrade.upgradeVersions);
                try (UpgradeableCluster cluster = init(UpgradeableCluster.create(nodeCount, upgrade.initial, configConsumer, builderConsumer, tokenSupplier, nodeIdTopology)))
                {
                    setup.run(cluster);

                    for (Version nextVersion : upgrade.upgrade)
                    {
                        // from an Apache release before 6.0 to this release, whose nodes start in a compatibility mode
                        boolean isApacheUpgrade = upgrade.initial.version.getMajor() < 6 && nextVersion.version.getMajor() == 6;
                        try
                        {
                            runBeforeClusterUpgrade.run(cluster);

                            for (int n : nodesToUpgrade)
                            {
                                upgradeListener.shutdown(n);
                                cluster.get(n).shutdown().get();
                                triggerGC();
                                cluster.get(n).setVersion(nextVersion);
                                if (isApacheUpgrade)
                                    useUpgradeMode(cluster.get(n).config(), upgrade.initial.version);
                                runBeforeNodeRestart.run(cluster, n);
                                cluster.get(n).startup();
                                if (isApacheUpgrade)
                                    assertUpgradeMode(cluster.get(n), upgrade.initial.version);
                                upgradeListener.startup(n);
                                runAfterNodeUpgrade.run(cluster, n);
                            }

                            runAfterClusterUpgrade.run(cluster);
                            if (isApacheUpgrade)
                                checkUpgradeModes(cluster, upgrade.initial.version);

                            cluster.checkAndResetUncaughtExceptions();
                        }
                        catch (Throwable t)
                        {
                            throw new AssertionError(String.format("Error in test '%s' while upgrading to '%s'; successful upgrades %s", upgrade, nextVersion.version, this.upgrade.stream().limit(offset).collect(Collectors.toList())), t);
                        }
                    }
                }
                offset++;
            }
        }

        public TestCase nodesToUpgrade(int ... nodes)
        {
            if (nodes.length == 0)
            {
                noNodesToUpgrade = true;
                return this;
            }
            Set<Integer> set = new HashSet<>(nodes.length);
            for (int n : nodes)
            {
                set.add(n);
            }
            nodesToUpgrade.addAll(set);
            return this;
        }

        public TestCase nodesToUpgradeOrdered(int ... nodes)
        {
            for (int n : nodes)
            {
                nodesToUpgrade.add(n);
            }
            return this;
        }
     }

    private static void triggerGC()
    {
        System.runFinalization();
        System.gc();
    }

    protected TestCase allUpgrades(int nodes, int... toUpgrade)
    {
        return new TestCase().nodes(nodes)
                             .upgradesToCurrentFrom(OLDEST)
                             .withConfig(c -> c.with(Feature.GOSSIP))
                             .nodesToUpgrade(toUpgrade);
    }

    /**
     * The single dtest jar in the directory named by {@code property}. Skips the test without the property.
     */
    protected static File dtestJar(CassandraRelevantProperties property)
    {
        String dir = property.getString();
        Assume.assumeTrue("No dtest jar directory set with -D" + property.getKey(), dir != null);

        File[] jars = new File(dir).listFiles((d, name) -> name.startsWith("dtest-") && name.endsWith(".jar"));
        if (jars == null || jars.length != 1)
            throw new IllegalStateException("Expected one dtest jar in " + dir + ", found " + (jars == null ? 0 : jars.length));
        return jars[0];
    }

    /** The version of the jar of {@link #dtestJar}, the one its file name names. */
    protected static Version dtestJarVersion(CassandraRelevantProperties property)
    {
        File jar = dtestJar(property);
        return Versions.find(jar.getParentFile()).get(versionInName(jar));
    }

    /** The version in the name of a dtest jar. */
    protected static String versionInName(File jar)
    {
        String name = jar.getName();
        return name.substring("dtest-".length(), name.length() - ".jar".length());
    }

    /**
     * Gives a node moved from Apache 5.0 to this release the storage compatibility mode the upgrade procedure uses.
     */
    protected static void useCassandra5Mode(IUpgradeableInstance node)
    {
        useCassandra5Mode(node.config());
    }

    /**
     * Gives the config of a node of this release that replaces one moved from Apache 5.0 the storage compatibility mode
     * the upgrade procedure uses. A node takes its config when it's created.
     */
    protected static void useCassandra5Mode(IInstanceConfig config)
    {
        useUpgradeMode(config, v50);
    }

    /**
     * Gives the config of a node moved from the given Apache release to this release the storage compatibility mode
     * the upgrade procedure uses, CASSANDRA_4 or CASSANDRA_5. CASSANDRA_4 doesn't accept the bti sstable format, the
     * default, so the node also writes big sstables.
     */
    protected static void useUpgradeMode(IInstanceConfig config, Semver from)
    {
        config.set("storage_compatibility_mode", upgradeMode(from));
        if (from.getMajor() == 4)
            config.set("sstable", Map.of("selected_format", "big"));
    }

    /**
     * Checks that a node of this release, just started after its move from Apache 5.0, runs in CASSANDRA_5.
     */
    protected static void assertCassandra5Mode(IUpgradeableInstance node)
    {
        assertUpgradeMode(node, v50);
    }

    /**
     * Checks that a node of this release, just started after its move from the given Apache release, runs in the mode
     * of {@link #useUpgradeMode}.
     */
    protected static void assertUpgradeMode(IUpgradeableInstance node, Semver from)
    {
        String mode = storageCompatibilityMode(node);
        if (!upgradeMode(from).equals(mode))
            throw new AssertionError("Node " + node.config().num() + ", moved from Apache " + from.getMajor() + ".x, started in storage_compatibility_mode " + mode);
    }

    /**
     * Whether this release has a storage compatibility mode for the upgrade from the given Apache release; there is
     * none for Apache Cassandra 6.0 yet.
     */
    protected static boolean hasUpgradeMode(Semver from)
    {
        return from.getMajor() < 6;
    }

    private static String upgradeMode(Semver from)
    {
        switch (from.getMajor())
        {
            case 4: return "CASSANDRA_4";
            case 5: return "CASSANDRA_5";
            default: throw new IllegalArgumentException("No upgrade from Apache " + from + " to this release");
        }
    }

    /**
     * Restarts every running node of this release in UPGRADING, then in NONE: the upgrade procedure initializes the
     * cluster metadata service with every node in NONE.
     */
    protected static void restartThroughUpgradingToNone(UpgradeableCluster cluster) throws Exception
    {
        int[] nodes = cluster.stream()
                             .filter(node -> !node.isShutdown() && node.getReleaseVersionString().startsWith("6."))
                             .mapToInt(node -> node.config().num())
                             .toArray();
        restartThroughUpgradingToNone(cluster, IUpgradeableInstance::startup, nodes);
    }

    /**
     * Restarts the given nodes of this release in UPGRADING, then in NONE, each started by {@code startup}, as with the
     * system properties it started with.
     */
    protected static void restartThroughUpgradingToNone(UpgradeableCluster cluster, Consumer<IUpgradeableInstance> startup, int... nodes) throws Exception
    {
        for (String mode : new String[]{ "UPGRADING", "NONE" })
        {
            for (int n : nodes)
            {
                IUpgradeableInstance node = cluster.get(n);
                if (!node.isShutdown())
                    node.shutdown().get();
                node.config().set("storage_compatibility_mode", mode);
                startup.accept(node);
            }
            for (int n : nodes)
            {
                String actual = storageCompatibilityMode(cluster.get(n));
                if (!mode.equals(actual))
                    throw new AssertionError("Node " + n + " restarted in storage_compatibility_mode " + mode + " runs in " + actual);
            }
        }
    }

    /**
     * Starts the stopped node, which must refuse to start with an error containing each of {@code messages}, and stops
     * what the refused start left running. The refused start must leave the node's files as they were, so that the
     * release the node upgrades from can start from them, other than its commit log segments and, for a refusal after
     * the commit log replay restored a local metadata log, that log's tables. The node's config must set
     * {@link org.apache.cassandra.distributed.Constants#KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN} to false.
     */
    protected static void assertStartupRefused(IUpgradeableInstance node, String... messages) throws Exception
    {
        Map<String, String> files = files(node);
        Throwable refusal = null;
        // the start flushes the system tables as outside tests
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.DTEST_AVOID_SYSTEM_EXIT, true)
                                                             .set(CassandraRelevantProperties.UNSAFE_SYSTEM, false))
        {
            node.startup();
        }
        catch (Throwable t)
        {
            refusal = t;
        }
        if (refusal == null)
        {
            node.shutdown().get();
            throw new AssertionError("Node " + node.config().num() + " started");
        }
        try
        {
            node.shutdown().get();
        }
        catch (ExecutionException e)
        {
            // a start refused before it set up the cluster metadata leaves parts of the shutdown nothing to stop
            logger.info("Shutting down node {} after its refused start: {}", node.config().num(), e.getMessage());
        }
        String trace = Throwables.getStackTraceAsString(refusal);
        for (String message : messages)
        {
            if (!trace.contains(message))
                throw new AssertionError("Node " + node.config().num() + " refused to start without '" + message + "'", refusal);
        }
        boolean logRestored = trace.contains("Startup.checkLocalLogAfterReplay");
        Map<String, String> after = files(node);
        Map<String, String> changed = new TreeMap<>(after);
        changed.entrySet().removeIf(file -> file.getValue().equals(files.get(file.getKey())) || (logRestored && isLocalMetadataLog(file.getKey())));
        Set<String> removed = new TreeSet<>(files.keySet());
        removed.removeAll(after.keySet());
        if (!changed.isEmpty() || !removed.isEmpty())
            throw new AssertionError("The refused start of node " + node.config().num() + " wrote " + changed.keySet() + " and removed " + removed, refusal);
    }

    /** Whether the file is of the local metadata log's tables, which the releases a node upgrades from don't have. */
    private static boolean isLocalMetadataLog(String path)
    {
        return path.contains("/system/local_metadata_log-") || path.contains("/system/metadata_snapshots-");
    }

    /**
     * The content digests of the files in the node's data, metadata, hints, saved caches and CDC directories, by path.
     */
    private static Map<String, String> files(IUpgradeableInstance node)
    {
        List<File> directories = new ArrayList<>();
        Object data = node.config().get("data_file_directories");
        if (data instanceof String[])
            for (String directory : (String[]) data)
                directories.add(new File(directory));
        for (String setting : new String[]{ "metadata_directory", "hints_directory", "saved_caches_directory", "cdc_raw_directory" })
        {
            if (node.config().get(setting) != null)
                directories.add(new File(node.config().getString(setting)));
        }
        Map<String, String> files = new HashMap<>();
        for (File directory : directories)
        {
            if (!directory.exists())
                continue;
            try (Stream<Path> paths = Files.walk(directory.toPath()))
            {
                for (Path path : paths.filter(Files::isRegularFile).collect(Collectors.toList()))
                    files.put(path.toString(), MoreFiles.asByteSource(path).hash(Hashing.sha256()).toString());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
        return files;
    }

    /** The storage compatibility mode the given running node of this release runs in. */
    protected static String storageCompatibilityMode(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> DatabaseDescriptor.getStorageCompatibilityMode().name());
    }

    /**
     * Checks that the running nodes of this release, in a cluster upgraded from the given Apache release, run in a mode
     * of the upgrade procedure from that release, so that a test that moves a node itself and doesn't set its mode
     * fails.
     */
    private static void checkUpgradeModes(UpgradeableCluster cluster, Semver from)
    {
        for (IUpgradeableInstance node : cluster)
        {
            if (node.isShutdown() || !node.getReleaseVersionString().startsWith("6."))
                continue;
            String mode = storageCompatibilityMode(node);
            if (!Arrays.asList(upgradeMode(from), "UPGRADING", "NONE").contains(mode))
                throw new AssertionError("Node " + node.config().num() + ", moved from Apache " + from.getMajor() + ".x, runs in storage_compatibility_mode " + mode);
        }
    }

    protected static int primaryReplica(List<Long> initialTokens, Long token)
    {
        int primary = 1;

        for (Long initialToken : initialTokens)
        {
            if (token <= initialToken)
            {
                break;
            }

            primary++;
        }

        return primary;
    }

    protected static Long tokenFrom(int key)
    {
        DecoratedKey dk = Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes(key));
        return (Long) dk.getToken().getTokenValue();
    }

    protected static int nextNode(int current, int numNodes)
    {
        return current == numNodes ? 1 : current + 1;
    }

    public interface UpgradeListener
    {
        void shutdown(int i);
        void startup(int i);
    }
}
