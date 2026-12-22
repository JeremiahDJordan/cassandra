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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import com.google.common.base.Throwables;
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
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.DistributedTestBase;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.ThrowingRunnable;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.SimpleGraph;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.DTEST_ACCORD_ENABLED;
import static org.apache.cassandra.config.CassandraRelevantProperties.SKIP_GC_INSPECTOR;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_40_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.shared.Versions.Version;
import static org.apache.cassandra.distributed.shared.Versions.find;
import static org.apache.cassandra.utils.SimpleGraph.sortedVertices;
import static org.apache.cassandra.utils.StorageCompatibilityMode.HCD_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.NONE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;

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
    public static final Semver v70 = new Semver("7.0-alpha1", SemverType.LOOSE);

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
        final List<StorageCompatibilityMode> modes;
        final List<StorageCompatibilityMode> restartModes;
        final Predicate<String> sharedClasses;

        public TestVersions(Version initial, List<Version> upgrade)
        {
            this(initial, upgrade, Collections.nCopies(upgrade.size(), null), Collections.emptyList(), null);
        }

        /**
         * @param modes the storage_compatibility_mode of each upgrade, null entries for that of the upgrade from an
         *              Apache release (see {@link #useUpgradeMode})
         * @param restartModes the modes of the rolling restarts after the last upgrade, if it upgrades every node
         * @param sharedClasses the classes the nodes share, or null for the default
         */
        public TestVersions(Version initial,
                            List<Version> upgrade,
                            List<StorageCompatibilityMode> modes,
                            List<StorageCompatibilityMode> restartModes,
                            Predicate<String> sharedClasses)
        {
            this.initial = initial;
            this.upgrade = upgrade;
            this.upgradeVersions = upgrade.stream().map(v -> v.version).collect(Collectors.toList());
            this.modes = modes;
            this.restartModes = restartModes;
            this.sharedClasses = sharedClasses;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            TestVersions that = (TestVersions) o;
            return Objects.equals(initial.version, that.initial.version)
                   && Objects.equals(upgradeVersions, that.upgradeVersions)
                   && Objects.equals(modes, that.modes)
                   && Objects.equals(restartModes, that.restartModes);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(initial.version, upgradeVersions, modes, restartModes);
        }

        @Override
        public String toString()
        {
            StringBuilder sb = new StringBuilder();
            sb.append(initial.version).append(" -> ");
            sb.append(upgradeVersions);
            for (StorageCompatibilityMode mode : modes)
            {
                if (mode != null)
                {
                    sb.append(" in ").append(modes);
                    break;
                }
            }
            if (!restartModes.isEmpty())
                sb.append(" then ").append(restartModes);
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
        private boolean fromDataStax40 = true;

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
            return singleUpgrade(this.versions.getLatest(from), this.versions.getLatest(CURRENT));
        }

        /** Will test this specific upgrade path, between versions the caller found (for example elsewhere) **/
        public TestCase singleUpgrade(Version from, Version to)
        {
            TestVersions tests = new TestVersions(from, Arrays.asList(to));
            logger.info("Adding upgrade of {}", tests);
            this.upgrade.add(tests);
            return this;
        }

        /** As {@link #singleUpgrade(Version, Version)}, to nodes in the given storage compatibility mode **/
        public TestCase singleUpgrade(Version from, Version to, StorageCompatibilityMode mode)
        {
            TestVersions tests = new TestVersions(from, Arrays.asList(to), Arrays.asList(mode), Collections.emptyList(), null);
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

        /**
         * Doesn't add the upgrade from DataStax 4.0 to a test case that upgrades from Apache Cassandra 4.0 to CURRENT
         * (see {@link #run}), for a test whose subject doesn't apply to DataStax 4.0.
         */
        public TestCase withoutDataStax40()
        {
            this.fromDataStax40 = false;
            return this;
        }

        /**
         * The upgrade from DataStax 4.0 along the upgrade procedure, if this test case upgrades from Apache Cassandra
         * 4.0 to CURRENT and the DataStax 4.0 dtest jar is configured: a rolling restart to CURRENT in HCD_1, then, if
         * every node is upgraded, rolling restarts to UPGRADING and to NONE, each followed by
         * {@link #runAfterNodeUpgrade}, before {@link #runAfterClusterUpgrade}.
         */
        private List<TestVersions> withDataStax40(List<TestVersions> upgrades)
        {
            Semver current = versions.getLatest(CURRENT).version;
            if (!fromDataStax40
                || upgrades.stream().anyMatch(u -> !u.restartModes.isEmpty())
                || upgrades.stream().noneMatch(u -> sameMinor(u.initial.version, v40) && u.upgradeVersions.contains(current)))
                return upgrades;

            String jarDir = TEST_DATASTAX_40_DTEST_JAR_DIR.getString();
            if (jarDir == null || jarDir.isEmpty())
            {
                logger.info("Not testing the upgrade from DataStax 4.0 without -D{}", TEST_DATASTAX_40_DTEST_JAR_DIR.getKey());
                return upgrades;
            }

            List<TestVersions> withDataStax40 = new ArrayList<>(upgrades);
            withDataStax40.add(dataStax40Upgrade());
            return withDataStax40;
        }

        /**
         * Upgrades from DataStax 4.0 only, for a test whose upgrades from Apache Cassandra 4.0 fail on purpose, which
         * ends {@link #run} before the upgrade from DataStax 4.0. Skips the test without a DataStax 4.0 dtest jar.
         */
        public TestCase upgradesToCurrentFromDataStax40()
        {
            this.upgrade.add(dataStax40Upgrade());
            return this;
        }

        private TestVersions dataStax40Upgrade()
        {
            Version dataStax40;
            try
            {
                dataStax40 = DataStaxUpgradeTestBase.dataStax40Version();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            return new TestVersions(dataStax40,
                                    Collections.singletonList(versions.getLatest(CURRENT)),
                                    Collections.singletonList(HCD_1),
                                    Arrays.asList(UPGRADING, NONE),
                                    DataStaxUpgradeTestBase.SHARED_CLASSES);
        }

        private static boolean sameMinor(Semver a, Semver b)
        {
            return a.getMajor().equals(b.getMajor()) && a.getMinor().equals(b.getMinor());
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

            List<TestVersions> upgrades = withDataStax40(this.upgrade);
            int offset = 0;
            for (TestVersions upgrade : upgrades)
            {
                logger.info("testing upgrade {}", upgrade);
                Consumer<UpgradeableCluster.Builder> builder = upgrade.sharedClasses == null ? builderConsumer : b -> {
                    b.withSharedClasses(upgrade.sharedClasses);
                    if (builderConsumer != null)
                        builderConsumer.accept(b);
                };
                Consumer<IInstanceConfig> config = upgrade.modes.get(0) != HCD_1 ? configConsumer : c -> {
                    if (configConsumer != null)
                        configConsumer.accept(c);
                    DataStaxUpgradeTestBase.removeSettings40Rejects(c);
                };
                // the upgrade from Apache 5.0 starts with every Apache node in NONE
                if (!upgrade.upgrade.isEmpty() && upgrade.modes.get(0) == null && upgrade.initial.version.getMajor() == 5
                    && upgrade.upgrade.get(0).version.getMajor() == 6)
                {
                    Consumer<IInstanceConfig> testConfig = config;
                    config = c -> {
                        c.set("storage_compatibility_mode", "NONE");
                        if (testConfig != null)
                            testConfig.accept(c);
                    };
                }
                try (UpgradeableCluster cluster = init(UpgradeableCluster.create(nodeCount, upgrade.initial, config, builder, tokenSupplier, nodeIdTopology)))
                {
                    setup.run(cluster);

                    for (int step = 0; step < upgrade.upgrade.size(); step++)
                    {
                        Version nextVersion = upgrade.upgrade.get(step);
                        StorageCompatibilityMode mode = upgrade.modes.get(step);
                        // from an Apache release before 6.0 to this release, whose nodes start in a compatibility mode
                        boolean isApacheUpgrade = mode == null && upgrade.initial.version.getMajor() < 6 && nextVersion.version.getMajor() == 6;
                        boolean gossip = cluster.get(1).config().has(GOSSIP);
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
                                else if (mode != null)
                                    cluster.get(n).config().set("storage_compatibility_mode", mode.toString());
                                runBeforeNodeRestart.run(cluster, n);
                                cluster.get(n).startup();
                                if (isApacheUpgrade)
                                    assertUpgradeMode(cluster.get(n), upgrade.initial.version);
                                upgradeListener.startup(n);
                                runAfterNodeUpgrade.run(cluster, n);
                            }

                            if (step == upgrade.upgrade.size() - 1 && nodesToUpgrade.size() == nodeCount)
                            {
                                for (StorageCompatibilityMode restartMode : upgrade.restartModes)
                                {
                                    if (gossip)
                                        cluster.forEach(ClusterUtils::awaitRingHealthy);
                                    mode = restartMode;
                                    for (int n : nodesToUpgrade)
                                    {
                                        cluster.get(n).shutdown().get();
                                        triggerGC();
                                        cluster.get(n).config().set("storage_compatibility_mode", restartMode.toString());
                                        cluster.get(n).startup();
                                        if (gossip)
                                            cluster.forEach(ClusterUtils::awaitRingHealthy);
                                        runAfterNodeUpgrade.run(cluster, n);
                                    }
                                }
                            }

                            runAfterClusterUpgrade.run(cluster);
                            if (isApacheUpgrade)
                                checkUpgradeModes(cluster, upgrade.initial.version);

                            cluster.checkAndResetUncaughtExceptions();
                        }
                        catch (Throwable t)
                        {
                            throw new AssertionError(String.format("Error in test '%s' while upgrading to '%s'%s; successful upgrades %s", upgrade, nextVersion.version, mode == null ? "" : " in " + mode, upgrades.stream().limit(offset).collect(Collectors.toList())), t);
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
     * the upgrade procedure uses, CASSANDRA_4, CASSANDRA_5 or CASSANDRA_6. CASSANDRA_4 doesn't accept the
     * default bti sstable format, so the node also writes big sstables.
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
     * Whether this release has a storage compatibility mode for the upgrade from the given Apache release.
     */
    protected static boolean hasUpgradeMode(Semver from)
    {
        return from.getMajor() <= 6;
    }

    private static String upgradeMode(Semver from)
    {
        switch (from.getMajor())
        {
            case 4: return "CASSANDRA_4";
            case 5: return "CASSANDRA_5";
            case 6: return "CASSANDRA_6";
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
     * what the refused start left running. The node's config must set
     * {@link org.apache.cassandra.distributed.Constants#KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN} to false.
     */
    protected static void assertStartupRefused(IUpgradeableInstance node, String... messages) throws Exception
    {
        Throwable refusal = null;
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.DTEST_AVOID_SYSTEM_EXIT, true))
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
