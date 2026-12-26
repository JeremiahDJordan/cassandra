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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import com.vdurmont.semver4j.Semver;
import com.vdurmont.semver4j.Semver.SemverType;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.BeforeClass;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ICluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.DistributedTestBase;
import org.apache.cassandra.distributed.shared.ThrowingRunnable;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.SimpleGraph;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIP_SETTLE_MIN_WAIT_MS;
import static org.apache.cassandra.config.CassandraRelevantProperties.GOSSIP_SETTLE_POLL_INTERVAL_MS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_40_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.shared.Versions.Version;
import static org.apache.cassandra.distributed.shared.Versions.find;
import static org.apache.cassandra.utils.SimpleGraph.sortedVertices;
import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_4;
import static org.apache.cassandra.utils.StorageCompatibilityMode.HCD_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.NONE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;
import static org.awaitility.Awaitility.await;

public class UpgradeTestBase extends DistributedTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(UpgradeTestBase.class);

    private static final WithProperties gossipSettleProperties = new WithProperties();

    @After
    public void afterEach()
    {
        triggerGC();
    }

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        ICluster.setup();

        // tests wait for the nodes to see each other instead, see awaitLiveMembers
        gossipSettleProperties.set(GOSSIP_SETTLE_MIN_WAIT_MS, 0)
                              .set(GOSSIP_SETTLE_POLL_INTERVAL_MS, 250);
    }

    @AfterClass
    public static void afterClass()
    {
        gossipSettleProperties.close();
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
    public static final Semver v50 = new Semver("5.0-alpha1", SemverType.LOOSE);

    protected static final SimpleGraph<Semver> SUPPORTED_UPGRADE_PATHS = new SimpleGraph.Builder<Semver>()
                                                                         .addEdge(v40, v41)
                                                                         .addEdge(v40, v50)
                                                                         .addEdge(v41, v50)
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
            this(initial,
                 upgrade,
                 upgrade.stream().map(v -> defaultMode(initial, v)).collect(Collectors.toList()),
                 Collections.emptyList(),
                 null);
        }

        /**
         * @param modes the storage_compatibility_mode of each upgrade, null entries to leave it unset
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

        /**
         * Nodes upgraded from Apache Cassandra 4.x to 5.0 run in CASSANDRA_4, the mode of that upgrade.
         */
        private static StorageCompatibilityMode defaultMode(Version initial, Version upgrade)
        {
            return initial.version.isLowerThan(v50) && !upgrade.version.isLowerThan(v50) ? CASSANDRA_4 : null;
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
        private Consumer<IInstanceConfig> configConsumer;
        private Consumer<UpgradeableCluster.Builder> builderConsumer;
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
            return new TestVersions(DataStax40UpgradeTestBase.dataStax40Version(),
                                    Collections.singletonList(versions.getLatest(CURRENT)),
                                    Collections.singletonList(HCD_1),
                                    Arrays.asList(UPGRADING, NONE),
                                    DataStax40UpgradeTestBase.SHARED_CLASSES);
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
            if (nodesToUpgrade.isEmpty())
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
                try (UpgradeableCluster cluster = init(UpgradeableCluster.create(nodeCount, upgrade.initial, configConsumer, builder)))
                {
                    setup.run(cluster);

                    for (int step = 0; step < upgrade.upgrade.size(); step++)
                    {
                        Version nextVersion = upgrade.upgrade.get(step);
                        StorageCompatibilityMode mode = upgrade.modes.get(step);
                        boolean gossip = cluster.get(1).config().has(GOSSIP);
                        try
                        {
                            runBeforeClusterUpgrade.run(cluster);

                            for (int n : nodesToUpgrade)
                            {
                                cluster.get(n).shutdown().get();
                                triggerGC();
                                cluster.get(n).setVersion(nextVersion);
                                if (mode != null)
                                    cluster.get(n).config().set("storage_compatibility_mode", mode.toString());
                                runBeforeNodeRestart.run(cluster, n);
                                cluster.get(n).startup();
                                awaitLiveMembers(cluster);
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

    /**
     * Waits until every running node sees every running node up. Nodes without gossip don't wait.
     */
    protected static void awaitLiveMembers(UpgradeableCluster cluster)
    {
        await().atMost(1, TimeUnit.MINUTES)
               .until(() -> {
                   long running = cluster.stream().filter(i -> !i.isShutdown()).count();
                   return cluster.stream()
                                 .filter(i -> !i.isShutdown() && i.config().has(GOSSIP))
                                 .allMatch(i -> i.liveMemberCount() == running);
               });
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
                             .nodesToUpgrade(toUpgrade);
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

    /** The storage compatibility mode the given running node of this release runs in. */
    protected static String storageCompatibilityMode(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> DatabaseDescriptor.getStorageCompatibilityMode().name());
    }
}
