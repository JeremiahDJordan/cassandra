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

import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.AfterClass;
import org.junit.BeforeClass;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.CasWriteTimeoutException;
import org.apache.cassandra.schema.DistributedMetadataLogKeyspace;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Startup;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.migration.CMSInitializationException;
import org.apache.cassandra.tcm.migration.Election;
import org.apache.cassandra.tcm.migration.GossipMetadataPublisher;
import org.apache.cassandra.tcm.migration.GossipRingIdentity;
import org.apache.cassandra.tcm.migration.UpgradeSourceRecord;
import org.apache.cassandra.tcm.transformations.cms.Initialize;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.config.CassandraRelevantProperties.MIGRATION_DELAY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SCHEMA_PULL_INTERVAL_MS;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.schema.SchemaConstants.METADATA_KEYSPACE_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Helpers and fixtures of the tests of the initialization of the metadata service of a cluster upgraded from
 * DataStax 5.0, DataStax 4.0 or Apache Cassandra 5.0. Supply the corresponding dtest jar in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}, {@code cassandra.test.datastax_40_dtest_jar_dir} or
 * {@code cassandra.test.apache_dtest_jar_dir}.
 */
public abstract class MetadataServiceInitializationTestBase extends TopologyDriveTestBase
{
    private static WithProperties properties;

    @BeforeClass
    public static void shortenSchemaPulls()
    {
        // a node that dropped a change pushed while fenced pulls it soon after the fence is cleared
        properties = new WithProperties().set(MIGRATION_DELAY, 1000).set(SCHEMA_PULL_INTERVAL_MS, 5000);
    }

    @AfterClass
    public static void restoreSchemaPulls()
    {
        if (properties != null)
            properties.close();
    }

    protected static void initializeAlongTheUpgrade(Version earlier) throws Throwable
    {
        try (UpgradeableCluster cluster = builder(3, earlier, config -> {})
                                          .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(5))
                                          .start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            createTable(cluster);
            List<Integer> keys = new ArrayList<>(write(cluster, 0, 100));
            List<String> tables = new ArrayList<>();
            createTable(cluster, 1, tables);

            upgradeWithTopologyChanges(cluster, earlier, compatibilityMode(earlier), keys, tables);
            initializeAndRestart(cluster, keys, tables);
        }
    }

    protected static void upgradeWithTopologyChanges(UpgradeableCluster cluster, Version earlier, String mode,
                                                     List<Integer> keys, List<String> tables) throws Throwable
    {
        if (earlier.version.getMajor() > 4)
        {
            rollingRestart(cluster, CURRENT_VERSION, mode, (c, n) -> {
                createTable(c, n, tables);
                if (n > 1)
                    createTable(c, 1, tables);
            });
        }
        else
        {
            // DataStax 4.0 nodes and nodes of this release exchange no schema: schema changes are paused while
            // DataStax 4.0 nodes remain
            rollingRestart(cluster, CURRENT_VERSION, mode, (c, n) -> {});
            awaitSchemaAgreement(cluster);
            createTable(cluster, 1, tables);
        }
        for (IUpgradeableInstance node : cluster)
            assertThat(node.logs().grep("incompatible schema encountered").getResult()).isEmpty();
        IUpgradeableInstance joiner = bootstrap(cluster, newNode(cluster, mode));
        ClusterUtils.awaitRingJoin(cluster.get(1), joiner);
        keys.addAll(write(cluster, 100, 100));

        rollingRestart(cluster, CURRENT_VERSION, "UPGRADING", (c, n) -> createTable(c, n, tables));
        String token = Long.toString(Long.parseLong(ClusterUtils.getTokens(cluster.get(2)).get(0)) + 1000);
        joiner.nodetoolResult("move", token).asserts().success();
        awaitToken(cluster.get(1), joiner.broadcastAddress().getAddress().getHostAddress(), token);
        keys.addAll(write(cluster, 200, 100));

        rollingRestart(cluster, CURRENT_VERSION, "NONE", (c, n) -> createTable(c, n, tables));
        joiner.nodetoolResult("decommission").asserts().success();
        joiner.shutdown().get();
        keys.addAll(write(cluster, 300, 100));
        createTable(cluster, 2, tables);
        assertOnReplicas(cluster, keys);
    }

    protected static void initializeAndRestart(UpgradeableCluster cluster, List<Integer> keys, List<String> tables) throws Throwable
    {
        cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
        for (int n = 1; n <= 3; n++)
        {
            awaitInitialized(cluster.get(n));
            // the record of the release it upgrades from goes once the node has the initialization in its log
            IInvokableInstance node = (IInvokableInstance) cluster.get(n);
            await().atMost(1, TimeUnit.MINUTES).until(() -> node.callOnInstance(() -> UpgradeSourceRecord.read() == null));
        }
        // every node has the same ring and placements
        await().atMost(1, TimeUnit.MINUTES).until(() -> {
            Set<String> rings = new HashSet<>();
            for (int n = 1; n <= 3; n++)
                rings.add(ring(cluster.get(n)));
            return rings.size() == 1;
        });
        assertTables(cluster, tables);

        cluster.get(1).nodetoolResult("cms", "reconfigure", "3").asserts().success();
        // every surviving node sees the three intended members at an epoch after the first
        for (int n = 1; n <= 3; n++)
        {
            IInvokableInstance node = (IInvokableInstance) cluster.get(n);
            await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> assertThat(node.callOnInstance(() -> {
                ClusterMetadata metadata = ClusterMetadata.current();
                Set<String> members = new TreeSet<>();
                metadata.fullCMSMembers().forEach(member -> members.add(member.getHostAddressAndPort()));
                return metadata.epoch.isAfter(Epoch.FIRST) + " " + members;
            })).as("node %d", node.config().num()).isEqualTo("true [127.0.0.1:7012, 127.0.0.2:7012, 127.0.0.3:7012]"));
        }

        createTable(cluster, 3, tables);
        Epoch afterInitialization = epoch(cluster.get(3));
        assertThat(afterInitialization.isAfter(Epoch.FIRST.nextEpoch())).isTrue();
        keys.addAll(write(cluster, 400, 100));

        rollingRestart(cluster, CURRENT_VERSION, "NONE", (c, n) -> createTable(c, n, tables));
        assertTables(cluster, tables);
        // the schema tables have this release's layout after the restart
        assertThat(cluster.get(1).executeInternal("SELECT column_name FROM system_schema.columns WHERE keyspace_name = 'system_schema' AND table_name = 'tables' AND column_name = 'fast_path'").length).isEqualTo(1);
        assertOnReplicas(cluster, keys);
    }

    protected UpgradeableCluster initializationCluster() throws Throwable
    {
        return initializationCluster(config -> {});
    }

    protected UpgradeableCluster initializationCluster(Consumer<IInstanceConfig> config) throws Throwable
    {
        Faults.reset();
        // tokens for a fourth node that joins
        return gossipEraCluster(builder(3, dataStax50Version(), config).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                                                                       .withInstanceInitializer(Interceptor::install),
                                "NONE",
                                TopologyDriveTestBase::createTable);
    }

    protected static void createTable(UpgradeableCluster cluster, int node, List<String> tables)
    {
        String table = "t" + tables.size();
        execute(cluster, node, "CREATE TABLE " + KEYSPACE + '.' + table + " (k int PRIMARY KEY, v int)");
        tables.add(table);
        assertTables(cluster, tables);
    }

    /** Waits until every running node has the same schema version. */
    protected static void awaitSchemaAgreement(UpgradeableCluster cluster)
    {
        await().atMost(1, TimeUnit.MINUTES).until(() -> {
            Set<String> versions = new HashSet<>();
            for (IUpgradeableInstance node : cluster)
            {
                if (!node.isShutdown())
                    versions.add(node.executeInternal("SELECT schema_version FROM system.local WHERE key = 'local'")[0][0].toString());
            }
            return versions.size() == 1;
        });
    }

    protected static void execute(UpgradeableCluster cluster, int node, String statement)
    {
        cluster.coordinator(node).execute(statement, ConsistencyLevel.ONE);
    }

    // every running node has the tables
    protected static void assertTables(UpgradeableCluster cluster, List<String> tables)
    {
        for (IUpgradeableInstance node : cluster)
        {
            if (node.isShutdown())
                continue;
            for (String table : tables)
                await().atMost(1, TimeUnit.MINUTES).until(() -> node.executeInternal("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?", KEYSPACE, table).length == 1);
        }
    }

    protected static void assertInitializedWith(UpgradeableCluster cluster, String table)
    {
        for (IUpgradeableInstance node : cluster)
        {
            awaitInitialized(node);
            await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadata.current().schema.getKeyspaceMetadata(KEYSPACE).getTableOrViewNullable(table) != null));
        }
    }

    protected static void awaitInitialized(IUpgradeableInstance node)
    {
        await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST)
                                                                         && !ClusterMetadataService.instance().isMigrating()));
    }

    // the epoch, the nodes with their tokens by host id, and the placements by replication, of the node's metadata
    protected static String ring(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            Map<String, String> placements = new TreeMap<>();
            metadata.placements().forEach((params, placement) -> placements.put(params.toString(), placement.toString()));
            return metadata.epoch + " " + new TreeMap<>(GossipRingIdentity.nodes(metadata.directory, metadata.tokenMap)) + ' ' + placements;
        });
    }

    protected static boolean isMigrating(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> Election.instance.isMigrating());
    }

    protected static Epoch epoch(IUpgradeableInstance node)
    {
        long epoch = ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
        return Epoch.create(epoch);
    }

    /**
     * Holds a node of this release at a point of the initialization until released: "publish", a schema change between
     * its preview and its write; "finish", the initiator once every node is prepared; "checked", the initiator after its
     * first checks. "fail-initialize" fails the commit of the second entry, once. "timeout-preinitialize" times out the
     * first insert of the first entry after it is applied, once.
     */
    @Shared
    public static class Faults
    {
        private static String point;
        private static String address;
        private static CountDownLatch reached;
        private static CountDownLatch released;

        public static synchronized void reset()
        {
            point = null;
            address = null;
            reached = new CountDownLatch(1);
            released = new CountDownLatch(1);
        }

        public static synchronized void hold(String point, String address)
        {
            Faults.point = point;
            Faults.address = address;
        }

        // once: the hold applies to the first time the node reaches the point
        public static void holdIfAt(String point, String address)
        {
            CountDownLatch release;
            synchronized (Faults.class)
            {
                if (!Objects.equals(point, Faults.point) || !Objects.equals(address, Faults.address))
                    return;
                Faults.point = null;
                release = released;
                reached.countDown();
            }
            try
            {
                release.await(2, TimeUnit.MINUTES);
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
            }
        }

        // once: true the first time the node reaches the point, without holding it
        public static synchronized boolean take(String point, String address)
        {
            if (!Objects.equals(point, Faults.point) || !Objects.equals(address, Faults.address))
                return false;
            Faults.point = null;
            return true;
        }

        public static void awaitReached() throws InterruptedException
        {
            CountDownLatch latch;
            synchronized (Faults.class)
            {
                latch = reached;
            }
            assertThat(latch.await(1, TimeUnit.MINUTES)).isTrue();
        }

        public static void release()
        {
            CountDownLatch latch;
            synchronized (Faults.class)
            {
                latch = released;
            }
            latch.countDown();
        }
    }

    public static class Interceptor
    {
        public static void install(ClassLoader cl, int id)
        {
            // a node of the earlier release
            if (((URLClassLoader) cl).findResource("org/apache/cassandra/tcm/migration/GossipMetadataPublisher.class") == null)
                return;
            new ByteBuddy().rebase(GossipMetadataPublisher.class)
                           .method(named("publish").and(takesArguments(2)))
                           .intercept(MethodDelegation.to(PublishInterceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(ClusterMetadataService.class)
                           .method(named("commit").and(takesArguments(3)))
                           .intercept(MethodDelegation.to(CommitInterceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(Election.class)
                           .method(named("checkCanInitialize"))
                           .intercept(MethodDelegation.to(CheckInterceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(Startup.class)
                           .method(named("initializeAsFirstCMSNode"))
                           .intercept(MethodDelegation.to(FinishInterceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(QueryProcessor.class)
                           .method(named("execute").and(takesArguments(3)))
                           .intercept(MethodDelegation.to(ExecuteInterceptor.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }
    }

    public static class PublishInterceptor
    {
        @SuppressWarnings("unused")
        public static ClusterMetadata publish(DistributedSchema schema, Runnable beforePublish, @SuperCall Callable<ClusterMetadata> zuper) throws Exception
        {
            if (schema != null)
                Faults.holdIfAt("publish", FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress());
            return zuper.call();
        }
    }

    public static class CommitInterceptor
    {
        @SuppressWarnings("unused")
        public static Object commit(@Argument(0) Transformation transformation, @SuperCall Callable<?> zuper) throws Exception
        {
            if (transformation instanceof Initialize)
            {
                String self = FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress();
                if (Faults.take("fail-initialize", self))
                    throw new CMSInitializationException();
            }
            return zuper.call();
        }
    }

    public static class CheckInterceptor
    {
        @SuppressWarnings("unused")
        public static void checkCanInitialize(@SuperCall Callable<Void> zuper) throws Exception
        {
            zuper.call();
            Faults.holdIfAt("checked", FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress());
        }
    }

    public static class ExecuteInterceptor
    {
        @SuppressWarnings("unused")
        public static UntypedResultSet execute(@Argument(0) String query, @SuperCall Callable<UntypedResultSet> zuper) throws Exception
        {
            UntypedResultSet result = zuper.call();
            // the first entry is the first insert into the log
            if (query.startsWith("INSERT INTO " + METADATA_KEYSPACE_NAME + '.' + DistributedMetadataLogKeyspace.TABLE_NAME)
                && Faults.take("timeout-preinitialize", FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress()))
                throw new CasWriteTimeoutException(WriteType.CAS, org.apache.cassandra.db.ConsistencyLevel.QUORUM, 0, 1, 0);
            return result;
        }
    }

    public static class FinishInterceptor
    {
        @SuppressWarnings("unused")
        public static void initializeAsFirstCMSNode(@SuperCall Callable<Void> zuper) throws Exception
        {
            Faults.holdIfAt("finish", FBUtilities.getBroadcastAddressAndPort().getAddress().getHostAddress());
            zuper.call();
        }
    }
}
