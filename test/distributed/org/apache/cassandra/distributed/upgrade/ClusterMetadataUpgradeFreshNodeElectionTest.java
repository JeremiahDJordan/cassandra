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

import java.lang.reflect.Method;
import java.net.URLClassLoader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.ClassFileLocator;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Origin;
import net.bytebuddy.implementation.bind.annotation.RuntimeType;
import net.bytebuddy.pool.TypePool;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.impl.InstanceConfig;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.locator.SimpleSeedProvider;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_50_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.impl.AbstractCluster.SHARED_PREDICATE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node started for the first time next to a cluster upgraded from DataStax 5.0 whose metadata service isn't
 * initialized yet, at the lowest address so that it nominates itself in the metadata service election. The DataStax
 * 5.0 nodes run from the single dtest jar in the directory named by {@code cassandra.test.datastax_50_dtest_jar_dir};
 * without that property the test is skipped.
 */
public class ClusterMetadataUpgradeFreshNodeElectionTest extends UpgradeTestBase
{
    private static final String REFUSAL = "Refusing election initiation message from /127.0.0.1:7012";

    @Test
    public void testFreshNodeElectionRefused() throws Throwable
    {
        testFreshNodeElectionRefused(true);
    }

    @Test
    public void testFreshNodeAtJoinedAddressElectionRefused() throws Throwable
    {
        testFreshNodeElectionRefused(false);
    }

    /**
     * Node1 is decommissioned, or only stopped so that the fresh node takes the address of a joined node, before the
     * other nodes are upgraded, then started with no data. Each of the other nodes holds every row.
     */
    private void testFreshNodeElectionRefused(boolean decommission) throws Throwable
    {
        Version dataStax50 = ApacheMixedClusterTestBase.dtestJarVersion(TEST_DATASTAX_50_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = UpgradeableCluster.build(3)
                                                           .withVersion(dataStax50)
                                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                                       .set("storage_compatibility_mode", "NONE")
                                                                                       .set("seed_provider", seeds("127.0.0.1,127.0.0.2,127.0.0.3")))
                                                           // DataStax 5.0's NativeLibrary classes have other method signatures than this build's
                                                           .withSharedClasses(name -> !name.startsWith("org.apache.cassandra.utils.NativeLibrary") && SHARED_PREDICATE.test(name))
                                                           .withInstanceInitializer(BBInstaller::install)
                                                           .start())
        {
            int rf = decommission ? 2 : 3;
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + rf + '}'));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            for (int i = 0; i < 10; i++)
                cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, i, i);
            if (decommission)
                cluster.get(1).nodetoolResult("decommission", "--force").asserts().success();
            cluster.get(1).shutdown().get();

            for (String mode : new String[]{ "HCD_2", "UPGRADING", "NONE" })
            {
                restart(cluster, 3, mode);
                restart(cluster, 2, mode);
            }
            for (int n = 2; n <= 3; n++)
                assertThat(state(cluster.get(n))).isEqualTo("GOSSIP");

            IUpgradeableInstance fresh = cluster.get(1);
            List<File> directories = new ArrayList<>(ClusterUtils.getDirectories(fresh));
            directories.add(ClusterUtils.getMetadataDirectory(fresh));
            for (File directory : directories)
            {
                if (directory.exists())
                    PathUtils.deleteRecursive(directory.toPath());
            }
            ((InstanceConfig) fresh.config()).setHostId(UUID.randomUUID());
            fresh.config()
                 .set("seed_provider", seeds("127.0.0.2,127.0.0.3"))
                 .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
            fresh.setVersion(CURRENT_VERSION);
            assertThatThrownBy(fresh::startup);
            fresh.logs().watchFor("Did not get response from .* not continuing with migration");
            fresh.shutdown().get();

            for (int n = 2; n <= 3; n++)
            {
                IInvokableInstance node = (IInvokableInstance) cluster.get(n);
                node.logs().watchFor(REFUSAL);
                assertThat(state(cluster.get(n))).isEqualTo("GOSSIP");
                assertThat(node.callOnInstance(() -> ClusterMetadataService.instance().isMigrating())).isFalse();
                assertThat(node.callOnInstance(() -> Schema.instance.getKeyspaceMetadata(KEYSPACE) != null)).isTrue();
                assertThat(node.executeInternal(withKeyspace("SELECT * FROM %s.tbl"))).hasNumberOfRows(10);
            }

            if (decommission)
                cluster.get(2).nodetoolResult("cms", "initialize").asserts().success();
            else
                cluster.get(2).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.1").asserts().success();
            for (int n = 2; n <= 3; n++)
            {
                IInvokableInstance node = (IInvokableInstance) cluster.get(n);
                Awaitility.await()
                          .atMost(1, TimeUnit.MINUTES)
                          .until(() -> node.callOnInstance(() -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST)
                                                                 && !ClusterMetadataService.instance().isMigrating()));
                assertThat(node.callOnInstance(() -> ClusterMetadata.current().directory.allJoinedEndpoints().size())).isEqualTo(decommission ? 2 : 3);
                assertThat(node.executeInternal(withKeyspace("SELECT * FROM %s.tbl"))).hasNumberOfRows(10);
            }
        }
    }

    private static IInstanceConfig.ParameterizedClass seeds(String seeds)
    {
        return new IInstanceConfig.ParameterizedClass(SimpleSeedProvider.class.getName(), Collections.singletonMap("seeds", seeds));
    }

    private static void restart(UpgradeableCluster cluster, int n, String mode) throws Exception
    {
        IUpgradeableInstance node = cluster.get(n);
        node.shutdown().get();
        node.config().set("storage_compatibility_mode", mode);
        node.setVersion(CURRENT_VERSION);
        node.startup();
        IUpgradeableInstance other = cluster.get(n == 2 ? 3 : 2);
        ClusterUtils.awaitRingStatus(other, node, "Up");
        ClusterUtils.awaitRingStatus(node, other, "Up");
    }

    private static String state(IUpgradeableInstance node)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> ClusterMetadataService.state().name());
    }

    public static class BBInstaller
    {
        public static void install(ClassLoader classLoader, Integer num)
        {
            // node 1 of this build takes the election path whatever the startup rules for a node next to a gossip mode cluster
            String startupMode = "org.apache.cassandra.tcm.Startup$StartupMode";
            if (num == 1 && ((URLClassLoader) classLoader).findResource(startupMode.replace('.', '/') + ".class") != null)
            {
                new ByteBuddy().rebase(TypePool.Default.of(classLoader).describe(startupMode).resolve(), ClassFileLocator.ForClassLoader.of(classLoader))
                               .method(named("get"))
                               .intercept(MethodDelegation.to(BBInterceptor.class))
                               .make()
                               .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            }
        }
    }

    public static class BBInterceptor
    {
        @RuntimeType
        @SuppressWarnings({ "unchecked", "rawtypes", "unused" })
        public static Object get(@Origin Method method)
        {
            return Enum.valueOf((Class) method.getReturnType(), "VOTE");
        }
    }
}
