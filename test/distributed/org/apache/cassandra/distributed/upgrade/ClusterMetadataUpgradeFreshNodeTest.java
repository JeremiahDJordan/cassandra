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

import java.net.URLClassLoader;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.ClassFileLocator;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.StubMethod;
import net.bytebuddy.pool.TypePool;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.locator.SimpleSeedProvider;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node starts without data next to upgraded nodes, before the CMS is initialized
 */
public class ClusterMetadataUpgradeFreshNodeTest extends UpgradeTestBase
{
    private static final String ERROR = "the cluster hasn't run `nodetool cms initialize`";

    @Test
    public void testNodeThatLostItsData() throws Throwable
    {
        upgrade(1, false, false, 2, 3).runAfterClusterUpgrade(cluster -> {
            startWithoutData(cluster, 1, ERROR);
            assertRows(cluster, 2);

            cluster.get(2).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.1:7012").asserts().success();
            // a seed doesn't bootstrap, and a replacement has to
            config(2, 3).accept(cluster.get(1).config());
            cluster.get(1).config().set("auto_bootstrap", true);
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.REPLACE_ADDRESS_FIRST_BOOT, "127.0.0.1:7012"))
            {
                cluster.get(1).startup();
            }
            assertThat(cluster.coordinator(1).execute("SELECT * FROM ks.tbl", ConsistencyLevel.ALL)).hasNumberOfRows(10);
        }).run();
    }

    @Test
    public void testNewNode() throws Throwable
    {
        upgrade(3, true, false, 1, 2).runAfterClusterUpgrade(cluster -> {
            startWithoutData(cluster, 3, ERROR);
            assertRows(cluster, 1);

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            cluster.get(3).startup();
            assertThat(cluster.coordinator(3).execute("SELECT * FROM ks.tbl", ConsistencyLevel.ALL)).hasNumberOfRows(10);
        }).run();
    }

    /**
     * The new node can be of a build that nominates itself
     */
    @Test
    public void testNodeThatNominatesItself() throws Throwable
    {
        upgrade(1, false, true, 2, 3).runAfterClusterUpgrade(cluster -> {
            startWithoutData(cluster, 1, "Did not get response from [/127.0.0.2:7012, /127.0.0.3:7012], or the request was refused");
            assertThat(cluster.get(2).logs().grep("Refusing election initiation message from /127.0.0.1:7012").getResult()).hasSize(1);
            assertRows(cluster, 2);
            cluster.get(2).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.1:7012").asserts().success();
            assertRows(cluster, 3);
        }).run();
    }

    /**
     * The only other seed isn't upgraded and doesn't answer the discovery, so the node initializes a CMS of its own
     */
    @Test
    public void testNodeWithCMSOfItsOwn() throws Throwable
    {
        upgrade(1, false, false, 2).withConfig(config(1, 3)).runAfterClusterUpgrade(cluster -> {
            int rows = cluster.get(2).executeInternal("SELECT * FROM ks.tbl").length;
            clear(cluster, 1);
            cluster.get(1).startup();
            cluster.get(2).logs().watchFor(Duration.ofMinutes(1), "Ignoring cluster metadata that doesn't have the host id of this node");
            assertThat(cluster.get(2).executeInternal("SELECT * FROM ks.tbl")).hasNumberOfRows(rows);
        }).run();
    }

    private static Consumer<IInstanceConfig> config(int... seeds)
    {
        String addresses = Arrays.stream(seeds).mapToObj(n -> "127.0.0." + n).collect(Collectors.joining(","));
        return config -> config.with(Feature.NETWORK, Feature.GOSSIP)
                               .set(Constants.KEY_DTEST_FULL_STARTUP, true)
                               .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false)
                               .set("seed_provider", new IInstanceConfig.ParameterizedClass(SimpleSeedProvider.class.getName(),
                                                                                            Collections.singletonMap("seeds", addresses)));
    }

    private static TestCase upgrade(int freshNode, boolean decommission, boolean nominatesItself, int... nodesToUpgrade)
    {
        return new TestCase()
               .nodes(3)
               .nodesToUpgrade(nodesToUpgrade)
               .withConfig(config(1, 2, 3))
               .withBuilder(builder -> {
                   if (nominatesItself)
                       builder.withInstanceInitializer(BBInstaller::install);
               })
               .singleUpgradeToCurrentFrom(v50)
               .setup(cluster -> {
                   cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
                   cluster.schemaChange("CREATE TABLE ks.tbl (k int PRIMARY KEY, v int)");
                   for (int i = 0; i < 10; i++)
                       cluster.coordinator(2).execute("INSERT INTO ks.tbl (k, v) VALUES (?, ?)", ConsistencyLevel.ALL, i, i);
                   if (decommission)
                       cluster.get(freshNode).nodetoolResult("decommission", "--force").asserts().success();
               });
    }

    private static void startWithoutData(UpgradeableCluster cluster, int n, String error) throws Exception
    {
        clear(cluster, n);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.DTEST_AVOID_SYSTEM_EXIT, true))
        {
            assertThatThrownBy(cluster.get(n)::startup).hasStackTraceContaining(error);
        }
        cluster.get(n).shutdown().get();
    }

    private static void clear(UpgradeableCluster cluster, int n) throws Exception
    {
        IUpgradeableInstance node = cluster.get(n);
        node.shutdown().get();
        for (File directory : ClusterUtils.getDirectories(node))
        {
            if (directory.exists())
                FileUtils.deleteRecursive(directory);
        }
        node.setVersion(Versions.find().getLatest(CURRENT));
    }

    private static void assertRows(UpgradeableCluster cluster, int coordinator)
    {
        assertThat(cluster.coordinator(coordinator).execute("SELECT * FROM ks.tbl", ConsistencyLevel.ONE)).hasNumberOfRows(10);
    }

    public static class BBInstaller
    {
        public static void install(ClassLoader classLoader, int n)
        {
            String startup = "org.apache.cassandra.tcm.Startup";
            if (n != 1 || ((URLClassLoader) classLoader).findResource(startup.replace('.', '/') + ".class") == null)
                return;
            new ByteBuddy().rebase(TypePool.Default.of(classLoader).describe(startup).resolve(), ClassFileLocator.ForClassLoader.of(classLoader))
                           .method(named("checkNoGossipModePeers"))
                           .intercept(StubMethod.INSTANCE)
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }
    }
}
