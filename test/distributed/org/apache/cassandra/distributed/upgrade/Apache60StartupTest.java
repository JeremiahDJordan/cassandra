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

import org.junit.Test;

import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_DTEST_JAR_DIR;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_V10_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.assertVersions;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.restart;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.start;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;

public class Apache60StartupTest extends UpgradeTestBase
{
    @Test
    public void testStartInWrongMode() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false),
                                                       apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ALL);
            IUpgradeableInstance node = cluster.get(1);
            for (String mode : new String[]{ "NONE", "HCD_2" })
            {
                node.nodetoolResult("drain").asserts().success();
                node.shutdown().get();
                node.config().set("storage_compatibility_mode", mode);
                node.setVersion(CURRENT_VERSION);
                assertStartupRefused(node, mode.equals("NONE") ? "still uses Apache Cassandra 6.0 metadata" : "has a cluster metadata log",
                                     "start once in CASSANDRA_6", "nodetool drain");

                // The refused start left a commit log segment Apache cannot replay.
                start(node, CURRENT_VERSION, "CASSANDRA_6");
                cluster.forEach(ClusterUtils::awaitRingHealthy);
                node.nodetoolResult("drain").asserts().success();
                restart(cluster, 1, apache, "NONE");
                assertVersions(cluster, 11, 11);
                assertRows(node.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE k = 1")), row(10));
                cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD after_" + mode + " int"));
            }
        }
    }

    @Test
    public void testApacheNodesWithoutV11() throws Throwable
    {
        Version withoutV11 = dtestJarVersion(TEST_APACHE_60_V10_DTEST_JAR_DIR);
        Version withV11 = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false),
                                                       withoutV11, withoutV11))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ALL);

            IUpgradeableInstance node = cluster.get(1);
            node.nodetoolResult("drain").asserts().success();
            node.shutdown().get();
            node.config().set("storage_compatibility_mode", "CASSANDRA_6");
            node.setVersion(CURRENT_VERSION);
            assertStartupRefused(node, "node /127.0.0.2:7012 runs Apache Cassandra 6.0", "version is V10", "Upgrade it first");

            // the refused node can go back, and starts once the other one has V11
            start(node, withoutV11, "NONE");
            assertRows(node.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE k = 1")), row(10));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD w int"), false, node);
            restart(cluster, 2, withV11, "NONE");
            restart(cluster, 1, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 11, 11);
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD x int"), false, node);
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD y int"), false, cluster.get(2));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT v, w, x, y FROM %s.tbl WHERE k = 1"), ALL), row(10, null, null, null));
        }
    }

    /** The other node was upgraded to V11 while this one was down. */
    @Test
    public void testApacheNodeUpgradedToV11Meanwhile() throws Throwable
    {
        Version withoutV11 = dtestJarVersion(TEST_APACHE_60_V10_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, withoutV11, withoutV11))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            IUpgradeableInstance node = cluster.get(2);
            node.nodetoolResult("drain").asserts().success();
            node.shutdown().get();

            cluster.get(1).shutdown().get();
            start(cluster.get(1), dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR), "NONE");
            start(node, CURRENT_VERSION, "CASSANDRA_6");
            cluster.forEach(ClusterUtils::awaitRingHealthy);
            assertVersions(cluster, 11, 11);
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD w int"), false, node);
        }
    }

    /**
     * The other node was upgraded to V11 while this one was down, and this one only learns it from the CMS. It has a new
     * address, as the start of an in-JVM node at its old address always fetches the log before the versions are checked.
     */
    @Test
    public void testLogOfApacheNodeArrivesLate() throws Throwable
    {
        Version withoutV11 = dtestJarVersion(TEST_APACHE_60_V10_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false),
                                                       withoutV11, withoutV11))
        {
            IUpgradeableInstance node = cluster.get(2);
            node.nodetoolResult("drain").asserts().success();
            node.shutdown().get();
            ClusterUtils.updateAddress(node, "127.0.0.3");
            node.config().set("cms_await_timeout", "5s");
            node.config().set("storage_compatibility_mode", "CASSANDRA_6");
            node.setVersion(CURRENT_VERSION);
            cluster.get(1).shutdown().get();
            start(cluster.get(1), dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR), "NONE");

            cluster.filters().verbs(Verb.TCM_FETCH_PEER_LOG_REQ.id).drop();
            IMessageFilters.Filter fromCms = cluster.filters().verbs(Verb.TCM_FETCH_CMS_LOG_REQ.id).drop();
            assertStartupRefused(node, "node /127.0.0.1:7012 runs Apache Cassandra 6.0", "version is V10", "couldn't get the current metadata log");

            fromCms.off();
            start(node, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 11, 11);
        }
    }

    @Test
    public void testFreshNodeNextToApacheNodeWithoutV11() throws Throwable
    {
        Version withoutV11 = dtestJarVersion(TEST_APACHE_60_V10_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, withoutV11))
        {
            IInstanceConfig config = cluster.newInstanceConfig();
            config.set("auto_bootstrap", true);
            config.set("storage_compatibility_mode", "CASSANDRA_6");
            config.set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
            assertStartupRefused(cluster.bootstrap(config, CURRENT_VERSION),
                                 "node /127.0.0.1:7012 runs Apache Cassandra 6.0", "version is V10", "Upgrade it first");
        }
    }

    @Test
    public void testFreshNode() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(3, config -> {}, apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ALL);
            IInstanceConfig config = cluster.newInstanceConfig();
            config.set("auto_bootstrap", true);
            useUpgradeMode(config, apache.version);
            IUpgradeableInstance node = cluster.bootstrap(config, CURRENT_VERSION);
            node.startup(cluster);
            assertUpgradeMode(node, apache.version);
            cluster.forEach(ClusterUtils::awaitRingHealthy);
            assertVersions(cluster, 11, 11, 11);
            assertRows(cluster.coordinator(3).execute(withKeyspace("SELECT v FROM %s.tbl WHERE k = 1"), ALL), row(10));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD w int"), false, node);
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD x int"), false, cluster.get(1));
        }
    }

    @Test
    public void testFreshNodeInWrongMode() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        for (String mode : new String[]{ "NONE", "HCD_2" })
        {
            try (UpgradeableCluster cluster = startCluster(3, config -> {}, apache, apache))
            {
                IInstanceConfig config = cluster.newInstanceConfig();
                config.set("auto_bootstrap", true);
                config.set("storage_compatibility_mode", mode);
                config.set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false);
                IUpgradeableInstance node = cluster.bootstrap(config, CURRENT_VERSION);
                assertStartupRefused(node, mode.equals("NONE") ? "still uses Apache Cassandra 6.0 metadata"
                                                              : "The cluster metadata service is initialized",
                                     "CASSANDRA_6");
            }
        }
    }
}
