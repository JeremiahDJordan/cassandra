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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.io.util.File;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

/**
 * The Apache upgrade path with Apache Cassandra 4.0 nodes: Apache nodes rolled to storage_compatibility_mode
 * CASSANDRA_4, then UPGRADING and NONE, with a node in UPGRADING going back to Apache through CASSANDRA_4 and rolling
 * forward again; and going back by replacing the nodes in UPGRADING with Apache nodes.
 */
public class ApacheUpgradePathMixedClusterTest extends ApacheMixedClusterTestBase
{
    private static final int ROWS = 100;
    private static final String WARNING = "This node holds data Apache Cassandra 4.0 can't read";

    @Test
    public void testRollWithReturnToApache() throws Throwable
    {
        Version apacheVersion = apacheVersion();
        try (UpgradeableCluster cluster = startCluster(3,
                                                       config -> config.set("storage_compatibility_mode", "CASSANDRA_4"),
                                                       apacheVersion, CURRENT_VERSION, CURRENT_VERSION))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"), false, cluster.get(1));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"), false, cluster.get(1));
            restart(cluster.get(1), CURRENT_VERSION, "CASSANDRA_4");

            // node 3 moves to UPGRADING with a hint it stored in CASSANDRA_4 for node 2, and takes a hint from node 1;
            // each node records each peer at the peer's own version, as the handshake does, where the in-JVM cluster
            // records the lower of the two
            IUpgradeableInstance returning = cluster.get(3);
            cluster.get(2).shutdown().get();
            cluster.coordinator(3).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"), ONE);
            returning.nodetoolResult("pausehandoff").asserts().success();
            cluster.get(2).startup();
            returning.shutdown().get();
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (0, 0)"), ONE);
            cluster.get(1).nodetoolResult("pausehandoff").asserts().success();
            returning.config().set("storage_compatibility_mode", "UPGRADING");
            returning.startup();
            ClusterUtils.recordOwnMessagingVersions(cluster);
            cluster.get(1).nodetoolResult("resumehandoff").asserts().success();
            await().atMost(1, TimeUnit.MINUTES).until(() -> returning.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 0")).length == 1);
            await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length == 1);
            for (int pk = 1; pk < ROWS; pk++)
                cluster.coordinator(pk % 3 + 1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), ALL, pk, pk);
            returning.flush(KEYSPACE);

            // back in CASSANDRA_4, it warns of its UUID-named sstables until upgradesstables rewrites them
            long mark = returning.logs().mark();
            restart(returning, CURRENT_VERSION, "CASSANDRA_4");
            assertThat(returning.logs().grep(mark, WARNING).getResult()).isNotEmpty();
            returning.nodetoolResult("upgradesstables", "-a").asserts().success();
            mark = returning.logs().mark();
            restart(returning, CURRENT_VERSION, "CASSANDRA_4");
            assertThat(returning.logs().grep(mark, WARNING).getResult()).isEmpty();

            restart(returning, apacheVersion, "CASSANDRA_4");
            assertEquals(ROWS, returning.executeInternal(withKeyspace("SELECT pk FROM %s.tbl")).length);
            assertSchemaAgreement(cluster);

            // it rolls forward with the others, and the path ends when the last node at 12 moves to UPGRADING
            restart(returning, CURRENT_VERSION, "CASSANDRA_4");
            for (IUpgradeableInstance instance : cluster)
                restart(instance, CURRENT_VERSION, "UPGRADING");
            assertSchemaAgreement(cluster);
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.tbl(v) USING 'StorageAttachedIndex'"), false, cluster.get(1));
            for (IUpgradeableInstance instance : cluster)
                restart(instance, CURRENT_VERSION, "NONE");
            assertSchemaAgreement(cluster);
            for (int node = 1; node <= 3; node++)
                assertEquals(ROWS, cluster.coordinator(node).execute(withKeyspace("SELECT pk FROM %s.tbl"), ALL).length);
        }
    }

    @Test
    public void testGoingBackByReplacement() throws Throwable
    {
        Version apacheVersion = apacheVersion();
        try (UpgradeableCluster cluster = startCluster(5,
                                                       config -> config.set("storage_compatibility_mode", "CASSANDRA_4"),
                                                       CURRENT_VERSION, CURRENT_VERSION, CURRENT_VERSION))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"), false, cluster.get(1));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"), false, cluster.get(1));
            restart(cluster.get(2), CURRENT_VERSION, "UPGRADING");
            restart(cluster.get(3), CURRENT_VERSION, "UPGRADING");
            for (int pk = 0; pk < ROWS; pk++)
                cluster.coordinator(pk % 3 + 1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), ALL, pk, pk);
            cluster.forEach(instance -> instance.flush(KEYSPACE));

            // an Apache node bootstrapped beside each node in UPGRADING, which is then decommissioned
            IUpgradeableInstance apache = bootstrapNode(cluster, apacheVersion);
            // the Apache node records the nodes in UPGRADING at 102, so they pull its schema change across 12 and 102
            ClusterUtils.recordOwnMessagingVersions(cluster);
            assertThatThrownBy(() -> cluster.coordinator(2).execute(withKeyspace("ALTER TABLE %s.tbl WITH comment = 'refused'"), ALL))
            .hasMessageContaining("don't advertise their storage_compatibility_mode");
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH comment = 'from Apache'"), false, apache);
            for (int node = 2; node <= 3; node++)
            {
                if (node == 3)
                    bootstrapNode(cluster, apacheVersion);
                cluster.get(node).nodetoolResult("decommission").asserts().success();
                cluster.get(node).shutdown().get();
            }

            restart(cluster.get(1), apacheVersion, "CASSANDRA_4");
            assertSchemaAgreement(cluster);
            for (int node : new int[]{ 1, 4, 5 })
                assertEquals(ROWS, cluster.coordinator(node).execute(withKeyspace("SELECT pk FROM %s.tbl"), ALL).length);
        }
    }

    private static void restart(IUpgradeableInstance instance, Version version, String mode) throws Exception
    {
        instance.shutdown().get();
        // the key cache file of this build isn't Apache's
        if (version != CURRENT_VERSION)
            new File(instance.config().getString("saved_caches_directory")).deleteRecursive();
        instance.setVersion(version);
        instance.config().set("storage_compatibility_mode", mode);
        instance.startup();
    }
}
