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
import java.util.stream.Stream;

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Nodes of this build in storage_compatibility_mode CASSANDRA_4 beside Apache Cassandra 4.0 nodes: schema pulls,
 * hints, batches, LWTs, repair and bootstrap across both kinds of node, and Apache nodes rolled to the mode and back.
 */
public class Cassandra4ModeMixedClusterTest extends ApacheMixedClusterTestBase
{
    private static final String CREATE_KEYSPACE = "CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': %d}";

    @Test
    public void testModeNodeBesideApacheNode() throws Throwable
    {
        // the batchlog replays only batches older than this, so that a batch is checked before its scheduled replay
        try (WithProperties properties = new WithProperties("cassandra.batchlog.replay_timeout_in_ms", "60000");
             UpgradeableCluster cluster = startCluster(2,
                                                       config -> {
                                                           config.set("enable_drop_compact_storage", true);
                                                           if (config.num() == 2)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_4");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            IUpgradeableInstance apache = cluster.get(1);
            IUpgradeableInstance mode = cluster.get(2);
            cluster.schemaChange(withKeyspace(String.format(CREATE_KEYSPACE, "%s", 2)), false, mode);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int, ck int, v text, PRIMARY KEY (pk, ck))"), false, apache);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.counters (pk int PRIMARY KEY, c counter)"), false, mode);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.compact (pk int PRIMARY KEY, v int) WITH COMPACT STORAGE"), false, mode);

            // DataStax-only row filters are refused while Apache nodes can be in the cluster
            assertThatThrownBy(() -> mode.coordinator().execute(withKeyspace("SELECT pk FROM %s.tbl WHERE ck = 0 OR v = 'a' ALLOW FILTERING"), ONE))
            .hasMessageContaining("The OR operator is not supported while Apache Cassandra 4.0 nodes may be in the cluster");

            // a node down during a schema change pulls it from the other node on its return, then takes the hint the
            // other node stored for it
            for (int node = 1; node <= 2; node++)
            {
                IUpgradeableInstance down = cluster.get(node);
                IUpgradeableInstance up = cluster.get(3 - node);
                String comment = "while node " + node + " was down";
                int pk = node;
                down.shutdown().get();
                cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH comment = '" + comment + "'"), true, up);
                up.coordinator().execute(withKeyspace("INSERT INTO %s.tbl (pk, ck, v) VALUES (?, 0, 'hint')"), ONE, pk);
                down.startup();
                await().atMost(1, TimeUnit.MINUTES)
                       .until(() -> comment.equals(down.executeInternal("SELECT comment FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 'tbl'", KEYSPACE)[0][0]));
                await().atMost(1, TimeUnit.MINUTES)
                       .until(() -> down.executeInternal(withKeyspace("SELECT ck FROM %s.tbl WHERE pk = ?"), pk).length == 1);
            }

            // the batches stay in the batchlog of the other node, which only their replay writes to
            cluster.forEach(instance -> instance.nodetoolResult("disablehandoff").asserts().success());
            IMessageFilters.Filter keepBatches = cluster.filters().verbs(Verb.BATCH_REMOVE_REQ.id).drop();
            for (int node = 1; node <= 2; node++)
            {
                IMessageFilters.Filter skipReplica = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(node).to(3 - node).drop();
                cluster.coordinator(node).execute("BEGIN BATCH " +
                                                  "INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v) VALUES (?, 0, 'a'); " +
                                                  "INSERT INTO " + KEYSPACE + ".tbl (pk, ck, v) VALUES (?, 1, 'b'); " +
                                                  "APPLY BATCH", ONE, node + 10, node + 20);
                assertEquals(0, cluster.get(3 - node).executeInternal(withKeyspace("SELECT ck FROM %s.tbl WHERE pk = ?"), node + 10).length);
                skipReplica.off();
                cluster.coordinator(node).execute("BEGIN COUNTER BATCH " +
                                                  "UPDATE " + KEYSPACE + ".counters SET c = c + 1 WHERE pk = 0; " +
                                                  "UPDATE " + KEYSPACE + ".counters SET c = c + 2 WHERE pk = ?; " +
                                                  "APPLY BATCH", ALL, node);
            }
            for (IUpgradeableInstance instance : cluster)
                assertRows(instance.executeInternal("SELECT version FROM system.batches"), row(MessagingService.VERSION_40));
            keepBatches.off();
            for (int node = 1; node <= 2; node++)
            {
                IUpgradeableInstance replica = cluster.get(3 - node);
                String select = withKeyspace("SELECT ck FROM %s.tbl WHERE pk = ?");
                int pk = node + 10;
                await().atMost(2, TimeUnit.MINUTES).until(() -> {
                    replica.nodetoolResult("replaybatchlog").asserts().success();
                    return replica.executeInternal(select, pk).length == 1;
                });
            }

            for (int node = 1; node <= 2; node++)
                assertRows(cluster.coordinator(node).execute(withKeyspace("INSERT INTO %s.tbl (pk, ck, v) VALUES (?, 0, 'lwt') IF NOT EXISTS"), ALL, node + 30), row(true));
            for (IUpgradeableInstance instance : cluster)
                assertRows(instance.executeInternal("SELECT most_recent_commit_version FROM system.paxos"), row(MessagingService.VERSION_40), row(MessagingService.VERSION_40));

            // repair with a row on one replica only, from each side
            for (int node = 1; node <= 2; node++)
            {
                int pk = node + 40;
                cluster.get(node).executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, ck, v) VALUES (?, 0, 'r')"), pk);
                cluster.get(node).nodetoolResult("repair", "-full", KEYSPACE).asserts().success();
                assertEquals(1, cluster.get(3 - node).executeInternal(withKeyspace("SELECT ck FROM %s.tbl WHERE pk = ?"), pk).length);
            }

            // Apache Cassandra 4.0 allows DROP COMPACT STORAGE only when every node gossips sstable versions of 3.0 or later
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.compact (pk, v) VALUES (0, 0)"), ALL);
            cluster.forEach(instance -> instance.flush(KEYSPACE));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.compact DROP COMPACT STORAGE"), false, apache);

            for (int node = 1; node <= 2; node++)
            {
                for (int pk = 1; pk <= 2; pk++)
                {
                    assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT ck, v FROM %s.tbl WHERE pk = ?"), ALL, pk), row(0, "hint"));
                    assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT ck, v FROM %s.tbl WHERE pk = ?"), ALL, pk + 10), row(0, "a"));
                    assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT c FROM %s.counters WHERE pk = ?"), ALL, pk), row(2L));
                }
                assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT c FROM %s.counters WHERE pk = 0"), ALL), row(2L));
                assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT pk, column1, value, v FROM %s.compact"), ALL), row(0, null, null, 0));
            }
        }
    }

    @Test
    public void testBootstrapAcrossNodeKinds() throws Throwable
    {
        Version apacheVersion = apacheVersion();
        try (UpgradeableCluster cluster = startCluster(4,
                                                       config -> {
                                                           if (config.num() % 2 == 0)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_4");
                                                       },
                                                       apacheVersion, CURRENT_VERSION))
        {
            cluster.schemaChange(withKeyspace(String.format(CREATE_KEYSPACE, "%s", 2)), false, cluster.get(2));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"), false, cluster.get(1));
            for (int pk = 0; pk < 100; pk++)
                cluster.coordinator(pk % 2 + 1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), ALL, pk, pk);
            cluster.forEach(instance -> instance.flush(KEYSPACE));

            // an Apache node streams from the mode node and the Apache node, then a mode node from all three
            IUpgradeableInstance apache = bootstrapNode(cluster, apacheVersion);
            IUpgradeableInstance mode = bootstrapNode(cluster, CURRENT_VERSION);
            assertSchemaAgreement(cluster);
            assertTrue(apache.executeInternal(withKeyspace("SELECT pk FROM %s.tbl")).length > 0);
            assertTrue(mode.executeInternal(withKeyspace("SELECT pk FROM %s.tbl")).length > 0);
            assertTrue(((IInvokableInstance) mode).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").getLiveSSTables().stream()
                                                                                .allMatch(sstable -> sstable.descriptor.formatType == SSTableFormat.Type.BIG &&
                                                                                                     sstable.descriptor.id instanceof SequenceBasedSSTableId)));
            for (int node = 1; node <= 4; node++)
                assertEquals(100, cluster.coordinator(node).execute(withKeyspace("SELECT pk FROM %s.tbl"), ALL).length);
        }
    }

    @Test
    public void testRollToModeAndBack() throws Throwable
    {
        Version apacheVersion = apacheVersion();
        try (UpgradeableCluster cluster = startCluster(3,
                                                       // a truncation that doesn't flush leaves its rows in the commit log
                                                       config -> config.set("auto_snapshot", false)
                                                                       .set("storage_compatibility_mode", "CASSANDRA_4"),
                                                       apacheVersion, apacheVersion, apacheVersion))
        {
            cluster.schemaChange(withKeyspace(String.format(CREATE_KEYSPACE, "%s", 3)));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.truncated (pk int PRIMARY KEY, v int)"));
            Object[][][] nodeTables = nodeTables(cluster);

            // each roll leaves flushed and unflushed rows, and the rolled node changes the schema
            int rows = 0;
            for (int node = 1; node <= 3; node++)
            {
                rows = insert(cluster, node, rows);
                cluster.forEach(instance -> instance.flush(KEYSPACE));
                rows = insert(cluster, node, rows);
                restart(cluster.get(node), CURRENT_VERSION);
                cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD c" + node + " int"), false, cluster.get(node));
            }
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.truncated (pk, v) VALUES (0, 0)"), ALL);
            cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.truncated"), ALL);
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.truncated (pk, v) VALUES (1, 1)"), ALL);
            cluster.get(1).flush(KEYSPACE);
            cluster.get(1).nodetoolResult("compact", KEYSPACE).asserts().success();

            // node 1 is flushed, the others stop with rows in their memtables; the in-JVM shutdown can't follow a drain
            for (int node = 1; node <= 3; node++)
            {
                IUpgradeableInstance instance = cluster.get(node);
                rows = insert(cluster, node, rows);
                if (node == 1)
                    instance.flush(KEYSPACE);
                restart(instance, apacheVersion);
            }

            assertArrayEquals(nodeTables, nodeTables(cluster));
            for (int node = 1; node <= 3; node++)
            {
                assertEquals(rows, cluster.get(node).executeInternal(withKeyspace("SELECT pk FROM %s.tbl")).length);
                assertEquals(rows, cluster.coordinator(node).execute(withKeyspace("SELECT pk FROM %s.tbl"), ALL).length);
                assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT pk, v FROM %s.truncated")), row(1, 1));
            }
        }
    }

    private static int insert(UpgradeableCluster cluster, int coordinator, int from)
    {
        for (int pk = from; pk < from + 10; pk++)
            cluster.coordinator(coordinator).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), ALL, pk, pk);
        return from + 10;
    }

    private static void restart(IUpgradeableInstance instance, Version version) throws Exception
    {
        instance.shutdown().get();
        // the key cache file of this build isn't Apache's
        if (version != CURRENT_VERSION)
            new File(instance.config().getString("saved_caches_directory")).deleteRecursive();
        instance.setVersion(version);
        instance.startup();
    }

    private static Object[][][] nodeTables(UpgradeableCluster cluster)
    {
        return cluster.stream()
                      .flatMap(instance -> Stream.of(instance.executeInternal("SELECT host_id, tokens FROM system.local"),
                                                     instance.executeInternal("SELECT peer, host_id, tokens FROM system.peers_v2")))
                      .toArray(Object[][][]::new);
    }
}
