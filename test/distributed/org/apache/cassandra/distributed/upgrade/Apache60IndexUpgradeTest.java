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

import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.assertVersions;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.restart;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class Apache60IndexUpgradeTest extends UpgradeTestBase
{
    @Test
    public void testBlobAndFrozenElements() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("sstable", Map.of("selected_format", "bti")), apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, b blob, s frozen<set<int>>, m frozen<map<int, blob>>)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX b_idx ON %s.tbl (b) USING 'sai' WITH OPTIONS = {'shards': '2'}"));
            cluster.schemaChange(withKeyspace("CREATE INDEX s_idx ON %s.tbl (values(s)) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX m_idx ON %s.tbl (entries(m)) USING 'sai'"));
            write(cluster, 1);
            IUpgradeableInstance node = cluster.get(2);
            checkIndexes(node, 1);
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 10, 10);
            checkIndexes(node, 1);
            write(cluster, 2);
            cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (k, s) VALUES (4, {blobAsInt(0x), 4})"), ALL);
            cluster.forEach(n -> n.flush(KEYSPACE));
            for (int n = 1; n <= 2; n++)
                assertRows(cluster.coordinator(n).execute(withKeyspace("SELECT k FROM %s.tbl WHERE m[2] = 0x02"), ALL), row(2));
            String select = withKeyspace("SELECT k FROM %s.tbl WHERE ");
            assertThatThrownBy(() -> cluster.coordinator(2).execute(select + "m CONTAINS KEY 2 AND m[2] = 0x02 ALLOW FILTERING", ALL))
            .hasMessageContaining("map entry restriction on a frozen map");
            assertThatThrownBy(() -> cluster.coordinator(2).execute(select + "m[2] = 0x02 AND m[1] = 0x01 LIMIT 1 ALLOW FILTERING", ALL))
            .hasMessageContaining("map entry restriction on a frozen map");
            assertRows(cluster.coordinator(2).execute(select + "m[2] = 0x02 AND m CONTAINS KEY 2 ALLOW FILTERING", ALL), row(2));
            node.nodetoolResult("compact", KEYSPACE, "tbl").asserts().success();
            checkIndexes(node, 2);
            node.nodetoolResult("rebuild_index", KEYSPACE, "tbl", "b_idx").asserts().success();
            checkIndexes(node, 2);
            node.nodetoolResult("drain").asserts().success();
            long mark = node.logs().mark();
            restart(cluster, 2, apache, "NONE");
            assertThat(node.logs().grep(mark, "initial index builds").getResult()).isEmpty();
            checkIndexes(node, 2);
            assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE s CONTAINS blobAsInt(0x)")), row(4));
            write(cluster, 3);
            node.nodetoolResult("compact", KEYSPACE, "tbl").asserts().success();
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            checkIndexes(node, 3);
        }
    }

    @Test
    public void testWholeSSTablesBothWays() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> config.set("sstable", Map.of("selected_format", "bti")), apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.dict (k int PRIMARY KEY, v int) WITH compression = {'class': 'ZstdDictionaryCompressor'}"));
            for (String table : new String[]{ "tbl", "dict" })
                cluster.schemaChange(withKeyspace("CREATE INDEX " + table + "_idx ON %s." + table + " (v) USING 'sai'"));

            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            ClusterUtils.awaitGossipSchemaMatch(cluster);
            for (int source = 1; source <= 2; source++)
            {
                IUpgradeableInstance sender = cluster.get(source);
                IUpgradeableInstance receiver = cluster.get(3 - source);
                for (String table : new String[]{ "tbl", "dict" })
                    sender.executeInternal(withKeyspace("INSERT INTO %s." + table + " (k, v) VALUES (?, ?)"), source, source);
                sender.flush(KEYSPACE);
                sender.nodetoolResult("compact", KEYSPACE, "dict").asserts().success();
                long mark = receiver.logs().mark();
                receiver.nodetoolResult("rebuild", "dc0").asserts().success();
                for (String table : new String[]{ "tbl", "dict" })
                {
                    assertThat(receiver.logs().grep(mark, "Started receiving sstable .* table = " + KEYSPACE + "." + table).getResult())
                    .as("whole %s from node %d", table, source).isNotEmpty();
                    assertRows(receiver.executeInternal(withKeyspace("SELECT k FROM %s." + table + " WHERE v = ?"), source), row(source));
                }
            }
        }
    }

    @Test
    public void testFrozenBoundsAfterRollback() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, t frozen<tuple<text, int>>, l frozen<list<int>>)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX t_idx ON %s.tbl (t) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX l_idx ON %s.tbl (full(l)) USING 'sai'"));
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            IUpgradeableInstance node = cluster.get(2);
            // In byte order the shorter string or list comes first. In type order it comes last.
            // Flush enough of each for both data directories to get values in both orders.
            for (int i = 0; i < 8; i++)
            {
                cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (k, t, l) VALUES (?, ('b', " + i + "), [5, " + i + "])"), ALL, 2 * i);
                cluster.coordinator(2).execute(withKeyspace("INSERT INTO %s.tbl (k, t, l) VALUES (?, ('aa', " + i + "), [1, 2, " + i + "])"), ALL, 2 * i + 1);
            }
            node.flush(KEYSPACE);
            node.nodetoolResult("drain").asserts().success();
            long mark = node.logs().mark();
            restart(cluster, 2, apache, "NONE");
            assertThat(node.logs().grep(mark, "initial index builds").getResult()).isEmpty();
            for (int i = 0; i < 8; i++)
            {
                assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE t = ('b', " + i + ")")), row(2 * i));
                assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE t = ('aa', " + i + ")")), row(2 * i + 1));
                assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE l = [5, " + i + "]")), row(2 * i));
                assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE l = [1, 2, " + i + "]")), row(2 * i + 1));
            }
        }
    }

    private void write(UpgradeableCluster cluster, int key)
    {
        String query = "INSERT INTO %s.tbl (k, b, s, m) VALUES (?, 0x0" + key + ", {" + key + "}, {" + key + ": 0x0" + key + "})";
        cluster.coordinator(2).execute(withKeyspace(query), ALL, key);
        cluster.forEach(node -> node.flush(KEYSPACE));
    }

    private void checkIndexes(IUpgradeableInstance node, int count)
    {
        for (int k = 1; k <= count; k++)
        {
            assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE b = 0x0" + k)), row(k));
            assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE s CONTAINS " + k)), row(k));
            assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE m[" + k + "] = 0x0" + k)), row(k));
        }
    }
}
