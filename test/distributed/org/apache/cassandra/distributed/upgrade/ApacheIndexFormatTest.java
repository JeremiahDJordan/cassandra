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

import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.junit.Assume;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_TEST_LAST_VALID_SEGMENTS;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * SSTables whose SAI indexes this build wrote in Apache Cassandra 5.0's format, loaded by an Apache node without
 * building their indexes, and queried there.
 */
public class ApacheIndexFormatTest extends ApacheIndexFormatTestBase
{
    private static final String WIDE = "wide";
    private static final String SKINNY = "skinny";
    // enough for posting lists of several blocks, and several segments, in each sstable
    private static final int PARTITIONS = 500;
    private static final int SKINNY_PARTITIONS = 1500;
    // rows per segment, so that every index has several segments in each sstable
    private static final int SEGMENT_ROWS = 300;

    @Test
    public void testLiteralIndexes() throws Throwable
    {
        Path files;
        try (WithProperties properties = new WithProperties().set(SAI_TEST_LAST_VALID_SEGMENTS, SEGMENT_ROWS))
        {
            files = writeInApacheFormat(ApacheIndexFormatTest::createLiteralSchema, node -> {
                for (int pk = 0; pk < PARTITIONS; pk++)
                {
                    node.executeInternal(withKeyspace("INSERT INTO %s.wide (pk, st) VALUES (?, ?)"), pk, "st" + (pk % 3));
                    for (long ck = 0; ck < 5; ck++)
                        node.executeInternal(withKeyspace("INSERT INTO %s.wide (pk, ck, s, t) VALUES (?, ?, ?, ?)"), pk, ck, "s" + ck, "t" + ck);
                    // a row without live data, which Apache's row ids leave out
                    if (pk % 2 == 0)
                        node.executeInternal(withKeyspace("DELETE FROM %s.wide WHERE pk = ? AND ck = 1"), pk);
                }
                for (int pk = 0; pk < SKINNY_PARTITIONS; pk++)
                {
                    // decimals of a scale other than that of their canonical form (2.5 against 2.50), which Apache
                    // indexes as written
                    String decimal = pk % 3 + ".5";
                    node.executeInternal(withKeyspace("INSERT INTO %s.skinny (pk, s, fl, m, a, se) VALUES (?, ?, [" + decimal + "], {'k': " + decimal + "}, ?, {'x', 'y'})"),
                                         pk, "s" + (pk % 2), "Abc" + (pk % 2));
                }
            }, WIDE, SKINNY);
        }
        // the column completion markers say whether the index is empty, after the header ("aa")
        try (DirectoryStream<Path> markers = Files.newDirectoryStream(files.resolve(WIDE), "*+ColumnComplete.db"))
        {
            for (Path marker : markers)
                assertThat(Files.readAllBytes(marker)[7]).as(marker.toString()).isEqualTo((byte) (marker.toString().contains("+e_idx+") ? 1 : 0));
        }

        loadOnApache(files, ApacheIndexFormatTest::createLiteralSchema, (cluster, node, tableDirs) -> {
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.wide WHERE s = 's1'")))).containsExactlyInAnyOrderElementsOf(pks(PARTITIONS, pk -> pk % 2 == 1));
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.wide WHERE s = 's3'")))).containsExactlyInAnyOrderElementsOf(pks(PARTITIONS, pk -> true));
            assertRows(node.executeInternal(withKeyspace("SELECT pk, ck FROM %s.wide WHERE s = 's3' AND pk = 7")), row(7, 3L));
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.wide WHERE st = 'st1' AND ck = 2 ALLOW FILTERING")))).containsExactlyInAnyOrderElementsOf(pks(PARTITIONS, pk -> pk % 3 == 1));
            assertThat(node.executeInternal(withKeyspace("SELECT pk FROM %s.wide WHERE e = 'e'"))).isEmpty();
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.skinny WHERE s = 's1'")))).containsExactlyInAnyOrderElementsOf(pks(SKINNY_PARTITIONS, pk -> pk % 2 == 1));
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.skinny WHERE fl = [2.5]")))).containsExactlyInAnyOrderElementsOf(pks(SKINNY_PARTITIONS, pk -> pk % 3 == 2));
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.skinny WHERE m['k'] = 2.5")))).containsExactlyInAnyOrderElementsOf(pks(SKINNY_PARTITIONS, pk -> pk % 3 == 2));
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.skinny WHERE a = 'abc1'")))).containsExactlyInAnyOrderElementsOf(pks(SKINNY_PARTITIONS, pk -> pk % 2 == 1));
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.skinny WHERE se CONTAINS 'y'")))).containsExactlyInAnyOrderElementsOf(pks(SKINNY_PARTITIONS, pk -> true));
            // the segments count their terms, two per row for the set
            Object[][] cells = node.executeInternal("SELECT cell_count FROM system_views.sai_sstable_indexes WHERE keyspace_name = ? AND index_name = 'skinny_se'", KEYSPACE);
            long cellCount = 0;
            for (Object[] row : cells)
                cellCount += (long) row[0];
            assertThat(cellCount).isEqualTo(2L * SKINNY_PARTITIONS);


            // Apache builds a new index on the per-sstable components as written, numbering the rows as it does
            Map<String, Object> perSSTableFiles = fileKeys(tableDirs.get(WIDE), ApacheIndexFormatTest::isPerSSTableFile);
            cluster.schemaChange(withKeyspace("CREATE INDEX t_idx ON %s.wide (t) USING 'sai'"));
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> {
                       for (Object[] row : node.executeInternal("SELECT is_queryable FROM system_views.sai_column_indexes WHERE keyspace_name = ? AND index_name = 't_idx'", KEYSPACE))
                       {
                           if (Boolean.TRUE.equals(row[0]))
                               return true;
                       }
                       return false;
                   });
            assertThat(fileKeys(tableDirs.get(WIDE), ApacheIndexFormatTest::isPerSSTableFile)).isEqualTo(perSSTableFiles);
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.wide WHERE t = 't1'")))).containsExactlyInAnyOrderElementsOf(pks(PARTITIONS, pk -> pk % 2 == 1));
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.wide WHERE t = 't4'")))).containsExactlyInAnyOrderElementsOf(pks(PARTITIONS, pk -> true));

            assertRebuildWritesSameBytes(node, WIDE, files.resolve(WIDE), tableDirs.get(WIDE), SEGMENT_ROWS, List.of("s_idx", "st_idx", "e_idx", "t_idx"));
            assertRebuildWritesSameBytes(node, SKINNY, files.resolve(SKINNY), tableDirs.get(SKINNY), SEGMENT_ROWS, List.of("skinny_s", "skinny_fl", "skinny_m", "skinny_a", "skinny_se"));
        }, WIDE, SKINNY);
    }

    @Test
    public void testClusteringWithNullFields() throws Throwable
    {
        Consumer<Consumer<String>> schema = schemaChange -> {
            schemaChange.accept(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            schemaChange.accept(withKeyspace("CREATE TABLE %s.tuples (pk int, ck tuple<int, int>, ck2 frozen<list<tuple<int, int>>>, a text, b text, " +
                                             "m map<int, frozen<tuple<int, int>>>, PRIMARY KEY (pk, ck, ck2)) WITH CLUSTERING ORDER BY (ck DESC, ck2 ASC)"));
            schemaChange.accept(withKeyspace("CREATE INDEX tuples_a ON %s.tuples (a) USING 'sai'"));
            schemaChange.accept(withKeyspace("CREATE INDEX tuples_b ON %s.tuples (b) USING 'sai'"));
            schemaChange.accept(withKeyspace("CREATE INDEX tuples_m ON %s.tuples (ENTRIES(m)) USING 'sai'"));
        };
        Path files = writeInApacheFormat(schema, node -> {
            node.executeInternal(withKeyspace("INSERT INTO %s.tuples (pk, ck, ck2, a, b, m) VALUES (0, (null, 3), [(null, 1)], 'x', 'y', {1: (null, 2)})"));
            node.executeInternal(withKeyspace("INSERT INTO %s.tuples (pk, ck, ck2, a, b, m) VALUES (0, (null, 2), [(null, 1)], 'y', 'x', {1: (null, 3)})"));
            node.executeInternal(withKeyspace("INSERT INTO %s.tuples (pk, ck, ck2, a, b, m) VALUES (0, (null, 1), [(null, 1)], 'x', 'x', {1: (null, 2)})"));
        }, "tuples");
        loadOnApache(files, schema, (cluster, node, tableDirs) -> {
            assertRows(node.executeInternal(withKeyspace("SELECT pk, a, b FROM %s.tuples WHERE a = 'x' AND b = 'x'")), row(0, "x", "x"));
            // map entries whose value is a tuple with a null field
            assertRows(node.executeInternal(withKeyspace("SELECT pk, a, b FROM %s.tuples WHERE m[1] = (null, 3)")), row(0, "y", "x"));
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk FROM %s.tuples WHERE m[1] = (null, 2)")))).hasSize(2);
            assertRebuildWritesSameBytes(node, "tuples", files.resolve("tuples"), tableDirs.get("tuples"), SEGMENT_ROWS, List.of("tuples_a", "tuples_b", "tuples_m"));
        }, "tuples");
    }

    @Test
    public void testIndexOnApacheFilesAfterRowsExpired() throws Throwable
    {
        Consumer<Consumer<String>> schema = schemaChange -> {
            schemaChange.accept(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            schemaChange.accept(withKeyspace("CREATE TABLE %s.expiring (pk int, ck int, a int, b int, PRIMARY KEY (pk, ck))"));
            schemaChange.accept(withKeyspace("CREATE INDEX expiring_a ON %s.expiring (a) USING 'sai'"));
            schemaChange.accept(withKeyspace("CREATE TABLE %s.built (pk int, ck int, st text static, b int, PRIMARY KEY (pk, ck))"));
        };
        String builtIndex = withKeyspace("CREATE INDEX built_b ON %s.built (b) USING 'sai'");
        Path files = temporaryFolder.newFolder().toPath();
        try (UpgradeableCluster cluster = startCluster(1, ApacheIndexFormatTest::oneDataDirectory, apacheVersion()))
        {
            schema.accept(cluster::schemaChange);
            IUpgradeableInstance node = cluster.get(1);
            // Apache's flush numbers the rows that expire before the index on b is built
            for (int ck = 0; ck < 30; ck++)
                node.executeInternal(withKeyspace("INSERT INTO %s.expiring (pk, ck, a, b) VALUES (0, ?, ?, ?) USING TTL " + (ck % 3 == 0 ? 5 : 0)), ck, ck, ck);
            node.nodetoolResult("flush", KEYSPACE, "expiring").asserts().success();
            // Apache's build of an index on the flushed sstable numbers the static rows live then: not that of
            // partition 1, which has expired, nor that of partition 2, which has none
            for (int pk = 0; pk < 3; pk++)
            {
                if (pk < 2)
                    node.executeInternal(withKeyspace("INSERT INTO %s.built (pk, st) VALUES (?, ?) USING TTL " + (pk == 1 ? 2 : 0)), pk, pk == 1 ? "gone" : "live");
                for (int ck = 0; ck < 5; ck++)
                    node.executeInternal(withKeyspace("INSERT INTO %s.built (pk, ck, b) VALUES (?, ?, ?)"), pk, ck, 10 * pk + ck);
            }
            node.nodetoolResult("flush", KEYSPACE, "built").asserts().success();
            Thread.sleep(3000);
            cluster.schemaChange(builtIndex);
            await().atMost(1, TimeUnit.MINUTES).until(() -> Boolean.TRUE.equals(node.executeInternal("SELECT is_queryable FROM system_views.sai_column_indexes WHERE keyspace_name = ? AND index_name = 'built_b'", KEYSPACE)[0][0]));
            assertRows(node.executeInternal(withKeyspace("SELECT pk, ck FROM %s.built WHERE b = 10")), row(1, 0));
            for (String table : new String[]{ "expiring", "built" })
            {
                Path tableFiles = Files.createDirectory(files.resolve(table));
                try (DirectoryStream<Path> paths = Files.newDirectoryStream(tableDir(node.config(), table)))
                {
                    for (Path path : paths)
                    {
                        if (Files.isRegularFile(path))
                            Files.copy(path, tableFiles.resolve(path.getFileName()));
                    }
                }
            }
        }

        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config -> {
                                          config.set("storage_compatibility_mode", "CASSANDRA_5");
                                          oneDataDirectory(config);
                                      })
                                      .start())
        {
            schema.accept(cluster::schemaChange);
            cluster.schemaChange(builtIndex);
            IInvokableInstance node = cluster.get(1);
            Map<String, Path> tableDirs = new HashMap<>();
            for (String table : new String[]{ "expiring", "built" })
                tableDirs.put(table, tableDir(node.config(), table));
            node.shutdown().get();
            for (String table : tableDirs.keySet())
            {
                try (DirectoryStream<Path> paths = Files.newDirectoryStream(files.resolve(table)))
                {
                    for (Path path : paths)
                        Files.copy(path, tableDirs.get(table).resolve(path.getFileName()));
                }
            }
            node.startup();
            await().atMost(1, TimeUnit.MINUTES).until(() -> node.executeInternal(withKeyspace("SELECT ck FROM %s.expiring WHERE a = 0")).length == 0);

            cluster.schemaChange(withKeyspace("CREATE INDEX expiring_b ON %s.expiring (b) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX built_st ON %s.built (st) USING 'sai'"));
            for (String[] index : new String[][]{ { "expiring", "expiring_b" }, { "built", "built_st" } })
            {
                await().atMost(1, TimeUnit.MINUTES).until(() -> node.callOnInstance(() -> {
                    ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(index[0]);
                    return cfs.indexManager.isIndexQueryable(cfs.indexManager.getIndexByName(index[1]));
                }));
            }
            for (int ck = 1; ck < 30; ck++)
            {
                if (ck % 3 != 0)
                    assertRows(node.executeInternal(withKeyspace("SELECT ck FROM %s.expiring WHERE b = ?"), ck), row(ck));
            }
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk, ck FROM %s.built WHERE st = 'live'")))).hasSize(5);
            assertThat(pks(node.executeInternal(withKeyspace("SELECT pk, ck FROM %s.built WHERE st = 'gone'")))).isEmpty();
            for (int pk = 0; pk < 3; pk++)
            {
                for (int ck = 0; ck < 5; ck++)
                    assertRows(node.executeInternal(withKeyspace("SELECT pk, ck FROM %s.built WHERE b = ?"), 10 * pk + ck), row(pk, ck));
            }
        }
    }

    @Test
    public void testIndexCreatedOnApacheAfterRowsExpired() throws Throwable
    {
        Consumer<Consumer<String>> schema = schemaChange -> {
            schemaChange.accept(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            schemaChange.accept(withKeyspace("CREATE TABLE %s.rollback (pk int, ck int, a int, b int, PRIMARY KEY (pk, ck))"));
            schemaChange.accept(withKeyspace("CREATE INDEX rollback_a ON %s.rollback (a) USING 'sai'"));
        };
        // the first row in clustering order, written last, is numbered by the flush in the mode, and expires before the
        // index on b is created after going back to Apache
        Path files = writeInApacheFormat(schema, node -> {
            for (int ck = 1; ck < 10; ck++)
                node.executeInternal(withKeyspace("INSERT INTO %s.rollback (pk, ck, a, b) VALUES (0, ?, ?, ?)"), ck, ck, ck);
            node.executeInternal(withKeyspace("INSERT INTO %s.rollback (pk, ck, a, b) VALUES (0, 0, 0, 0) USING TTL 5"));
            node.flush(KEYSPACE);
            assertRows(node.executeInternal(withKeyspace("SELECT ck FROM %s.rollback WHERE a = 0")), row(0));
        }, "rollback");
        loadOnApache(files, schema, (cluster, node, tableDirs) -> {
            await().atMost(1, TimeUnit.MINUTES).until(() -> node.executeInternal(withKeyspace("SELECT ck FROM %s.rollback WHERE a = 0")).length == 0);
            cluster.schemaChange(withKeyspace("CREATE INDEX rollback_b ON %s.rollback (b) USING 'sai'"));
            await().atMost(1, TimeUnit.MINUTES).until(() -> node.callOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("rollback");
                return cfs.indexManager.isIndexQueryable(cfs.indexManager.getIndexByName("rollback_b"));
            }));

            List<Integer> wrong = new ArrayList<>();
            for (int ck = 1; ck < 10; ck++)
            {
                Object[][] rows = node.executeInternal(withKeyspace("SELECT ck FROM %s.rollback WHERE b = ?"), ck);
                if (rows.length != 1 || !Integer.valueOf(ck).equals(rows[0][0]))
                    wrong.add(ck);
            }
            // Apache's partial build numbers the rows by their liveness when it runs: wrong rows until the rewrite
            if (apacheVersion().version.isLowerThanOrEqualTo("5.0.9"))
                assertThat(wrong).isNotEmpty();
            else
                Assume.assumeFalse("Partial index builds number rows as flush does on " + apacheVersion().version, wrong.isEmpty());

            node.nodetoolResult("upgradesstables", "-a", KEYSPACE, "rollback").asserts().success();
            for (int ck = 1; ck < 10; ck++)
            {
                assertRows(node.executeInternal(withKeyspace("SELECT ck FROM %s.rollback WHERE a = ?"), ck), row(ck));
                assertRows(node.executeInternal(withKeyspace("SELECT ck FROM %s.rollback WHERE b = ?"), ck), row(ck));
            }
        }, "rollback");
    }

    private static void createLiteralSchema(Consumer<String> schemaChange)
    {
        schemaChange.accept(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.wide (pk int, ck bigint, st text static, s text, t text, e text, PRIMARY KEY (pk, ck))"));
        schemaChange.accept(withKeyspace("CREATE INDEX s_idx ON %s.wide (s) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX st_idx ON %s.wide (st) USING 'sai'"));
        // an index without values
        schemaChange.accept(withKeyspace("CREATE INDEX e_idx ON %s.wide (e) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.skinny (pk int PRIMARY KEY, s text, fl frozen<list<decimal>>, m map<text, decimal>, a text, se set<text>)"));
        schemaChange.accept(withKeyspace("CREATE INDEX skinny_s ON %s.skinny (s) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX skinny_fl ON %s.skinny (FULL(fl)) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX skinny_m ON %s.skinny (ENTRIES(m)) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX skinny_a ON %s.skinny (a) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}"));
        schemaChange.accept(withKeyspace("CREATE INDEX skinny_se ON %s.skinny (se) USING 'sai'"));
    }

    // the per-sstable SAI files are named ...-SAI+aa+<component>, the per-index ones have the index name too
    private static boolean isPerSSTableFile(String name)
    {
        return name.contains("-SAI+aa+") && name.split("\\+").length == 3;
    }
}
