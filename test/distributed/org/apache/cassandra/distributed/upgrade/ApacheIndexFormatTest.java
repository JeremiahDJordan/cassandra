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

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.IntPredicate;
import java.util.function.Predicate;

import com.google.common.collect.Maps;

import org.apache.commons.lang3.ArrayUtils;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.Hex;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MINIMUM_POSTINGS_LEAVES;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_TEST_LAST_VALID_SEGMENTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_ENABLE_NVQ;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.apacheVersion;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * SSTables whose SAI indexes this build wrote in Apache Cassandra 5.0's format, loaded by an Apache node without
 * building their indexes, and queried there.
 */
public class ApacheIndexFormatTest extends UpgradeTestBase
{
    private static final String WIDE = "wide";
    private static final String SKINNY = "skinny";
    // the numeric types Apache indexes with a balanced tree, in two tables of fewer than 10 indexes each
    private static final String NUMBERS = "numbers";
    private static final String OTHERS = "others";
    // a bigint clustering column in descending order, which Apache indexes unreversed
    private static final String DESCENDING = "descending";
    private static final String[] NUMERIC_TABLES = { NUMBERS, OTHERS, DESCENDING };
    private static final Map<String, List<String>> NUMERIC_COLUMNS = Map.of(NUMBERS, List.of("i", "bi", "si", "ti", "vi", "d", "f"),
                                                                            OTHERS, List.of("db", "dt", "tm", "ts", "ip", "u"),
                                                                            DESCENDING, List.of("ck"));
    // enough for posting lists of several blocks, and several segments, in each sstable
    private static final int PARTITIONS = 500;
    private static final int SKINNY_PARTITIONS = 1500;
    // rows per segment, so that every index has several segments in each sstable
    private static final int SEGMENT_ROWS = 300;
    // enough for numeric segments of several leaf blocks of 1024 values, and posting lists of internal nodes
    private static final int NUMERIC_ROWS = 36000;
    private static final int NUMERIC_SEGMENT_ROWS = 10000;
    private static final int MIDDLE = NUMERIC_ROWS / 2;
    private static final int VARINT_AS_WRITTEN = 7;
    private static final String VECTORS = "vectors";
    private static final int VECTOR_ROWS = 6000;
    private static final int VECTOR_DIMENSION = 16;
    private static final int VECTOR_SEGMENT_ROWS = 1500;

    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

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
                       String query = "SELECT is_queryable FROM system_views.sai_column_indexes " +
                                      "WHERE keyspace_name = ? AND index_name = 't_idx'";
                       for (Object[] row : node.executeInternal(query, KEYSPACE))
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
            upgrade(node);
            await().atMost(1, TimeUnit.MINUTES).until(() -> node.executeInternal(withKeyspace("SELECT ck FROM %s.expiring WHERE a = 0")).length == 0);

            cluster.schemaChange(withKeyspace("CREATE INDEX expiring_b ON %s.expiring (b) USING 'sai'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX built_st ON %s.built (st) USING 'sai'"));
            for (String[] index : new String[][]{ { "expiring", "expiring_b" }, { "built", "built_st" } })
            {
                await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) node).callOnInstance(() -> {
                    ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(index[0]);
                    return cfs.indexManager.isIndexQueryable(cfs.indexManager.getIndexByName(index[1]));
                }));
                String marker = "*-SAI+aa+" + index[1] + "+ColumnComplete.db";
                try (DirectoryStream<Path> files = Files.newDirectoryStream(tableDir(node.config(), index[0]), marker))
                {
                    assertThat(files.iterator().hasNext()).as(marker).isTrue();
                }
            }

            // Open the Apache components written by this node again without rebuilding them.
            long mark = node.logs().mark();
            node.shutdown().get();
            node.startup();
            assertCassandra5Mode(node);
            assertThat(node.logs().grep(mark, "initial index builds").getResult()).isEmpty();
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

    private static void upgrade(IUpgradeableInstance node) throws Throwable
    {
        node.shutdown().get();
        useCassandra5Mode(node);
        node.setVersion(ApacheMixedClusterTestBase.CURRENT);
        node.startup();
        assertCassandra5Mode(node);
    }

    @Test
    public void testNumericIndexes() throws Throwable
    {
        // posting lists for the internal nodes with two leaves or more below them, rather than 64, here and on Apache
        try (WithProperties properties = new WithProperties().set(SAI_TEST_LAST_VALID_SEGMENTS, NUMERIC_SEGMENT_ROWS)
                                                             .set(SAI_MINIMUM_POSTINGS_LEAVES, 2))
        {
            Path files = writeInApacheFormat(ApacheIndexFormatTest::createNumericSchema,
                                             node -> node.runOnInstance(ApacheIndexFormatTest::writeNumericRows), NUMERIC_TABLES);
            loadOnApache(files, ApacheIndexFormatTest::createNumericSchema, (cluster, node, tableDirs) -> checkNumericIndexes(node, files, tableDirs), NUMERIC_TABLES);
        }
    }

    private static void writeNumericRows()
    {
        String numbers = withKeyspace("INSERT INTO %s.numbers (pk, i, bi, si, ti, vi, d, f) VALUES (?, ?, ?, ?, ?, ?, ?, ?)");
        String others = withKeyspace("INSERT INTO %s.others (pk, db, dt, tm, ts, ip, u) VALUES (?, ?, ?, ?, ?, ?, ?)");
        String descending = withKeyspace("INSERT INTO %s.descending (pk, ck) VALUES (?, ?)");
        int firstDay = Integer.MIN_VALUE + (int) LocalDate.of(2020, 1, 1).toEpochDay();
        for (int pk = 0; pk < NUMERIC_ROWS; pk++)
        {
            int n = pk - MIDDLE;
            // Keep the redundant sign byte of the varint in this row.
            ByteBuffer varint = ByteBuffer.wrap(pk == VARINT_AS_WRITTEN ? new byte[]{ -1, -128 }
                                                                        : BigInteger.valueOf(n).multiply(BigInteger.TEN.pow(25)).toByteArray());
            QueryProcessor.executeInternal(numbers, pk, n, n * 1_000_000_000L, (short) n, (byte) (pk % 256 - 128),
                                           varint, BigDecimal.valueOf(n, 2), n + 0.5f);
            ByteBuffer ip = ByteBuffer.wrap(new byte[]{ 10, 0, (byte) (pk / 256), (byte) pk });
            QueryProcessor.executeInternal(others, pk, n * 1.25, firstDay + pk, LocalTime.ofSecondOfDay(pk).toNanoOfDay(),
                                           new Date(pk * 1000L), ip, new UUID(pk, pk));
            QueryProcessor.executeInternal(descending, pk, (long) n);
        }
    }

    private static void checkNumericIndexes(IInvokableInstance node, Path files, Map<String, Path> tableDirs) throws Throwable
    {
        // a value of each column, and ranges across several leaf blocks and segments
        int value = 21000;
        for (String table : NUMERIC_TABLES)
        {
            List<String> columns = NUMERIC_COLUMNS.get(table);
            List<String> values = numericValues(table, value);
            for (int c = 0; c < columns.size(); c++)
            {
                IntPredicate expected = columns.get(c).equals("ti") ? pk -> pk % 256 == value % 256 : pk -> pk == value;
                assertNumericRows(node, table, columns.get(c) + " = " + values.get(c), expected);
            }
        }
        assertNumericRows(node, NUMBERS, "i >= -10000 AND i < 10000", pk -> pk >= MIDDLE - 10000 && pk < MIDDLE + 10000);
        assertNumericRows(node, NUMBERS, "bi >= -5000000000000 AND bi < 7000000000000", pk -> pk >= MIDDLE - 5000 && pk < MIDDLE + 7000);
        assertNumericRows(node, NUMBERS, "si >= -17000 AND si <= 0", pk -> pk >= MIDDLE - 17000 && pk <= MIDDLE);
        assertNumericRows(node, NUMBERS, "ti >= 0 AND ti < 10", pk -> pk % 256 >= 128 && pk % 256 < 138);
        assertNumericRows(node, NUMBERS, "vi >= -50000000000000000000000000000 AND vi < 120000000000000000000000000000", pk -> pk >= MIDDLE - 5000 && pk < MIDDLE + 12000 || pk == VARINT_AS_WRITTEN);
        assertNumericRows(node, NUMBERS, "d >= -125.0 AND d < 32.5", pk -> pk >= MIDDLE - 12500 && pk < MIDDLE + 3250);
        assertNumericRows(node, NUMBERS, "f > -100.0 AND f < 100.0", pk -> pk >= MIDDLE - 100 && pk < MIDDLE + 100);
        assertNumericRows(node, OTHERS, "db >= -10000.0 AND db <= 2500.0", pk -> pk >= MIDDLE - 8000 && pk <= MIDDLE + 2000);
        assertNumericRows(node, OTHERS, "dt >= '2020-02-01' AND dt < '2021-01-01'", pk -> pk >= 31 && pk < 366);
        assertNumericRows(node, OTHERS, "tm >= '01:00:00' AND tm < '05:00:00'", pk -> pk >= 3600 && pk < 18000);
        assertNumericRows(node, OTHERS, "ts >= 5000000 AND ts < 29000000", pk -> pk >= 5000 && pk < 29000);
        assertNumericRows(node, OTHERS, "ip >= '10.0.10.0' AND ip < '10.0.100.0'", pk -> pk >= 10 * 256 && pk < 100 * 256);
        assertNumericRows(node, DESCENDING, "ck >= -100 AND ck < 50", pk -> pk >= MIDDLE - 100 && pk < MIDDLE + 50);

        for (String table : NUMERIC_TABLES)
        {
            List<String> indexes = new ArrayList<>();
            for (String column : NUMERIC_COLUMNS.get(table))
                indexes.add(table + '_' + column);
            assertRebuildWritesSameBytes(node, table, files.resolve(table), tableDirs.get(table), NUMERIC_SEGMENT_ROWS, indexes);
        }
    }

    /**
     * Checks that Apache rebuilds the indexes, with segments of the same rows, into the bytes this build wrote: the
     * files staged in {@code stagedDir}, which the rebuild replaces in {@code tableDir}.
     */
    private static void assertRebuildWritesSameBytes(IInvokableInstance node, String table, Path stagedDir, Path tableDir, long segmentRows, List<String> indexes) throws Throwable
    {
        node.runOnInstance(() -> {
            try
            {
                Class.forName("org.apache.cassandra.index.sai.disk.v1.segment.SegmentBuilder")
                     .getMethod("updateLastValidSegmentRowId", long.class)
                     .invoke(null, segmentRows);
            }
            catch (ReflectiveOperationException e)
            {
                throw new RuntimeException(e);
            }
        });
        Map<String, String> written = saiFiles(stagedDir);
        Map<String, Object> keys = fileKeys(tableDir, written.keySet()::contains);
        for (String index : indexes)
            node.nodetoolResult("rebuild_index", KEYSPACE, table, index).asserts().success();

        Map<String, String> rebuilt = saiFiles(tableDir);
        rebuilt.keySet().retainAll(written.keySet());
        assertThat(Maps.difference(written, rebuilt).entriesDiffering().keySet()).as("files rewritten differently").isEmpty();
        assertThat(rebuilt.keySet()).as("files rewritten").isEqualTo(written.keySet());
        Map<String, Object> rebuiltKeys = fileKeys(tableDir, written.keySet()::contains);
        assertThat(keys.keySet()).as("files replaced").allMatch(name -> !keys.get(name).equals(rebuiltKeys.get(name)));
    }

    /**
     * The checksums of the SAI files in {@code directory}, by name.
     */
    private static Map<String, String> saiFiles(Path directory) throws IOException, NoSuchAlgorithmException
    {
        Map<String, String> files = new TreeMap<>();
        try (DirectoryStream<Path> paths = Files.newDirectoryStream(directory))
        {
            for (Path path : paths)
            {
                if (path.getFileName().toString().contains("-SAI+"))
                    files.put(path.getFileName().toString(), Hex.bytesToHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path))));
            }
        }
        assertThat(files).isNotEmpty();
        return files;
    }

    @Test
    public void testVectorIndexes() throws Throwable
    {
        Random random = new Random(42);
        float[][] vectors = new float[VECTOR_ROWS][VECTOR_DIMENSION];
        // vectors of other lengths than 1, for the dot product
        float[][] products = new float[VECTOR_ROWS][VECTOR_DIMENSION];
        for (int pk = 0; pk < VECTOR_ROWS; pk++)
        {
            for (int d = 0; d < VECTOR_DIMENSION; d++)
            {
                vectors[pk][d] = random.nextFloat();
                products[pk][d] = 1 + 4 * random.nextFloat();
            }
            // rows sharing a vector
            if (pk % 10 == 5)
                vectors[pk] = vectors[pk - 1];
        }

        // segments of more and fewer vectors than Apache compresses (1024), and NVQ enabled for our formats
        try (WithProperties properties = new WithProperties().set(SAI_TEST_LAST_VALID_SEGMENTS, VECTOR_SEGMENT_ROWS)
                                                             .set(SAI_VECTOR_ENABLE_NVQ, true))
        {
            Path files = writeInApacheFormat(ApacheIndexFormatTest::createVectorSchema, node -> {
                for (int pk = 0; pk < VECTOR_ROWS; pk++)
                {
                    String s = pk % 2 == 0 ? "'a'" : "'b'";
                    // a live row without vectors
                    if (pk % 10 == 7)
                        node.executeInternal(withKeyspace("INSERT INTO %s.vectors (pk, s) VALUES (" + pk + ", " + s + ')'));
                    else
                        node.executeInternal(withKeyspace("INSERT INTO %s.vectors (pk, s, v, p) VALUES (" + pk + ", " + s + ", " +
                                                          vectorLiteral(vectors[pk]) + ", " + vectorLiteral(products[pk]) + ')'));
                    // a row without live data, which Apache's row ids leave out
                    if (pk % 10 == 3)
                        node.executeInternal(withKeyspace("DELETE FROM %s.vectors WHERE pk = " + pk));
                    // the files Apache loads are those of a compaction of two sstables
                    if (pk == VECTOR_ROWS / 2)
                        node.flush(KEYSPACE);
                }
                node.flush(KEYSPACE);
                node.forceCompact(KEYSPACE, VECTORS);
                // the files of the compacted sstables are gone before the table's files are copied
                node.runOnInstance(() -> LifecycleTransaction.waitForDeletions());
            }, VECTORS);

            loadOnApache(files, ApacheIndexFormatTest::createVectorSchema, (cluster, node, tableDirs) -> {
                for (int pk = 0; pk < VECTOR_ROWS; pk += 97)
                {
                    String query = vectorLiteral(vectors[pk]);
                    // each live row with a vector is its own nearest neighbour, or that of the row sharing its vector
                    Object[][] rows = node.executeInternal(withKeyspace("SELECT pk FROM %s.vectors ORDER BY v ANN OF " + query + " LIMIT 10"));
                    assertThat(pks(rows)).hasSize(10).doesNotHaveDuplicates().noneMatch(key -> (int) key % 10 == 3 || (int) key % 10 == 7);
                    if (pk % 10 != 3 && pk % 10 != 7)
                        assertThat(rows[0][0]).as("nearest to the vector of %d", pk).isIn(pk, pk % 10 == 4 ? pk + 1 : pk % 10 == 5 ? pk - 1 : pk);
                    // both rows sharing a vector
                    if (pk % 10 == 4 || pk % 10 == 5)
                        assertThat(pks(rows)).contains(pk, pk % 10 == 4 ? pk + 1 : pk - 1);

                    rows = node.executeInternal(withKeyspace("SELECT pk FROM %s.vectors WHERE s = 'a' ORDER BY v ANN OF " + query + " LIMIT 10"));
                    assertThat(pks(rows)).hasSize(10).doesNotHaveDuplicates().allMatch(key -> (int) key % 2 == 0);
                    if (pk % 2 == 0)
                        assertThat(rows[0][0]).as("nearest even row to the vector of %d", pk).isEqualTo(pk);

                    // the first row by dot product is among the ten that are
                    float[] product = products[pk];
                    rows = node.executeInternal(withKeyspace("SELECT pk FROM %s.vectors ORDER BY p ANN OF " + vectorLiteral(product) + " LIMIT 10"));
                    List<Integer> candidates = new ArrayList<>();
                    for (int key = 0; key < VECTOR_ROWS; key++)
                    {
                        if (key % 10 != 3 && key % 10 != 7)
                            candidates.add(key);
                    }
                    candidates.sort((x, y) -> Float.compare(dot(products[y], product), dot(products[x], product)));
                    List<Integer> best = candidates.subList(0, 10);
                    assertThat(pks(rows)).hasSize(10).doesNotHaveDuplicates().noneMatch(key -> (int) key % 10 == 3 || (int) key % 10 == 7);
                    assertThat(rows[0][0]).as("first by dot product with the vector of %d", pk).isIn(best);
                }
            }, VECTORS);
        }
    }

    private static final int COMPOSITE_ROWS = 900;

    private static void createCompositeSchema(Consumer<String> schemaChange)
    {
        schemaChange.accept(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
        schemaChange.accept(withKeyspace("CREATE TYPE %s.udt (a int, b text)"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.mixed (pk int, ck text, ck2 int, b boolean, tu timeuuid, mk map<text, int>, l list<int>, " +
                                         "t frozen<tuple<int, text>>, u frozen<udt>, PRIMARY KEY (pk, ck, ck2)) " +
                                         "WITH CLUSTERING ORDER BY (ck DESC, ck2 DESC)"));
        schemaChange.accept(withKeyspace("CREATE INDEX mixed_ck ON %s.mixed (ck) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX mixed_ck2 ON %s.mixed (ck2) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX mixed_b ON %s.mixed (b) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX mixed_tu ON %s.mixed (tu) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX mixed_mk ON %s.mixed (KEYS(mk)) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX mixed_mv ON %s.mixed (VALUES(mk)) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX mixed_l ON %s.mixed (l) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX mixed_t ON %s.mixed (t) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX mixed_u ON %s.mixed (u) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.comp (p1 int, p2 text, ck inet, ck2 varint, ck3 decimal, ck4 timestamp, st int static, v int, n text, " +
                                         "PRIMARY KEY ((p1, p2), ck, ck2, ck3, ck4)) " +
                                         "WITH CLUSTERING ORDER BY (ck ASC, ck2 DESC, ck3 DESC, ck4 DESC)"));
        schemaChange.accept(withKeyspace("CREATE INDEX comp_p2 ON %s.comp (p2) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX comp_ck ON %s.comp (ck) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX comp_ck2 ON %s.comp (ck2) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX comp_ck3 ON %s.comp (ck3) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX comp_ck4 ON %s.comp (ck4) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX comp_st ON %s.comp (st) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX comp_v ON %s.comp (v) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX comp_n ON %s.comp (n) USING 'sai' WITH OPTIONS = {'normalize': 'true', 'ascii': 'true', 'case_sensitive': 'false'}"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.euclid (pk int PRIMARY KEY, e vector<float, 3>)"));
        schemaChange.accept(withKeyspace("CREATE INDEX euclid_e ON %s.euclid (e) USING 'sai' WITH OPTIONS = {'similarity_function': 'euclidean'}"));
    }

    private static String timeuuid(int i)
    {
        return String.format("%08x-0000-1000-8000-00805f9b34fb", i);
    }

    private static void assertIndexedRows(IInvokableInstance node, String table, String column, String restriction, IntPredicate expected)
    {
        Object[][] rows = node.executeInternal(withKeyspace("SELECT " + column + " FROM %s." + table + " WHERE " + restriction));
        assertThat(pks(rows)).as(restriction).containsExactlyInAnyOrderElementsOf(pks(COMPOSITE_ROWS, expected));
    }

    @Test
    public void testCompositeKeysAndCollections() throws Throwable
    {
        Path files;
        try (WithProperties properties = new WithProperties().set(SAI_TEST_LAST_VALID_SEGMENTS, SEGMENT_ROWS))
        {
            files = writeInApacheFormat(ApacheIndexFormatTest::createCompositeSchema, node -> {
                for (int i = 0; i < COMPOSITE_ROWS; i++)
                {
                    node.executeInternal(withKeyspace("INSERT INTO %s.mixed (pk, ck, ck2, b, tu, mk, l, t, u) VALUES (" + (i % 30) + ", 'c" + String.format("%02d", i / 30) + "', " + i + ", " +
                                                      (i % 2 == 0) + ", " + timeuuid(i) + ", {'k" + (i % 5) + "': " + (i % 7) + "}, [" + (i % 4) + ", " + (100 + i % 3) + "], " +
                                                      "(" + (i % 10 == 9 ? "null" : Integer.toString(i % 6)) + ", 't" + (i % 2) + "'), {a: " + (i % 5) + ", b: 'u'})"));
                    int n = i - COMPOSITE_ROWS / 2;
                    node.executeInternal(withKeyspace("INSERT INTO %s.comp (p1, p2, ck, ck2, ck3, ck4, st, v, n) VALUES (" + (i % 10) + ", 'p" + (i % 4) + "', '10.0." + (i / 256) + '.' + (i % 256) + "', " +
                                                      BigInteger.valueOf(n).multiply(BigInteger.TEN.pow(22)) + ", " + BigDecimal.valueOf(n, 2).toPlainString() + ", " + (i * 1000L) + ", " +
                                                      ((i % 10) * 10 + i % 4) + ", " + i + ", '" + (i % 3 == 0 ? "\u00c9t\u00e9" : "Hiver") + (i % 5) + "')"));
                }
                for (int pk = 0; pk < 50; pk++)
                    node.executeInternal(withKeyspace("INSERT INTO %s.euclid (pk, e) VALUES (" + pk + ", [" + pk + ".0, " + (pk % 7) + ".5, " + (-pk) + ".25])"));
            }, "mixed", "comp", "euclid");
        }

        loadOnApache(files, ApacheIndexFormatTest::createCompositeSchema, (cluster, node, tableDirs) -> {
            checkCompositeIndexes(node);
            assertRebuildWritesSameBytes(node, "mixed", files.resolve("mixed"), tableDirs.get("mixed"), SEGMENT_ROWS,
                                         List.of("mixed_ck", "mixed_ck2", "mixed_b", "mixed_tu", "mixed_mk", "mixed_mv", "mixed_l", "mixed_t", "mixed_u"));
            assertRebuildWritesSameBytes(node, "comp", files.resolve("comp"), tableDirs.get("comp"), SEGMENT_ROWS,
                                         List.of("comp_p2", "comp_ck", "comp_ck2", "comp_ck3", "comp_ck4", "comp_st", "comp_v", "comp_n"));
            checkCompositeIndexes(node);

            Object[][] nearest = node.executeInternal(withKeyspace("SELECT pk FROM %s.euclid ORDER BY e ANN OF [20.0, 6.5, -20.25] LIMIT 3"));
            assertThat(nearest.length).isEqualTo(3);
            assertThat(nearest[0][0]).isEqualTo(20);
        }, "mixed", "comp", "euclid");
    }

    private static void checkCompositeIndexes(IInvokableInstance node)
    {
        assertIndexedRows(node, "mixed", "ck2", "ck = 'c05'", i -> i / 30 == 5);
        assertIndexedRows(node, "mixed", "ck2", "ck2 = 77", i -> i == 77);
        assertIndexedRows(node, "mixed", "ck2", "ck2 > 880", i -> i > 880);
        assertIndexedRows(node, "mixed", "ck2", "ck2 <= 310 AND ck2 >= 290", i -> i <= 310 && i >= 290);
        assertIndexedRows(node, "mixed", "ck2", "b = true", i -> i % 2 == 0);
        assertIndexedRows(node, "mixed", "ck2", "b = false", i -> i % 2 == 1);
        assertIndexedRows(node, "mixed", "ck2", "tu = " + timeuuid(123), i -> i == 123);
        assertIndexedRows(node, "mixed", "ck2", "mk CONTAINS KEY 'k3'", i -> i % 5 == 3);
        assertIndexedRows(node, "mixed", "ck2", "mk CONTAINS 4", i -> i % 7 == 4);
        assertIndexedRows(node, "mixed", "ck2", "l CONTAINS 101", i -> i % 3 == 1);
        assertIndexedRows(node, "mixed", "ck2", "l CONTAINS 2", i -> i % 4 == 2);
        assertIndexedRows(node, "mixed", "ck2", "t = (3, 't1')", i -> i % 6 == 3 && i % 10 != 9);
        assertIndexedRows(node, "mixed", "ck2", "t = (null, 't1')", i -> i % 10 == 9);
        assertIndexedRows(node, "mixed", "ck2", "u = {a: 2, b: 'u'}", i -> i % 5 == 2);

        int half = COMPOSITE_ROWS / 2;
        assertIndexedRows(node, "comp", "v", "p2 = 'p1'", i -> i % 4 == 1);
        assertIndexedRows(node, "comp", "v", "ck = '10.0.1.5'", i -> i == 261);
        assertIndexedRows(node, "comp", "v", "ck2 = " + BigInteger.valueOf(3).multiply(BigInteger.TEN.pow(22)), i -> i == half + 3);
        assertIndexedRows(node, "comp", "v", "ck2 < " + BigInteger.valueOf(-440).multiply(BigInteger.TEN.pow(22)), i -> i - half < -440);
        assertIndexedRows(node, "comp", "v", "ck3 = 1.23", i -> i == half + 123);
        assertIndexedRows(node, "comp", "v", "ck3 >= 4.00", i -> i - half >= 400);
        assertIndexedRows(node, "comp", "v", "ck4 = 5000", i -> i == 5);
        assertIndexedRows(node, "comp", "v", "ck4 < 10000", i -> i < 10);
        assertIndexedRows(node, "comp", "v", "ck4 > 890000", i -> i > 890);
        assertIndexedRows(node, "comp", "v", "st = 31", i -> i % 10 == 3 && i % 4 == 1);
        assertIndexedRows(node, "comp", "v", "v = 5", i -> i == 5);
        assertIndexedRows(node, "comp", "v", "v >= 600 AND v < 700", i -> i >= 600 && i < 700);
        assertIndexedRows(node, "comp", "v", "n = 'ete3'", i -> i % 3 == 0 && i % 5 == 3);
        assertIndexedRows(node, "comp", "v", "n = 'HIVER1'", i -> i % 3 != 0 && i % 5 == 1);
    }

    private static void assertNumericRows(IInvokableInstance node, String table, String restriction, IntPredicate expected)
    {
        String query = withKeyspace("SELECT pk FROM %s." + table + " WHERE " + restriction);
        List<Integer> actual = node.callOnInstance(() -> {
            List<Integer> keys = new ArrayList<>();
            try
            {
                // Apache 5.0 takes a row count here, while this build takes a PageSize.
                UntypedResultSet rows = (UntypedResultSet) QueryProcessor.class.getMethod("executeInternalWithPaging", String.class, int.class, Object[].class)
                                                                               .invoke(null, query, 1000, new Object[0]);
                for (UntypedResultSet.Row row : rows)
                    keys.add(row.getInt("pk"));
            }
            catch (ReflectiveOperationException e)
            {
                throw new RuntimeException(e);
            }
            keys.sort(null);
            return keys;
        });
        assertThat(actual).as(restriction).isEqualTo(pks(NUMERIC_ROWS, expected));
    }

    /**
     * The values of the columns of {@code table} of the row {@code pk}, as CQL literals in the order of
     * {@link #NUMERIC_COLUMNS}.
     */
    private static List<String> numericValues(String table, int pk)
    {
        int n = pk - MIDDLE;
        if (table.equals(DESCENDING))
            return List.of(Integer.toString(n));
        if (table.equals(NUMBERS))
            return List.of(Integer.toString(n),
                           Long.toString(n * 1_000_000_000L),
                           Integer.toString(n),
                           Integer.toString(pk % 256 - 128),
                           // a varint with a redundant sign byte, which Apache indexes as written
                           pk == VARINT_AS_WRITTEN ? "blobAsVarint(0xff80)" : BigInteger.valueOf(n).multiply(BigInteger.TEN.pow(25)).toString(),
                           BigDecimal.valueOf(n, 2).toPlainString(),
                           Double.toString(n + 0.5));
        return List.of(Double.toString(n * 1.25),
                       "'" + LocalDate.of(2020, 1, 1).plusDays(pk) + "'",
                       "'" + LocalTime.ofSecondOfDay(pk).format(DateTimeFormatter.ISO_LOCAL_TIME) + "'",
                       Long.toString(pk * 1000L),
                       "'10.0." + pk / 256 + '.' + pk % 256 + "'",
                       new UUID(pk, pk).toString());
    }

    /**
     * Writes sstables of the tables in Apache Cassandra's SAI format on a node of this build in
     * storage_compatibility_mode CASSANDRA_5, and copies the files of each table to its own directory, whose TOCs
     * list exactly their files.
     */
    private Path writeInApacheFormat(Consumer<Consumer<String>> schema, Consumer<IInvokableInstance> write, String... tables) throws Throwable
    {
        Path files = temporaryFolder.newFolder().toPath();
        try (UpgradeableCluster cluster = startCluster(1, ApacheIndexFormatTest::oneDataDirectory, apacheVersion()))
        {
            upgrade(cluster.get(1));
            IInvokableInstance node = (IInvokableInstance) cluster.get(1);
            schema.accept(cluster::schemaChange);
            // the copied directories hold only the files of live sstables
            cluster.get(1).nodetoolResult("disableautocompaction", KEYSPACE).asserts().success();
            write.accept(node);
            cluster.get(1).flush(KEYSPACE);

            for (String table : tables)
            {
                Path tableFiles = Files.createDirectory(files.resolve(table));
                List<String> dirs = node.callOnInstance(() -> {
                    List<String> paths = new ArrayList<>();
                    for (File dir : Keyspace.open(KEYSPACE).getColumnFamilyStore(table).getDirectories().getCFDirectories())
                        paths.add(dir.absolutePath());
                    return paths;
                });
                for (String dir : dirs)
                {
                    try (DirectoryStream<Path> paths = Files.newDirectoryStream(Paths.get(dir)))
                    {
                        for (Path path : paths)
                        {
                            if (Files.isRegularFile(path))
                                Files.copy(path, tableFiles.resolve(path.getFileName()));
                        }
                    }
                }
                assertTableOfContentsListsFiles(tableFiles);
            }
        }
        return files;
    }

    private static Path tableDir(IInstanceConfig config, String table) throws IOException
    {
        try (DirectoryStream<Path> dirs = Files.newDirectoryStream(Paths.get(((String[]) config.get("data_file_directories"))[0], KEYSPACE)))
        {
            for (Path dir : dirs)
            {
                if (dir.getFileName().toString().startsWith(table + '-'))
                    return dir;
            }
        }
        throw new NoSuchElementException("No directory of table " + table);
    }

    /**
     * Starts an Apache Cassandra node with the schema, stops it, copies the files of each table to its directory,
     * restarts it, checks that it built no index and that the checksums of the index files are valid, then runs the
     * checks.
     */
    private static void loadOnApache(Path files, Consumer<Consumer<String>> schema, ApacheChecks checks, String... tables) throws Throwable
    {
        // the Apache node loads the validation below from this build's test classes, after its own classes
        Versions.Version apache = apacheVersion();
        URL testClasses = ApacheIndexFormatTest.class.getProtectionDomain().getCodeSource().getLocation();
        Versions.Version apacheWithTests = new Versions.Version(apache.version, ArrayUtils.add(apache.classpath, testClasses));
        try (UpgradeableCluster cluster = startCluster(1, config -> oneDataDirectory(config.set("uuid_sstable_identifiers_enabled", true)), apacheWithTests))
        {
            schema.accept(cluster::schemaChange);
            IInvokableInstance node = (IInvokableInstance) cluster.get(1);
            Map<String, Path> tableDirs = new HashMap<>();
            for (String table : tables)
                tableDirs.put(table, tableDir(node.config(), table));
            long mark = node.logs().mark();
            node.shutdown().get();
            // the sstables, with their index files, as a node of this build writes them
            for (String table : tables)
            {
                try (DirectoryStream<Path> paths = Files.newDirectoryStream(files.resolve(table)))
                {
                    for (Path path : paths)
                        Files.copy(path, tableDirs.get(table).resolve(path.getFileName()));
                }
            }
            Map<String, Map<String, Object>> keys = new HashMap<>();
            for (String table : tables)
                keys.put(table, fileKeys(tableDirs.get(table), name -> name.contains("-SAI+")));
            node.startup();

            assertThat(node.logs().grep(mark, "initial index builds").getResult()).isEmpty();
            for (String table : tables)
                assertThat(fileKeys(tableDirs.get(table), name -> name.contains("-SAI+"))).as("index files of %s kept", table).isEqualTo(keys.get(table));
            for (String table : tables)
            {
                assertThat(node.callOnInstance(() -> {
                    ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(table);
                    return cfs.indexManager.validateSSTableAttachedIndexes(cfs.getLiveSSTables(), true, true);
                })).isTrue();
            }
            checks.check(cluster, node, tableDirs);
        }
    }

    // which vector indexes require, on Apache and in the mode
    private static void oneDataDirectory(IInstanceConfig config)
    {
        config.set("data_file_directories", new String[]{ ((String[]) config.get("data_file_directories"))[0] });
    }

    private interface ApacheChecks
    {
        void check(UpgradeableCluster cluster, IInvokableInstance node, Map<String, Path> tableDirs) throws Throwable;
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

    private static void createVectorSchema(Consumer<String> schemaChange)
    {
        schemaChange.accept(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.vectors (pk int PRIMARY KEY, s text, v vector<float, " + VECTOR_DIMENSION + ">, " +
                                         "p vector<float, " + VECTOR_DIMENSION + ">)"));
        schemaChange.accept(withKeyspace("CREATE INDEX vectors_s ON %s.vectors (s) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX vectors_v ON %s.vectors (v) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX vectors_p ON %s.vectors (p) USING 'sai' WITH OPTIONS = {'similarity_function': 'dot_product'}"));
    }

    private static float dot(float[] x, float[] y)
    {
        float product = 0;
        for (int d = 0; d < x.length; d++)
            product += x[d] * y[d];
        return product;
    }

    private static String vectorLiteral(float[] vector)
    {
        StringBuilder literal = new StringBuilder("[");
        for (int d = 0; d < vector.length; d++)
            literal.append(d == 0 ? "" : ", ").append(vector[d]);
        return literal.append(']').toString();
    }

    private static void createNumericSchema(Consumer<String> schemaChange)
    {
        schemaChange.accept(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.numbers (pk int PRIMARY KEY, i int, bi bigint, si smallint, ti tinyint, vi varint, d decimal, f float)"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.others (pk int PRIMARY KEY, db double, dt date, tm time, ts timestamp, ip inet, u uuid)"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.descending (pk int, ck bigint, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)"));
        for (String table : NUMERIC_TABLES)
        {
            for (String column : NUMERIC_COLUMNS.get(table))
                schemaChange.accept(withKeyspace("CREATE INDEX " + table + '_' + column + " ON %s." + table + " (" + column + ") USING 'sai'"));
        }
    }

    /**
     * Checks that the TOC of each sstable in {@code directory} lists exactly its files there, but for the PartitionToSize
     * file of a skinny table, which Apache Cassandra writes and doesn't list either.
     */
    private static void assertTableOfContentsListsFiles(Path directory) throws IOException
    {
        try (DirectoryStream<Path> tocs = Files.newDirectoryStream(directory, "*-TOC.txt"))
        {
            for (Path toc : tocs)
            {
                String prefix = toc.getFileName().toString().replace("TOC.txt", "");
                List<String> listed = Files.readAllLines(toc);
                assertThat(listed).as(toc.toString()).contains("SAI+aa+GroupComplete.db");
                boolean skinny = !listed.contains("SAI+aa+ClusteringKeyBlocks.db");
                List<String> components = new ArrayList<>();
                try (DirectoryStream<Path> paths = Files.newDirectoryStream(directory))
                {
                    for (Path path : paths)
                    {
                        String name = path.getFileName().toString();
                        if (name.startsWith(prefix) && !(skinny && name.endsWith("+PartitionToSize.db")))
                            components.add(name.substring(prefix.length()));
                    }
                }
                assertThat(listed).as(toc.toString()).containsExactlyInAnyOrderElementsOf(components);
            }
        }
    }

    /**
     * The file keys (inodes) and modification times of the files in {@code directory} whose names {@code names}
     * accepts, which a rewrite changes.
     */
    private static Map<String, Object> fileKeys(Path directory, Predicate<String> names) throws IOException
    {
        Map<String, Object> keys = new HashMap<>();
        try (DirectoryStream<Path> paths = Files.newDirectoryStream(directory))
        {
            for (Path path : paths)
            {
                if (!names.test(path.getFileName().toString()))
                    continue;
                BasicFileAttributes attributes = Files.readAttributes(path, BasicFileAttributes.class);
                keys.put(path.getFileName().toString(), List.of(attributes.fileKey(), attributes.lastModifiedTime()));
            }
        }
        assertThat(keys).isNotEmpty();
        return keys;
    }

    // the per-sstable SAI files are named ...-SAI+aa+<component>, the per-index ones have the index name too
    private static boolean isPerSSTableFile(String name)
    {
        return name.contains("-SAI+aa+") && name.split("\\+").length == 3;
    }

    private static List<Object> pks(Object[][] rows)
    {
        List<Object> pks = new ArrayList<>(rows.length);
        for (Object[] row : rows)
            pks.add(row[0]);
        return pks;
    }

    private static List<Object> pks(int rows, IntPredicate filter)
    {
        List<Object> pks = new ArrayList<>();
        for (int pk = 0; pk < rows; pk++)
        {
            if (filter.test(pk))
                pks.add(pk);
        }
        return pks;
    }
}
