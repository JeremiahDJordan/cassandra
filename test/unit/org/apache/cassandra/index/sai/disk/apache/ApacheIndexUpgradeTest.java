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

package org.apache.cassandra.index.sai.disk.apache;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.FileUtils;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.service.snapshot.TableSnapshot;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests of the SAI indexes Apache Cassandra 5.0 wrote (test/data/legacy-sai/apache-aa, see its README),
 * checked against filtering the same data without indexes, the rows read from the table, and our rebuilt indexes.
 */
public class ApacheIndexUpgradeTest extends ApacheIndexTester
{
    private static final String[] TYPES_COLUMNS = { "i", "bi", "si", "ti", "f", "d", "dec", "vi", "dt", "tm", "ts", "u", "tu", "ip", "b", "t", "a" };
    private static final String TOMBS = "CREATE TABLE %s (pk int, ck int, s text, n int, st set<text>, v int, PRIMARY KEY (pk, ck))";

    /**
     * Every type of index, checked against our rebuilt indexes, and against filtering the same data without indexes
     * (for the queries that can run without indexes).
     */
    @Test
    public void testAllTypes() throws Throwable
    {
        createTable(TYPES);
        disableCompaction();
        String[] indexes = new String[TYPES_COLUMNS.length];
        for (int i = 0; i < TYPES_COLUMNS.length; i++)
        {
            indexes[i] = "types_" + TYPES_COLUMNS[i];
            createIndex("CREATE INDEX " + indexes[i] + " ON %s(" + TYPES_COLUMNS[i] + ") USING 'sai'");
        }
        waitForTableIndexesQueryable();
        loadApacheSSTables("types");
        assertReadFromApacheComponents(indexes);
        assertMultiSegment("types_i", "types_bi", "types_dec", "types_vi", "types_ip", "types_d");

        // deleted and expired rows are neither indexed nor returned
        assertThat(execute("SELECT pk FROM %s WHERE t = 'expired'")).isEmpty();
        assertThat(execute("SELECT pk FROM %s WHERE i = 1 AND pk = 100007 ALLOW FILTERING")).isEmpty();

        UUID u5 = UUID.nameUUIDFromBytes("5".getBytes());
        Map<String, Object> results = assertSameResultsAfterRebuild(List.of("SELECT pk FROM %s WHERE i = -500",
                                              "SELECT pk FROM %s WHERE i > 400",
                                              "SELECT pk FROM %s WHERE i >= -10 AND i < 10",
                                              "SELECT pk FROM %s WHERE i != 3 AND pk < 30 ALLOW FILTERING",
                                              "SELECT pk FROM %s WHERE bi = -1989999970",
                                              "SELECT pk FROM %s WHERE bi > 0 AND bi < 300000000",
                                              "SELECT pk FROM %s WHERE bi <= -1999000000",
                                              "SELECT pk FROM %s WHERE si < -140",
                                              "SELECT pk FROM %s WHERE si = 0",
                                              "SELECT pk FROM %s WHERE ti >= 95",
                                              "SELECT pk FROM %s WHERE ti = -100",
                                              "SELECT pk FROM %s WHERE f > 700.5",
                                              "SELECT pk FROM %s WHERE f = -299.5",
                                              "SELECT pk FROM %s WHERE d <= -990.0",
                                              "SELECT pk FROM %s WHERE d > 1000.0 AND d < 1100.0",
                                              "SELECT pk FROM %s WHERE dec > 5.00",
                                              "SELECT pk FROM %s WHERE dec = -19.97",
                                              "SELECT pk FROM %s WHERE dec >= -0.5 AND dec <= 0.5",
                                              "SELECT pk FROM %s WHERE vi > 1000000000000000000000000000000",
                                              "SELECT pk FROM %s WHERE vi = -1496",
                                              "SELECT pk FROM %s WHERE vi < -100000000000000000000000000000000",
                                              "SELECT pk FROM %s WHERE dt >= '2024-11-01'",
                                              "SELECT pk FROM %s WHERE dt = '2024-10-04'",
                                              "SELECT pk FROM %s WHERE tm < '00:00:05'",
                                              "SELECT pk FROM %s WHERE ts > '2023-11-16 00:00:00+0000'",
                                              "SELECT pk FROM %s WHERE ts = '2023-11-14 22:14:20+0000'",
                                              "SELECT pk FROM %s WHERE u = " + u5,
                                              "SELECT pk FROM %s WHERE tu > maxTimeuuid('2023-11-14 22:13:21+0000') AND tu < minTimeuuid('2023-11-14 22:13:22+0000')",
                                              "SELECT pk FROM %s WHERE ip = '10.0.0.4'",
                                              "SELECT pk FROM %s WHERE ip = 'fe80::107'",
                                              "SELECT pk FROM %s WHERE ip > '10.0.3.0' AND ip < '10.0.255.255'",
                                              "SELECT pk FROM %s WHERE ip >= 'fe80::700'",
                                              "SELECT pk FROM %s WHERE b = true AND pk < 100 ALLOW FILTERING",
                                              "SELECT pk FROM %s WHERE t = 't7'",
                                              "SELECT pk FROM %s WHERE t = ''",
                                              "SELECT pk FROM %s WHERE t LIKE 't4%%'",
                                              "SELECT pk FROM %s WHERE a = 'a3'",
                                              "SELECT pk FROM %s WHERE i > 0 AND t = 't3'",
                                              "SELECT pk FROM %s WHERE bi < 0 AND b = true",
                                              "SELECT pk FROM %s WHERE (i < -490 OR d > 2200.0) AND a = 'a1'",
                                              "SELECT pk, i FROM %s ORDER BY i LIMIT 10",
                                              "SELECT pk, d FROM %s ORDER BY d DESC LIMIT 10",
                                              "SELECT pk, ts FROM %s WHERE i > 300 ORDER BY ts LIMIT 5",
                                              "SELECT pk, si FROM %s ORDER BY si LIMIT 5",
                                              "SELECT pk, t FROM %s WHERE a = 'a4' ORDER BY t DESC LIMIT 8",
                                              "SELECT pk FROM %s WHERE i IN (1, 2, 3, -500)",
                                              "SELECT pk FROM %s WHERE bi != -1989999970 AND pk < 50 ALLOW FILTERING",
                                              "SELECT pk FROM %s WHERE dec = -19.970",
                                              "SELECT pk FROM %s WHERE vi >= -3 AND vi <= 3",
                                              "SELECT pk FROM %s WHERE ip = '::ffff:10.0.0.4'",
                                              "SELECT pk FROM %s WHERE ip < '10.0.0.9'",
                                              "SELECT pk FROM %s WHERE tu < minTimeuuid('2023-11-14 22:13:21+0000')",
                                              "SELECT pk FROM %s WHERE t IN ('t1', 't2', '')",
                                              "SELECT pk FROM %s WHERE i = 1 OR t = 'expired'"),
                                      indexes);
        assertSameResultsAsUnindexed("types", TYPES, unindexable(results));
    }

    /**
     * @return the provided results of queries, without the queries that need an index (ORDER BY, LIKE)
     */
    private static Map<String, Object> unindexable(Map<String, Object> results)
    {
        Map<String, Object> filtered = new LinkedHashMap<>(results);
        filtered.keySet().removeIf(query -> query.contains("ORDER BY") || query.contains(" LIKE "));
        return filtered;
    }

    @Test
    public void testAnalyzers() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, t_ci text, t_norm text, t_ascii text, t_all text, a_ci ascii)");
        disableCompaction();
        createIndex("CREATE INDEX analyzed_ci ON %s(t_ci) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE INDEX analyzed_norm ON %s(t_norm) USING 'sai' WITH OPTIONS = {'normalize': 'true'}");
        createIndex("CREATE INDEX analyzed_ascii ON %s(t_ascii) USING 'sai' WITH OPTIONS = {'ascii': 'true'}");
        createIndex("CREATE INDEX analyzed_all ON %s(t_all) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false', 'normalize': 'true', 'ascii': 'true'}");
        createIndex("CREATE INDEX analyzed_aci ON %s(a_ci) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        waitForTableIndexesQueryable();
        loadApacheSSTables("analyzed");
        String[] indexes = { "analyzed_ci", "analyzed_norm", "analyzed_ascii", "analyzed_all", "analyzed_aci" };
        assertReadFromApacheComponents(indexes);

        // The values are "Alpha", "alpha", "ALPHA", "Ålpha" (composed), "Ålpha" (decomposed), "Beta", "béta" (composed),
        // "béta" (decomposed), "Gamma", "gamma ray" and "", cycling over the 200 rows.
        assertThat(execute("SELECT pk FROM %s WHERE t_ci = 'alpha'")).hasSize(56);
        assertThat(execute("SELECT pk FROM %s WHERE t_all = 'ALPHA'")).hasSize(92);
        assertSameResultsAfterRebuild(List.of("SELECT pk FROM %s WHERE t_ci = 'alpha'",
                                              "SELECT pk FROM %s WHERE t_ci = 'GAMMA RAY'",
                                              "SELECT pk FROM %s WHERE t_ci = ''",
                                              "SELECT pk FROM %s WHERE t_norm = 'Ålpha'",
                                              "SELECT pk FROM %s WHERE t_norm = 'béta'",
                                              "SELECT pk FROM %s WHERE t_ascii = 'Alpha'",
                                              "SELECT pk FROM %s WHERE t_ascii = 'beta'",
                                              "SELECT pk FROM %s WHERE t_all = 'ALPHA'",
                                              "SELECT pk FROM %s WHERE t_all = 'BETA'",
                                              "SELECT pk FROM %s WHERE a_ci = 'abc3'",
                                              "SELECT pk FROM %s WHERE t_ci = 'beta' AND t_ascii = 'beta'"),
                                      indexes);
    }

    @Test
    public void testCollections() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, l list<int>, st set<text>, m map<text, int>, fm frozen<map<text, int>>, fl frozen<list<text>>)");
        disableCompaction();
        createIndex("CREATE INDEX colls_l ON %s(l) USING 'sai'");
        createIndex("CREATE INDEX colls_st ON %s(st) USING 'sai'");
        createIndex("CREATE INDEX colls_mk ON %s(KEYS(m)) USING 'sai'");
        createIndex("CREATE INDEX colls_mv ON %s(VALUES(m)) USING 'sai'");
        createIndex("CREATE INDEX colls_me ON %s(ENTRIES(m)) USING 'sai'");
        createIndex("CREATE INDEX colls_fm ON %s(FULL(fm)) USING 'sai'");
        createIndex("CREATE INDEX colls_fl ON %s(FULL(fl)) USING 'sai'");
        waitForTableIndexesQueryable();
        loadApacheSSTables("colls");
        String[] indexes = { "colls_l", "colls_st", "colls_mk", "colls_mv", "colls_me", "colls_fm", "colls_fl" };
        assertReadFromApacheComponents(indexes);

        Map<String, Object> results = assertSameResultsAfterRebuild(List.of("SELECT pk FROM %s WHERE l CONTAINS 3",
                                              "SELECT pk FROM %s WHERE l CONTAINS -4",
                                              "SELECT pk FROM %s WHERE l CONTAINS 3 AND l CONTAINS 0",
                                              "SELECT pk FROM %s WHERE st CONTAINS 's2'",
                                              "SELECT pk FROM %s WHERE st CONTAINS 'x1' AND st CONTAINS 's5'",
                                              "SELECT pk FROM %s WHERE m CONTAINS KEY 'k3'",
                                              "SELECT pk FROM %s WHERE m CONTAINS KEY 'z0' AND m CONTAINS KEY 'k4'",
                                              "SELECT pk FROM %s WHERE m CONTAINS 7",
                                              "SELECT pk FROM %s WHERE m CONTAINS -150",
                                              "SELECT pk FROM %s WHERE m['k5'] = 13",
                                              "SELECT pk FROM %s WHERE m['z1'] = -100",
                                              "SELECT pk FROM %s WHERE m['k2'] > 20",
                                              "SELECT pk FROM %s WHERE m['k2'] >= 10 AND m['k2'] < 20",
                                              "SELECT pk FROM %s WHERE m['z2'] < -290",
                                              "SELECT pk FROM %s WHERE fm = {'f1': 1}",
                                              "SELECT pk FROM %s WHERE fl = ['l3', 'm1']",
                                              "SELECT pk FROM %s WHERE fl = ['l3', 'm0']",
                                              "SELECT pk FROM %s WHERE l CONTAINS 1 AND m CONTAINS KEY 'k1'",
                                              "SELECT pk FROM %s WHERE st NOT CONTAINS 's2'",
                                              "SELECT pk FROM %s WHERE m NOT CONTAINS KEY 'k3'"),
                                      indexes);
        assertSameResultsAsUnindexed("colls", "CREATE TABLE %s (pk int PRIMARY KEY, l list<int>, st set<text>, m map<text, int>, fm frozen<map<text, int>>, fl frozen<list<text>>)", results);
    }

    @Test
    public void testStaticColumnsAndPartitionKeyComponents() throws Throwable
    {
        createTable(STATICS);
        disableCompaction();
        String[] indexes = { "statics_pk1", "statics_pk2", "statics_ck", "statics_st", "statics_sti", "statics_v" };
        for (String index : indexes)
            createIndex("CREATE INDEX " + index + " ON %s(" + index.substring(8) + ") USING 'sai'");
        waitForTableIndexesQueryable();
        loadApacheSSTables("statics");
        assertReadFromApacheComponents(indexes);

        // Checked against filtering without indexes: our own indexes on partition key components miss the partitions
        // that only have a static row (both in the ec and ga formats), which Apache's include.
        assertSameResultsAsUnindexed("statics",
                                     STATICS,
                                     List.of("SELECT pk1, pk2, ck FROM %s WHERE pk1 = 3",
                                              "SELECT pk1, pk2, ck FROM %s WHERE pk1 > 7",
                                              "SELECT pk1, pk2, ck FROM %s WHERE pk2 = 'p4'",
                                              "SELECT pk1, pk2, ck FROM %s WHERE pk1 = 2 AND pk2 = 'p0'",
                                              "SELECT pk1, pk2, ck FROM %s WHERE ck = 2",
                                              "SELECT pk1, pk2, ck FROM %s WHERE ck > 2 AND pk1 < 3",
                                              "SELECT pk1, pk2, ck, st FROM %s WHERE st = 'st1'",
                                              "SELECT pk1, pk2, ck, sti FROM %s WHERE sti > 3",
                                              "SELECT pk1, pk2, st FROM %s WHERE st = 'st2' PER PARTITION LIMIT 1",
                                              "SELECT pk1, pk2, ck FROM %s WHERE sti = 0 AND v > 20",
                                              "SELECT pk1, pk2, ck FROM %s WHERE st = 'st3' AND ck = 4",
                                              "SELECT pk1, pk2, ck FROM %s WHERE v = 5",
                                              "SELECT pk1, pk2, ck FROM %s WHERE v >= 30 AND pk2 = 'p9'",
                                              "SELECT pk1, pk2, ck, sti FROM %s WHERE sti < 2 LIMIT 7"));
    }

    /**
     * Apache's vector indexes (jvector 1.0.2 graphs, with product quantization, and several segments) find the same
     * neighbours as brute force, as well as ours do after a rebuild.
     */
    @Test
    public void testVectors() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 8>, cat int)");
        disableCompaction();
        createIndex("CREATE INDEX vectors_v ON %s(v) USING 'sai'");
        createIndex("CREATE INDEX vectors_cat ON %s(cat) USING 'sai'");
        waitForTableIndexesQueryable();
        loadApacheSSTables("vectors");
        assertReadFromApacheComponents("vectors_v", "vectors_cat");
        assertMultiSegment("vectors_v");
        // both sstables have product quantization (Apache's CompressedVectors component holds more than a "no PQ" flag)
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore());
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            assertThat(group.descriptorFor(sstable).perIndexComponents(getIndexContext("vectors_v")).get(IndexComponentType.PQ).file().length()).isGreaterThan(1000);

        List<float[]> vectors = vectors();
        assertThat(vectors).hasSize(3800);
        double recall = annRecall(vectors, new Random(7));
        assertThat(recall).isGreaterThan(0.9);

        rebuildIndexes("vectors_v", "vectors_cat");
        waitForTableIndexesQueryable();
        assertNoApacheComponents("vectors_v", "vectors_cat");
        assertThat(annRecall(vectors, new Random(7))).isGreaterThan(0.9);
    }

    private double annRecall(List<float[]> vectors, Random random)
    {
        int found = 0, expected = 0;
        for (int q = 0; q < 20; q++)
        {
            float[] query = new float[8];
            for (int i = 0; i < query.length; i++)
                query[i] = random.nextFloat() * 2 - 1;
            query[0] += q % 5;
            int cat = q % 10;
            boolean filtered = q % 2 == 0;
            String cql = "SELECT pk FROM %s " + (filtered ? "WHERE cat = " + cat + ' ' : "") +
                         "ORDER BY v ANN OF " + vectorLiteral(query) + " LIMIT 10";
            Set<Integer> actual = new HashSet<>();
            for (UntypedResultSet.Row row : execute(cql))
                actual.add(row.getInt("pk"));
            List<Integer> exact = new ArrayList<>();
            for (int pk = 0; pk < vectors.size(); pk++)
                if (!filtered || pk % 10 == cat)
                    exact.add(pk);
            exact.sort(Comparator.comparingDouble(pk -> -cosine(query, vectors.get(pk))));
            assertThat(actual).hasSize(10);
            for (int pk : exact.subList(0, 10))
            {
                expected++;
                if (actual.contains(pk))
                    found++;
            }
        }
        return (double) found / expected;
    }

    /**
     * Some sstables have Apache's components and some ours: queries over both, then after compacting them all into
     * our format.
     */
    @Test
    public void testMixedFormatsAndCompaction() throws Throwable
    {
        createTable(WIDE);
        disableCompaction();
        createIndex("CREATE INDEX wide_s ON %s(s) USING 'sai'");
        createIndex("CREATE INDEX wide_n ON %s(n) USING 'sai'");
        createIndex("CREATE INDEX wide_st ON %s(st) USING 'sai'");
        waitForTableIndexesQueryable();
        loadApacheSSTables("wide");
        assertReadFromApacheComponents("wide_s", "wide_n", "wide_st");

        // Our sstables: new partitions, rows overwriting and deleting Apache's, and a memtable on top of that.
        for (int pk = 100; pk < 130; pk++)
            for (int ck = 0; ck < 4; ck++)
                execute("INSERT INTO %s (pk, ck, st, s, n) VALUES (?, ?, ?, ?, ?)", pk, ck, pk % 5, "w" + (ck % 3), (long) (pk * 10 + ck));
        execute("UPDATE %s SET s = 'w9', n = 424242 WHERE pk = 42 AND ck = 3");
        execute("DELETE FROM %s WHERE pk = 43 AND ck = 1");
        execute("UPDATE %s SET st = 7 WHERE pk = 44");
        flush();
        execute("INSERT INTO %s (pk, ck, st, s, n) VALUES (?, ?, ?, ?, ?)", 1000, 0, 2, "w1", 5L);
        execute("DELETE FROM %s WHERE pk = 45");

        List<String> queries = List.of("SELECT pk, ck FROM %s WHERE s = 'w1'",
                                       "SELECT pk, ck FROM %s WHERE s = 'w9'",
                                       "SELECT pk, ck FROM %s WHERE n = 423",
                                       "SELECT pk, ck FROM %s WHERE n = 424242",
                                       "SELECT pk, ck FROM %s WHERE n > 1000 AND n < 1200",
                                       "SELECT pk, ck FROM %s WHERE n < 10",
                                       "SELECT pk, ck FROM %s WHERE s = 'w1' AND n > 400 AND n < 500",
                                       "SELECT pk, ck FROM %s WHERE st = 2",
                                       "SELECT pk FROM %s WHERE st = 7 PER PARTITION LIMIT 1",
                                       "SELECT pk, ck FROM %s WHERE st = 2 AND s = 'w0'",
                                       "SELECT pk, ck, n FROM %s ORDER BY n LIMIT 6",
                                       "SELECT pk, ck, n FROM %s ORDER BY n DESC LIMIT 6",
                                       "SELECT pk, ck FROM %s WHERE s = 'w2' LIMIT 11");
        List<Object> expected = new ArrayList<>(runQueries(queries).values());
        assertThat(execute("SELECT pk, ck FROM %s WHERE s = 'w9'")).hasSize(1);
        assertThat(execute("SELECT pk, ck FROM %s WHERE pk = 45")).isEmpty();
        assertThat(execute("SELECT pk FROM %s WHERE st = 7 PER PARTITION LIMIT 1")).hasSize(1);

        // paging over both formats
        assertThat(executeNetWithPaging("SELECT pk, ck FROM %s WHERE s = 'w1'", 7).all()).hasSize(((List<?>) expected.get(0)).size());
        assertThat(executeNetWithPaging("SELECT pk, ck FROM %s WHERE n > 100 AND n < 700", 5).all()).hasSize(execute("SELECT pk, ck FROM %s WHERE n > 100 AND n < 700").size());

        // the same rows from our components only
        flush();
        compact();
        waitForCompactions();
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(1);
        assertNoApacheComponents("wide_s", "wide_n", "wide_st");
        assertThat(new ArrayList<>(runQueries(queries).values())).isEqualTo(expected);
    }

    /**
     * Intersections over an sstable whose indexes use Apache's components and one whose indexes use ours, whose key
     * encodings differ, checked against filtering the same data without indexes.
     */
    @Test
    public void testIntersectionsOverMixedFormats() throws Throwable
    {
        String create = WIDE;
        createTable(create);
        disableCompaction();
        String[] indexes = { "wide_s", "wide_n", "wide_st" };
        for (String index : indexes)
            createIndex("CREATE INDEX " + index + " ON %s(" + index.substring(5) + ") USING 'sai'");
        waitForTableIndexesQueryable();
        loadApacheSSTables("wide");
        assertReadFromApacheComponents(indexes);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader rebuilt = cfs.getLiveSSTables().iterator().next();
        cfs.indexManager.buildIndexesBlocking(Set.of(rebuilt), new HashSet<>(cfs.indexManager.listIndexes()), true);
        waitForTableIndexesQueryable();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertThat(group.descriptorFor(sstable).perIndexComponents(getIndexContext("wide_n")).version())
            .isEqualTo(sstable.equals(rebuilt) ? Version.current(KEYSPACE) : Version.APACHE_AA);

        // with the query optimizer (which, on so little data, mostly picks a single index), and without
        Map<String, Object> results = runQueries(List.of("SELECT pk, ck FROM %s WHERE s = 'w1' AND n < 500",
                                                         "SELECT pk, ck FROM %s WHERE s = 'w1' AND n > 500",
                                                         "SELECT pk, ck FROM %s WHERE n < 500 AND s = 'w2'",
                                                         "SELECT pk, ck FROM %s WHERE s = 'w0' AND n > 100 AND n < 900",
                                                         "SELECT pk, ck FROM %s WHERE st = 2 AND s = 'w1'",
                                                         "SELECT pk, ck FROM %s WHERE st = 2 AND n > 300",
                                                         "SELECT pk, ck FROM %s WHERE s = 'w1' OR n = 423"));
        CassandraRelevantProperties.SAI_QUERY_OPT_LEVEL.setInt(0);
        try
        {
            assertThat(runQueries(new ArrayList<>(results.keySet()))).isEqualTo(results);
        }
        finally
        {
            CassandraRelevantProperties.SAI_QUERY_OPT_LEVEL.setInt(1);
        }
        assertSameResultsAsUnindexed("wide", create, results);
    }

    /**
     * A restart reads the Apache components again without rebuilding them, and so does validation (as on a startup,
     * streaming, or nodetool verify).
     */
    @Test
    public void testRestartValidationAndSnapshot() throws Throwable
    {
        createTable(TYPES);
        disableCompaction();
        createIndex("CREATE INDEX types_t ON %s(t) USING 'sai'");
        createIndex("CREATE INDEX types_bi ON %s(bi) USING 'sai'");
        waitForTableIndexesQueryable();
        loadApacheSSTables("types");
        assertReadFromApacheComponents("types_t", "types_bi");
        Set<String> apacheFiles = apacheFiles();

        simulateNodeRestart();
        assertReadFromApacheComponents("types_t", "types_bi");
        reloadSSTableIndexInPlace();
        assertReadFromApacheComponents("types_t", "types_bi");
        assertThat(apacheFiles()).isEqualTo(apacheFiles);

        // checksums, including per segment
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertThat(group.validateSSTableAttachedIndexes(cfs.getLiveSSTables(), true, true)).isTrue();

        // a snapshot carries them
        TableSnapshot snapshot = cfs.snapshot("apache");
        Set<String> snapshotFiles = new HashSet<>();
        for (File directory : snapshot.getDirectories())
        {
            for (File file : directory.tryList())
                snapshotFiles.add(file.name());
        }
        for (String file : apacheFiles)
        {
            if (!file.contains("PartitionToSize"))
                assertThat(snapshotFiles).contains(file);
        }

        assertThat(execute("SELECT pk FROM %s WHERE t = 't7'")).isNotEmpty();
        assertThat(execute("SELECT pk FROM %s WHERE bi > 0 AND bi < 300000000")).isNotEmpty();
    }

    /**
     * When an Apache component turns out to be corrupted, the indexes of its sstable are rebuilt in our format, once.
     */
    @Test
    public void testCorruptedComponentIsRebuilt() throws Throwable
    {
        createTable(WIDE);
        disableCompaction();
        createIndex("CREATE INDEX wide_s ON %s(s) USING 'sai'");
        createIndex("CREATE INDEX wide_n ON %s(n) USING 'sai'");
        waitForTableIndexesQueryable();
        loadApacheSSTables("wide");
        assertReadFromApacheComponents("wide_s", "wide_n");
        List<String> queries = List.of("SELECT pk, ck FROM %s WHERE s = 'w1'", "SELECT pk, ck FROM %s WHERE n > 900");
        var before = runQueries(queries);

        // break the footer of the terms of wide_s on one sstable
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        SSTableReader corrupted = cfs.getLiveSSTables().iterator().next();
        IndexComponents.ForRead components = group.descriptorFor(corrupted).perIndexComponents(getIndexContext("wide_s"));
        breakFooter(components.get(IndexComponentType.TERMS_DATA).file());

        // validation (as on a restart) finds it, and the initial build rebuilds that sstable
        reloadSSTableIndexInPlace();
        simulateNodeRestart();
        waitForTableIndexesQueryable();
        assertThat(runQueries(queries)).isEqualTo(before);
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            Version expected = sstable.equals(corrupted) ? Version.current(KEYSPACE) : Version.APACHE_AA;
            assertThat(group.descriptorFor(sstable).perSSTableComponents().version()).isEqualTo(expected);
            assertThat(group.descriptorFor(sstable).perIndexComponents(getIndexContext("wide_s")).version()).isEqualTo(expected);
            assertThat(group.descriptorFor(sstable).perIndexComponents(getIndexContext("wide_n")).version()).isEqualTo(expected);
        }

        // and nothing gets rebuilt again
        Set<SSTableReader> indexes = indexedSSTables("wide_s");
        simulateNodeRestart();
        reloadSSTableIndexInPlace();
        simulateNodeRestart();
        assertThat(indexedSSTables("wide_s")).isEqualTo(indexes);
        assertThat(runQueries(queries)).isEqualTo(before);
    }

    /**
     * Turning the reader off (cassandra.sai.read_apache_format=false) rebuilds the indexes in our format on the next
     * start, which replaces the Apache components; turning it on again changes nothing.
     */
    @Test
    public void testReadApacheFormatProperty() throws Throwable
    {
        createTable(TYPES);
        disableCompaction();
        createIndex("CREATE INDEX types_i ON %s(i) USING 'sai'");
        createIndex("CREATE INDEX types_t ON %s(t) USING 'sai'");
        waitForTableIndexesQueryable();
        loadApacheSSTables("types");
        assertReadFromApacheComponents("types_i", "types_t");
        List<String> queries = List.of("SELECT pk FROM %s WHERE i = -500", "SELECT pk FROM %s WHERE i > 400", "SELECT pk FROM %s WHERE t = 't7'");
        var before = runQueries(queries);

        CassandraRelevantProperties.SAI_READ_APACHE_FORMAT.setBoolean(false);
        try
        {
            simulateNodeRestart();
            assertThat(runQueries(queries)).isEqualTo(before);
            waitForAssert(() -> assertThat(apacheFiles()).isEmpty(), 30, TimeUnit.SECONDS);
        }
        finally
        {
            CassandraRelevantProperties.SAI_READ_APACHE_FORMAT.setBoolean(true);
        }
        assertNoApacheComponents("types_i", "types_t");

        simulateNodeRestart();
        assertNoApacheComponents("types_i", "types_t");
        assertThat(runQueries(queries)).isEqualTo(before);
    }

    /**
     * An imported sstable whose Apache index has only its completion marker left, which says the index has data, gets
     * that index rebuilt instead of read as empty.
     */
    @Test
    public void testImportWithMissingIndexFiles() throws Throwable
    {
        createTable(WIDE);
        disableCompaction();
        createIndex("CREATE INDEX wide_s ON %s(s) USING 'sai'");
        waitForTableIndexesQueryable();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        File dir = cfs.getDirectories().getDirectoryForNewSSTables();
        FileUtils.copySSTablesAndIndexes(dir.toJavaIOFile(), "apache-aa/wide");
        for (File file : dir.tryList())
            if (file.name().startsWith("nb-1-big-" + APACHE_PREFIX + "wide_s+") && !file.name().endsWith("+ColumnComplete.db"))
                file.delete();
        cfs.loadNewSSTables();
        waitForTableIndexesQueryable();

        // each of the two sstables has 50 rows with s = 'w1'
        assertRowCount(execute("SELECT pk, ck FROM %s WHERE s = 'w1'"), 100);
    }

    /**
     * Deletions: in "tombs", the second sstable deletes and updates rows of the first in every way, which Apache
     * doesn't index where they leave no live data; checked against filtering and our rebuilt indexes.
     */
    @Test
    public void testDeletions() throws Throwable
    {
        createTable(TOMBS);
        disableCompaction();
        String[] indexes = { "tombs_s", "tombs_n", "tombs_st" };
        for (String index : indexes)
            createIndex("CREATE INDEX " + index + " ON %s(" + index.substring(6) + ") USING 'sai'");
        waitForTableIndexesQueryable();
        loadApacheSSTables("tombs");
        assertReadFromApacheComponents(indexes);

        List<String> queries = List.of("SELECT pk, ck FROM %s WHERE s = 's3'",
                                       "SELECT pk, ck FROM %s WHERE s = 's0'",
                                       "SELECT pk, ck FROM %s WHERE s = 'gone'",
                                       "SELECT pk, ck FROM %s WHERE n > 50",
                                       "SELECT pk, ck FROM %s WHERE n >= -10 AND n < 10",
                                       "SELECT pk, ck FROM %s WHERE n > 1000",
                                       "SELECT pk, ck FROM %s WHERE st CONTAINS 'a1'",
                                       "SELECT pk, ck FROM %s WHERE st CONTAINS 'b2'",
                                       "SELECT pk, ck FROM %s WHERE st NOT CONTAINS 'a1'",
                                       "SELECT pk, ck FROM %s WHERE st NOT CONTAINS 'b0' AND n > 0",
                                       "SELECT pk, ck FROM %s WHERE s = 's4' AND n < 0",
                                       "SELECT pk, ck FROM %s WHERE s = 's3' OR st CONTAINS 'a3'",
                                       "SELECT pk, ck FROM %s WHERE pk = 13 AND s = 's3'",
                                       "SELECT pk, ck FROM %s WHERE pk = 6 AND n > -100",
                                       "SELECT pk, ck FROM %s WHERE n != 5 AND pk < 3 ALLOW FILTERING");
        Map<String, Object> results = assertSameResultsAfterRebuild(queries, indexes);
        assertSameResultsAsUnindexed("tombs", TOMBS, results);
    }

    /**
     * EUCLIDEAN and DOT_PRODUCT vector indexes on vectors not of unit length, whose graphs had vectors deleted or
     * replaced ("vectors2"), find the same neighbours as brute force and no deleted row, as ours do after a rebuild.
     */
    @Test
    public void testVectorsWithDeletionsAndOtherSimilarities() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, ve vector<float, 8>, vd vector<float, 8>)");
        disableCompaction();
        createIndex("CREATE INDEX vectors2_ve ON %s(ve) USING 'sai' WITH OPTIONS = {'similarity_function': 'EUCLIDEAN'}");
        createIndex("CREATE INDEX vectors2_vd ON %s(vd) USING 'sai' WITH OPTIONS = {'similarity_function': 'DOT_PRODUCT'}");
        waitForTableIndexesQueryable();
        loadApacheSSTables("vectors2");
        assertReadFromApacheComponents("vectors2_ve", "vectors2_vd");

        Map<Integer, float[]> euclidean = vectors("ve");
        Map<Integer, float[]> dot = vectors("vd");
        // 4300 rows, minus every 10th of the first 3000, and every 20th of them from the 4th one
        assertThat(euclidean).hasSize(4300 - 300 - 150);
        assertThat(dot.keySet()).isEqualTo(euclidean.keySet());
        assertVectorQueries(euclidean, dot);

        rebuildIndexes("vectors2_ve", "vectors2_vd");
        waitForTableIndexesQueryable();
        assertNoApacheComponents("vectors2_ve", "vectors2_vd");
        assertVectorQueries(euclidean, dot);
    }

    private void assertVectorQueries(Map<Integer, float[]> euclidean, Map<Integer, float[]> dot)
    {
        Random random = new Random(3);
        int found = 0, expected = 0;
        for (int q = 0; q < 40; q++)
        {
            boolean isEuclidean = q % 2 == 0;
            float[] query = new float[8];
            for (int i = 0; i < query.length; i++)
                query[i] = (float) random.nextGaussian() * (q % 4 < 2 ? 1 : 5);
            Map<Integer, float[]> vectors = isEuclidean ? euclidean : dot;
            List<Integer> exact = bruteForce(vectors, query, 10, isEuclidean ? ApacheIndexTester::euclidean
                                                                             : ApacheIndexTester::dotProduct);
            List<Integer> actual = new ArrayList<>();
            for (UntypedResultSet.Row row : execute("SELECT pk FROM %s ORDER BY " + (isEuclidean ? "ve" : "vd") +
                                                    " ANN OF " + vectorLiteral(query) + " LIMIT 10"))
                actual.add(row.getInt("pk"));
            assertThat(actual).hasSize(10);
            assertThat(vectors.keySet()).containsAll(actual); // no deleted row
            expected += exact.size();
            for (Integer pk : actual)
            {
                if (exact.contains(pk))
                    found++;
            }
        }
        assertThat((double) found / expected).isGreaterThanOrEqualTo(0.95);
    }

    private void assertMultiSegment(String... indexes)
    {
        for (String index : indexes)
        {
            int maxSegments = 0;
            for (SSTableIndex sstableIndex : getIndexContext(index).getView().getIndexes())
                maxSegments = Math.max(maxSegments, sstableIndex.getSegments().size());
            assertThat(maxSegments).as("segments of %s", index).isGreaterThan(1);
        }
    }

    private Set<SSTableReader> indexedSSTables(String index)
    {
        Set<SSTableReader> sstables = new HashSet<>();
        for (SSTableIndex sstableIndex : getIndexContext(index).getView().getIndexes())
            sstables.add(sstableIndex.getSSTable());
        return sstables;
    }

    private List<float[]> vectors()
    {
        List<float[]> vectors = new ArrayList<>();
        UntypedResultSet rows = execute("SELECT pk, v FROM %s");
        float[][] byPk = new float[rows.size()][];
        for (UntypedResultSet.Row row : rows)
        {
            List<Float> v = row.getVector("v", FloatType.instance, 8);
            float[] array = new float[v.size()];
            for (int i = 0; i < array.length; i++)
                array[i] = v.get(i);
            byPk[row.getInt("pk")] = array;
        }
        vectors.addAll(Arrays.asList(byPk));
        return vectors;
    }

    private static void breakFooter(File file) throws IOException
    {
        try (RandomAccessFile raf = new RandomAccessFile(file.toJavaIOFile(), "rw"))
        {
            raf.seek(file.length() - 16);
            raf.write(0);
        }
    }
}
