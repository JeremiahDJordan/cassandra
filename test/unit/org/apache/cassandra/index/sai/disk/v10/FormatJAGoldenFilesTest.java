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

package org.apache.cassandra.index.sai.disk.v10;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.FileUtils;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reads the SSTables and indexes of format JA in test/data/legacy-sai/ja, and writes the same indexes again to compare
 * their bytes. The README.md there says how to replace the files after a change of the format.
 */
public class FormatJAGoldenFilesTest extends SAITester
{
    private static final boolean REPLACES_FILES = Boolean.getBoolean("cassandra.test.sai.replace_golden_files"); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    private static final Path FILES = Paths.get("test/data/legacy-sai/ja");

    private static final String ANALYZED = " WITH OPTIONS = {'index_analyzer': 'standard'}";
    private static final String WITH_POSITIONS = " WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}";
    /** Two values with the same first 256 bytes. */
    private static final String LONG = "long".repeat(75);

    private static final String AMSTERDAM = "POINT(4.9 52.37)";
    private static final String UTRECHT = "POINT(5.12 52.09)";
    private static final String PARIS = "POINT(2.35 48.86)";

    /** Has a random ID for each segment of vectors. */
    private static final String META_OF_VECTORS = "+vectors_v+Meta.db";

    private static final int ROWS_OF_SEGMENTS = 1000;
    private static final int ROWS_PER_SEGMENT = 400;

    private StorageCompatibilityMode savedMode;

    @Before
    public void selectJA()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
    }

    private interface Step
    {
        void run() throws Throwable;
    }

    @Test
    public void testTypes() throws Throwable
    {
        testFiles("types", this::createTypes, this::writeTypes, this::queryTypes);
    }

    @Test
    public void testClusterings() throws Throwable
    {
        testFiles("clusterings", this::createClusterings, this::writeClusterings, this::queryClusterings);
    }

    @Test
    public void testSegments() throws Throwable
    {
        testFiles("segments", this::createSegments, this::writeSegments, this::querySegments);
    }

    @Test
    public void testVectors() throws Throwable
    {
        testFiles("vectors", this::createVectors, this::writeVectors, this::queryVectors);
    }

    private void testFiles(String name, Step create, Step write, Step query) throws Throwable
    {
        create.run();
        disableCompaction();
        write.run();
        query.run();
        if (REPLACES_FILES)
            replaceFiles(name);
        Map<String, byte[]> written = contents();
        Map<String, byte[]> files = contents(name);
        assertThat(written.keySet()).isEqualTo(files.keySet());
        List<String> changed = files.keySet()
                                    .stream()
                                    .filter(file -> !file.endsWith(META_OF_VECTORS) && !Arrays.equals(files.get(file), written.get(file)))
                                    .collect(Collectors.toList());
        assertThat(changed).as("files with other bytes than those in %s", FILES.resolve(name)).isEmpty();

        // the names of the indexes are those of the files
        dropTable("DROP TABLE %s");
        create.run();
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        FileUtils.copySSTablesAndIndexes(cfs.getDirectories().getDirectoryForNewSSTables().toJavaIOFile(), "ja/" + name);
        Map<String, Long> times = timesOfIndexFiles();
        cfs.loadNewSSTables();
        waitForTableIndexesQueryable();
        // not built again
        assertThat(timesOfIndexFiles()).isEqualTo(times);
        assertValid();
        query.run();

        compactAll();
        assertThat(cfs.getLiveSSTables()).hasSize(1);
        query.run();
    }

    private void compactAll()
    {
        enableCompaction();
        // the system table with the history of compactions was created in the other mode
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        try
        {
            compact();
            waitForCompactions();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        }
    }

    private void assertValid()
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            IndexDescriptor descriptor = group.descriptorFor(sstable);
            assertThat(descriptor.perSSTableComponents().version()).isEqualTo(Version.JA);
            assertThat(descriptor.perSSTableComponents().isValid(true)).isTrue();
            for (StorageAttachedIndex index : group.getIndexes())
            {
                assertThat(descriptor.perIndexComponents(index.getIndexContext()).version()).isEqualTo(Version.JA);
                assertThat(descriptor.perIndexComponents(index.getIndexContext()).isValid(true)).as("%s", index.getIndexContext().getIndexName()).isTrue();
            }
        }
    }

    /**
     * @return the files of the SSTables of the current table from the oldest to the newest, by the names that they have in {@link #FILES}
     */
    private Map<String, Path> filesOfSSTables() throws IOException
    {
        List<SSTableReader> sstables = new ArrayList<>(getCurrentColumnFamilyStore().getLiveSSTables());
        sstables.sort(Comparator.comparingLong(SSTableReader::getMaxTimestamp));
        Map<String, Path> files = new TreeMap<>();
        for (int i = 0; i < sstables.size(); i++)
        {
            String id = sstables.get(i).descriptor.id.toString();
            String prefix = sstables.get(i).descriptor.baseFile().name() + '-';
            for (Path file : list(sstables.get(i).descriptor.directory.toPath()))
            {
                String fileName = file.getFileName().toString();
                if (fileName.startsWith(prefix))
                    files.put(fileName.replaceFirst('-' + id + '-', "-" + (i + 1) + '-'), file);
            }
        }
        return files;
    }

    private void replaceFiles(String name) throws IOException
    {
        Path directory = FILES.resolve(name);
        Files.createDirectories(directory);
        for (Path file : list(directory))
            Files.delete(file);
        for (Map.Entry<String, Path> file : filesOfSSTables().entrySet())
            Files.copy(file.getValue(), directory.resolve(file.getKey()));
    }

    private Map<String, byte[]> contents() throws IOException
    {
        return contents(filesOfSSTables());
    }

    private static Map<String, byte[]> contents(String name) throws IOException
    {
        Map<String, Path> files = new TreeMap<>();
        for (Path file : list(FILES.resolve(name)))
            files.put(file.getFileName().toString(), file);
        return contents(files);
    }

    /**
     * @return their content by the number of the SSTable and the name of the component, whatever the format of the SSTable
     */
    private static Map<String, byte[]> contents(Map<String, Path> files) throws IOException
    {
        Map<String, byte[]> contents = new TreeMap<>();
        for (Map.Entry<String, Path> file : files.entrySet())
        {
            if (file.getKey().contains("-SAI+"))
                contents.put(file.getKey().split("-")[1] + file.getKey().substring(file.getKey().indexOf("-SAI+")), Files.readAllBytes(file.getValue()));
        }
        return contents;
    }

    private Map<String, Long> timesOfIndexFiles() throws IOException
    {
        Map<String, Long> times = new TreeMap<>();
        for (Path file : list(getCurrentColumnFamilyStore().getDirectories().getDirectoryForNewSSTables().toPath()))
        {
            String fileName = file.getFileName().toString();
            if (fileName.contains("-SAI+"))
                times.merge(fileName.substring(fileName.indexOf("-SAI+")), Files.getLastModifiedTime(file).toMillis(), Long::sum);
        }
        return times;
    }

    private static List<Path> list(Path directory) throws IOException
    {
        try (Stream<Path> files = Files.list(directory))
        {
            return files.filter(Files::isRegularFile).collect(Collectors.toList());
        }
    }

    private void createTypes()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, s text, i int, d double, dec decimal, vi varint, u uuid, loc 'PointType')");
        for (String column : List.of("s", "i", "d", "dec", "vi", "u", "loc"))
            createIndex("CREATE INDEX types_" + column + " ON %s (" + column + ") USING 'sai'");
    }

    /**
     * The second SSTable deletes row 8, and deletes and writes again row 9 and a row of its own.
     */
    private void writeTypes() throws Throwable
    {
        String insert = "INSERT INTO %s (k, s, i, d, dec, vi, u, loc) VALUES ";
        execute(insert + "(1, 'red', 5, 1.5, 1.1, 10, 00000000-0000-4000-8000-000000000001, '" + AMSTERDAM + "') USING TIMESTAMP 1000");
        execute(insert + "(2, 'green', -7, -2.25, -20, -300, 00000000-0000-4000-8000-000000000002, '" + UTRECHT + "') USING TIMESTAMP 1000");
        execute(insert + "(3, 'blue', 2147483647, 1e300, 1E+30, 123456789012345678901234567890, ffffffff-ffff-4fff-bfff-ffffffffffff, '" + PARIS + "') USING TIMESTAMP 1000");
        execute("INSERT INTO %s (k, s) VALUES (4, '') USING TIMESTAMP 1000");
        execute("INSERT INTO %s (k, i, d, dec, vi) VALUES (5, 0, 0, 0, 0) USING TIMESTAMP 1000");
        execute("INSERT INTO %s (k, s) VALUES (6, '" + LONG + "a') USING TIMESTAMP 1000");
        execute("INSERT INTO %s (k, s) VALUES (7, '" + LONG + "b') USING TIMESTAMP 1000");
        execute(insert + "(8, 'red', 5, 1.5, 1.1, 10, 00000000-0000-4000-8000-000000000001, '" + AMSTERDAM + "') USING TIMESTAMP 1000");
        execute(insert + "(9, 'red', 5, 1.5, 1.1, 10, 00000000-0000-4000-8000-000000000001, '" + AMSTERDAM + "') USING TIMESTAMP 1000");
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 8");
        execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 9");
        execute("INSERT INTO %s (k, s, i) VALUES (9, 'green', 9) USING TIMESTAMP 3000");
        execute("INSERT INTO %s (k, s, i) VALUES (10, 'red', 5) USING TIMESTAMP 1000");
        execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 10");
        execute("INSERT INTO %s (k, s, i, dec) VALUES (10, 'grey', 10, 1.10) USING TIMESTAMP 3000");
        flush();
    }

    private void queryTypes() throws Throwable
    {
        assertRowsOf("s = 'red'", 1);
        assertRowsOf("s = 'green'", 2, 9);
        assertRowsOf("s = ''", 4);
        assertRowsOf("s = '" + LONG + "b'", 7);
        assertRowsOf("s IN ('red', 'blue', 'absent')", 1, 3);
        assertRowsOf("s >= 'blue' AND s < 'grey'", 2, 3, 9);
        assertRowsOf("s LIKE 'gre%%'", 2, 9, 10);
        assertRowsOf("s LIKE '%%e%%'", 1, 2, 3, 9, 10);
        assertRowsOf("s LIKE '" + LONG + "%%'", 6, 7);
        assertRowsOf("NOT (s LIKE 'gre%%')", 1, 3, 4, 5, 6, 7);
        assertRowsOf("s IS NULL", 5);
        assertRowsOf("i = 5", 1);
        assertRowsOf("i >= 0 AND i < 10", 1, 5, 9);
        assertRowsOf("i IN (-7, 10)", 2, 10);
        assertRowsOf("d > 1.5", 3);
        assertRowsOf("d <= 0", 2, 5);
        assertRowsOf("dec = 1.1", 1, 10);
        assertRowsOf("dec < 1", 2, 5);
        assertRowsOf("vi = 123456789012345678901234567890", 3);
        assertRowsOf("vi < 10", 2, 5);
        assertRowsOf("u = ffffffff-ffff-4fff-bfff-ffffffffffff", 3);
        assertRowsOf("s = 'green' AND i > 0", 9);
        assertRowsOf("s = 'blue' OR i = 0", 3, 5);
        assertRowsOf("GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 50000", 1, 2);
        assertRowsOf("GEO_WITHIN(loc, 'POLYGON((2 48, 3 48, 3 49, 2 49, 2 48))')", 3);
        assertRows(execute("SELECT k FROM %s ORDER BY i LIMIT 3"), row(2), row(5), row(1));
        assertRows(execute("SELECT k FROM %s ORDER BY i DESC LIMIT 3"), row(3), row(10), row(9));
        assertRows(execute("SELECT k FROM %s WHERE s LIKE 'gre%%' ORDER BY i DESC LIMIT 2"), row(10), row(9));
        assertRows(execute("SELECT k FROM %s ORDER BY GEO_DISTANCE(loc, '" + UTRECHT + "') LIMIT 3"), row(2), row(1), row(3));
    }

    private void assertRowsOf(String condition, Integer... keys)
    {
        Object[][] rows = Stream.of(keys).map(SAITester::row).toArray(Object[][]::new);
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + condition), rows);
    }

    private void createClusterings()
    {
        createTable("CREATE TABLE %s (k int, c int, t text, st text static, body text, words text, m map<text, int>, tags set<text>, n bigint, PRIMARY KEY (k, c, t)) " +
                    "WITH CLUSTERING ORDER BY (c DESC, t ASC)");
        createIndex("CREATE INDEX clusterings_t ON %s (t) USING 'sai'");
        createIndex("CREATE INDEX clusterings_st ON %s (st) USING 'sai'");
        createIndex("CREATE INDEX clusterings_body ON %s (body) USING 'sai'" + ANALYZED);
        createIndex("CREATE INDEX clusterings_words ON %s (words) USING 'sai'" + WITH_POSITIONS);
        createIndex("CREATE INDEX clusterings_m_keys ON %s (KEYS(m)) USING 'sai'");
        createIndex("CREATE INDEX clusterings_m_values ON %s (VALUES(m)) USING 'sai'");
        createIndex("CREATE INDEX clusterings_m_entries ON %s (ENTRIES(m)) USING 'sai'");
        createIndex("CREATE INDEX clusterings_tags ON %s (tags) USING 'sai'");
        createIndex("CREATE INDEX clusterings_n ON %s (n) USING 'sai'");
    }

    private void writeClusterings() throws Throwable
    {
        execute("INSERT INTO %s (k, c, t, st, body, words, m, tags, n) " +
                "VALUES (1, 1, 'a', 'north', 'fox fox', 'red blue red', {'x': 1, 'y': 2}, {'new'}, 100) USING TIMESTAMP 1000");
        execute("INSERT INTO %s (k, c, t, body, words, m, tags, n) " +
                "VALUES (1, 2, 'a', 'the quick fox', 'blue red', {'x': 3}, {'new', 'sale'}, 9223372036854775807) USING TIMESTAMP 1000");
        execute("INSERT INTO %s (k, c, t, st, body, words, m, n) " +
                "VALUES (2, 1, 'a', 'south', 'a lazy dog sleeps while the brown fox jumps over it', 'red then blue', {'z': 1}, -5) USING TIMESTAMP 1000");
        execute("INSERT INTO %s (k, c, t, body, tags) VALUES (2, 1, 'b', 'dog', {'sale'}) USING TIMESTAMP 1000");
        // only a static row
        execute("INSERT INTO %s (k, st) VALUES (3, 'north') USING TIMESTAMP 1000");
        // a row that is gone, and one that is written again
        execute("INSERT INTO %s (k, c, t, body, words, n) VALUES (4, 1, 'a', 'fox', 'blue red', 100) USING TIMESTAMP 1000");
        execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 4 AND c = 1 AND t = 'a'");
        execute("INSERT INTO %s (k, c, t, body, words, n) VALUES (4, 2, 'a', 'fox', 'blue red', 100) USING TIMESTAMP 1000");
        execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 4 AND c = 2");
        execute("INSERT INTO %s (k, c, t, body, words, n) VALUES (4, 2, 'a', 'cat', 'green', 7) USING TIMESTAMP 3000");
        flush();
    }

    private void queryClusterings() throws Throwable
    {
        Object[] row11 = row(1, 1, "a");
        Object[] row12 = row(1, 2, "a");
        Object[] row21a = row(2, 1, "a");
        Object[] row21b = row(2, 1, "b");
        Object[] row42 = row(4, 2, "a");

        assertClusterings("t = 'b'", row21b);
        assertClusterings("st = 'south'", row21a, row21b);
        assertClusterings("st = 'north' AND n = 100", row11);
        assertClusterings("body : 'fox'", row11, row12, row21a);
        assertClusterings("body : 'dog' AND body : 'lazy'", row21a);
        assertClusterings("body : 'cat'", row42);
        assertClusterings("NOT (body : 'fox')", row21b, row42);
        assertClusterings("words : 'green'", row42);
        assertClusterings("words : '\"blue red\"'", row11, row12);
        assertClusterings("words : '\"red blue\"'", row11);
        assertClusterings("words : '\"red blue\"~1'", row11, row21a);
        assertClusterings("m['x'] = 1", row11);
        assertClusterings("m['x'] > 0", row11, row12);
        assertClusterings("m CONTAINS KEY 'x'", row11, row12);
        assertClusterings("m CONTAINS 1", row11, row21a);
        assertClusterings("tags CONTAINS 'sale'", row12, row21b);
        assertClusterings("tags NOT CONTAINS 'sale'", row11, row21a, row42);
        assertClusterings("n > 7", row11, row12);
        assertClusterings("n IS NULL", row21b);
        // the word is twice in a short text, then once in texts of 3 and 11 words
        assertRows(execute("SELECT k, c, t FROM %s ORDER BY body BM25 OF 'fox' LIMIT 10"), row11, row12, row21a);
        assertRows(execute("SELECT k, c, t FROM %s ORDER BY words BM25 OF 'green' LIMIT 10"), row42);
        assertRows(execute("SELECT k, c, t FROM %s ORDER BY n LIMIT 10"), row21a, row42, row11, row12);
    }

    private void assertClusterings(String condition, Object[]... rows)
    {
        assertRowsIgnoringOrder(execute("SELECT k, c, t FROM %s WHERE " + condition), rows);
    }

    private void createSegments()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text, words text, label text, n int)");
        createIndex("CREATE INDEX segments_body ON %s (body) USING 'sai'" + ANALYZED);
        createIndex("CREATE INDEX segments_words ON %s (words) USING 'sai'" + WITH_POSITIONS);
        createIndex("CREATE INDEX segments_label ON %s (label) USING 'sai' WITH OPTIONS = {'compression': '{\"class\": \"LZ4Compressor\"}'}");
        createIndex("CREATE INDEX segments_n ON %s (n) USING 'sai'");
    }

    /**
     * A word of each row, and one of each other row, have lists of rows outside of the dictionary in each segment but the last.
     */
    private void writeSegments() throws Throwable
    {
        for (int i = 0; i < ROWS_OF_SEGMENTS; i++)
        {
            execute("INSERT INTO %s (k, body, words, label, n) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP 1000",
                    i, "all" + (i % 2 == 0 ? " even" : "") + (i == 500 ? " rare rare" : i % 250 == 0 ? " rare word" : ""),
                    i % 3 == 0 ? "one two" : "two one", "label-" + i % 100, i * 3);
            if (i == ROWS_OF_SEGMENTS / 2)
                flush();
        }
        flush();
        SegmentBuilder.updateLastValidSegmentRowId(ROWS_PER_SEGMENT);
        compactAll();
        disableCompaction();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        for (SSTableIndex index : getIndexContext("segments_body").getView())
            assertThat(index.getSegments().size()).isGreaterThan(2);
    }

    private void querySegments() throws Throwable
    {
        assertThat(execute("SELECT k FROM %s WHERE body : 'all'")).hasSize(ROWS_OF_SEGMENTS);
        assertThat(execute("SELECT k FROM %s WHERE body : 'even'")).hasSize(ROWS_OF_SEGMENTS / 2);
        assertRowsOf("body : 'rare'", 0, 250, 500, 750);
        assertRows(execute("SELECT k FROM %s ORDER BY body BM25 OF 'rare' LIMIT 1"), row(500));
        assertThat(execute("SELECT k FROM %s WHERE words : '\"one two\"'")).hasSize(334);
        assertRowsOf("words : '\"one two\"' AND n < 20", 0, 3, 6);
        assertRowsOf("label = 'label-42'", 42, 142, 242, 342, 442, 542, 642, 742, 842, 942);
        assertThat(execute("SELECT k FROM %s WHERE label LIKE 'label-4%%'")).hasSize(110);
        assertRowsOf("n >= 1500 AND n < 1510", 500, 501, 502, 503);
        assertRows(execute("SELECT k FROM %s ORDER BY n DESC LIMIT 3"), row(999), row(998), row(997));
        assertRows(execute("SELECT k FROM %s WHERE label = 'label-7' ORDER BY n LIMIT 2"), row(7), row(107));
    }

    private void createVectors()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 4>, s text)");
        createIndex("CREATE INDEX vectors_v ON %s (v) USING 'sai' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        createIndex("CREATE INDEX vectors_s ON %s (s) USING 'sai'");
    }

    private void writeVectors() throws Throwable
    {
        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (k, v, s) VALUES (?, ?, ?) USING TIMESTAMP 1000", i, vector((float) i, (float) (i % 2), 0f, 1f), i % 4 == 0 ? "a" : "b");
        execute("INSERT INTO %s (k, s) VALUES (20, 'a') USING TIMESTAMP 1000");
        execute("DELETE FROM %s USING TIMESTAMP 2000 WHERE k = 6");
        flush();
    }

    private void queryVectors() throws Throwable
    {
        assertRows(execute("SELECT k FROM %s ORDER BY v ANN OF [7.1, 1, 0, 1] LIMIT 1"), row(7));
        assertRows(execute("SELECT k FROM %s ORDER BY v ANN OF [0, 0, 0, 1] LIMIT 3"), row(0), row(1), row(2));
        assertRows(execute("SELECT k FROM %s WHERE s = 'a' ORDER BY v ANN OF [7.1, 1, 0, 1] LIMIT 2"), row(8), row(4));
        assertRowsOf("s = 'a' AND k = 20", 20);
    }
}
