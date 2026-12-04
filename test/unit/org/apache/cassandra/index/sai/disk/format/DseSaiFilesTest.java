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

package org.apache.cassandra.index.sai.disk.format;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.CRC32;

import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseVersion;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The SAI files DSE 6.8 ({@code aa}) and DSE 6.9 ({@code ca}) wrote for the collection table of the fixtures, in
 * storage_compatibility_mode DSE_6_8 and DSE_6_9: a node starting with them serves them without building the index,
 * and writes the same rows in files of the same version and names, the per-sstable ones byte for byte as DSE did.
 */
public class DseSaiFilesTest extends CQLTester
{
    private static final String KEYSPACE_NAME = "test_ks";
    private static final String TABLE_NAME = "t";
    private static final String INDEX_NAME = "t_v_sai";
    private static final String FIXTURE_PREFIX = "bb-1-bti-";
    private static final List<String> COLUMNS = List.of("id", "ck", "fu", "l", "m", "n", "s", "tp", "u", "v");
    // the highest k of the values 'val<k>' of either fixture
    private static final int MAX_VALUE = 202;
    // the table of the long terms fixture, whose v of k is longTerm(k)
    private static final Path LONG_TERMS_FIXTURE = DseFixtures.ROOT.resolve("sai").resolve("dse-6.8.66");
    private static final String LONG_TERMS_TABLE = "t100";
    private static final String LONG_TERMS_INDEX = "t100_v_idx";
    private static final int LONG_TERMS_ROWS = 100;
    private static final Comparator<List<Object>> ROW_ORDER = Comparator.<List<Object>, Integer>comparing(row -> (Integer) row.get(0))
                                                                        .thenComparing(row -> (String) row.get(1));

    // bti bb, as the mode writes, set before the sstable formats load: ca encodes primary keys at the version of their sstable
    private static final WithProperties TRIE_VERSION = new WithProperties().set(CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION, "bb");

    private static final Injections.Counter INDEX_BUILDS = Injections.newCounter("DseSaiIndexBuilds")
                                                                     .add(newInvokePoint().onClass(CompactionManager.class).onMethod("submitIndexBuild"))
                                                                     .build();

    // the per-sstable components a flush writes byte for byte as DSE did; the aa partition offsets point into the data
    // file, and the column completion marker holds the digest of the index definition, where DSE's is empty
    private static final Map<Version, Set<String>> IDENTICAL =
        Map.of(Version.AA, Set.of("SAI_GroupComplete.db", "SAI_GroupMeta.db", "SAI_TokenValues.db"),
               Version.CA, Set.of("SAI+ca+GroupComplete.db", "SAI+ca+GroupMeta.db", "SAI+ca+PrimaryKeyBlockOffsets.db",
                                  "SAI+ca+PrimaryKeyBlocks.db", "SAI+ca+PrimaryKeyTrie.db", "SAI+ca+TokenValues.db"));

    private StorageCompatibilityMode mode;

    // declared here so that running it initializes this class, setting TRIE_VERSION before the sstable formats load
    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
    }

    @AfterClass
    public static void restoreTrieVersion()
    {
        TRIE_VERSION.close();
    }

    @Before
    public void setUp() throws Throwable
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        Assume.assumeFalse(CassandraRelevantProperties.SAI_CURRENT_VERSION.isPresent());
        Injections.inject(INDEX_BUILDS);
    }

    @After
    public void tearDown()
    {
        Injections.deleteAll();
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        schemaChange("DROP KEYSPACE IF EXISTS " + KEYSPACE_NAME);
    }

    @Test
    public void testDse68()
    {
        testSaiFiles(DseVersion.DSE_6_8_65, StorageCompatibilityMode.DSE_6_8, Version.AA);
    }

    @Test
    public void testDse69()
    {
        testSaiFiles(DseVersion.DSE_6_9_26, StorageCompatibilityMode.DSE_6_9, Version.CA);
    }

    /**
     * DSE 6.8 writes the terms of an index of long values with a footer checksum that doesn't match them: verify checks
     * only their structure, and leaves the index as DSE wrote it.
     */
    @Test
    public void testDse68LongTermsVerify() throws Throwable
    {
        byte[] terms = Files.readAllBytes(LONG_TERMS_FIXTURE.resolve(FIXTURE_PREFIX + "SAI_" + LONG_TERMS_INDEX + "_TermsData.db"));
        CRC32 crc = new CRC32();
        crc.update(terms, 0, terms.length - Long.BYTES);
        assertThat(ByteBuffer.wrap(terms, terms.length - Long.BYTES, Long.BYTES).getLong()).isNotEqualTo(crc.getValue());

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        ColumnFamilyStore cfs = createLongTermsSchema();
        List<Path> files;
        try (Stream<Path> s = Files.list(LONG_TERMS_FIXTURE))
        {
            files = s.sorted().collect(Collectors.toList());
        }
        startWithFiles(cfs, LONG_TERMS_INDEX, files);
        assertThat(INDEX_BUILDS.get()).isZero();

        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        verify(cfs, sstable);
        assertThat(saiDigests(sstable.descriptor)).isEqualTo(digests(LONG_TERMS_FIXTURE, FIXTURE_PREFIX));
        for (int k = 0; k < LONG_TERMS_ROWS; k++)
            assertRows(execute("SELECT k FROM test_ks." + LONG_TERMS_TABLE + " WHERE v = ?", longTerm(k)), row(k));
        assertThat(INDEX_BUILDS.get()).isZero();
    }

    private ColumnFamilyStore createLongTermsSchema()
    {
        schemaChange("CREATE KEYSPACE " + KEYSPACE_NAME + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TABLE test_ks." + LONG_TERMS_TABLE + " (k int PRIMARY KEY, v text) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        schemaChange("CREATE CUSTOM INDEX " + LONG_TERMS_INDEX + " ON test_ks." + LONG_TERMS_TABLE + " (v) USING 'StorageAttachedIndex'");
        waitForIndexQueryable(KEYSPACE_NAME, LONG_TERMS_INDEX);
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE_NAME).getColumnFamilyStore(LONG_TERMS_TABLE);
        cfs.disableAutoCompaction();
        return cfs;
    }

    /** Verifies the sstable as {@code nodetool verify} does without {@code --quick}. */
    private static void verify(ColumnFamilyStore cfs, SSTableReader sstable)
    {
        try (IVerifier verifier = sstable.getVerifier(cfs, new OutputHandler.LogOutput(), false, IVerifier.options().build()))
        {
            verifier.verify();
        }
    }

    private void testSaiFiles(DseVersion fixture, StorageCompatibilityMode dseMode, Version version)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
        ColumnFamilyStore dseCfs = startWithFixture(fixture);
        SSTableReader dseSSTable = Iterables.getOnlyElement(dseCfs.getLiveSSTables());
        assertThat(INDEX_BUILDS.get()).isZero();
        assertThat(sstableIndex(dseCfs, dseSSTable).getVersion()).isEqualTo(version);
        Map<String, String> dseFiles = saiDigests(dseSSTable.descriptor);
        assertThat(dseFiles).isEqualTo(fixtureSaiDigests(fixture));
        Map<String, List<List<Object>>> dseAnswers = answers();
        assertThat(dseAnswers).isEqualTo(documentedRows(fixture));

        List<ByteBuffer[]> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT " + String.join(", ", COLUMNS) + " FROM test_ks.t"))
            rows.add(COLUMNS.stream().map(c -> row.has(c) ? row.getBytes(c) : ByteBufferUtil.UNSET_BYTE_BUFFER).toArray(ByteBuffer[]::new));
        schemaChange("DROP KEYSPACE " + KEYSPACE_NAME);

        ColumnFamilyStore cfs = createFixtureSchema();
        writeFixtureRows(rows);
        flush(KEYSPACE_NAME, TABLE_NAME);
        SSTableReader written = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertThat(written.descriptor.version.version).isEqualTo("bb");
        assertThat(sstableIndex(cfs, written).getVersion()).isEqualTo(version);
        Map<String, String> files = saiDigests(written.descriptor);
        assertThat(files.keySet()).isEqualTo(dseFiles.keySet());
        Set<String> identical = files.keySet().stream().filter(name -> files.get(name).equals(dseFiles.get(name))).collect(Collectors.toSet());
        assertThat(identical).containsAll(IDENTICAL.get(version));
        assertThat(answers()).isEqualTo(dseAnswers);

        INDEX_BUILDS.reset();
        cfs.indexManager.rebuildIndexesBlocking(Set.of(INDEX_NAME));
        assertThat(INDEX_BUILDS.get()).isPositive();
        assertThat(answers()).isEqualTo(dseAnswers);
    }

    /**
     * Creates the table and its index and does to it what a node start does to a table whose directory holds the
     * sstable of {@code fixture}: the directory is cleaned, the sstables are opened before the index exists, then the
     * index is registered while the node is starting and its pre-join task runs.
     */
    private ColumnFamilyStore startWithFixture(DseVersion fixture)
    {
        try
        {
            return startWithFiles(createFixtureSchema(), INDEX_NAME, DseFixtures.sstableComponents(fixture));
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }

    private ColumnFamilyStore startWithFiles(ColumnFamilyStore cfs, String indexName, List<Path> files)
    {
        try
        {
            IndexMetadata index = cfs.metadata().indexes.get(indexName).orElseThrow();
            cfs.indexManager.removeIndex(indexName);

            Path directory = cfs.getDirectories().getDirectoryForNewSSTables().toPath();
            for (Path file : files)
                Files.copy(file, directory.resolve(file.getFileName()));
            ColumnFamilyStore.scrubDataDirectories(cfs.metadata());
            assertThat(cfs.getStorageHandler().loadInitialSSTables()).hasSize(1);

            INDEX_BUILDS.reset();
            StorageService.instance.setStartingModeUnsafe();
            try
            {
                cfs.indexManager.addIndex(index, true).get();
                cfs.indexManager.executePreJoinTasksBlocking(false);
            }
            finally
            {
                StorageService.instance.setNormalModeUnsafe();
            }
            waitForIndexQueryable(KEYSPACE_NAME, indexName);
            return cfs;
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
    }

    private ColumnFamilyStore createFixtureSchema()
    {
        schemaChange("CREATE KEYSPACE " + KEYSPACE_NAME + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        schemaChange("CREATE TYPE test_ks.addr (street text, zip int)");
        schemaChange("CREATE TABLE test_ks.t (id int, ck text, fu frozen<addr>, l list<int>, m map<text, int>, n bigint, s int static, " +
                     "tp frozen<tuple<int, text>>, u addr, v text, PRIMARY KEY (id, ck)) WITH CLUSTERING ORDER BY (ck ASC) " +
                     "AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        schemaChange("CREATE CUSTOM INDEX " + INDEX_NAME + " ON test_ks.t (v) USING 'StorageAttachedIndex'");
        waitForIndexQueryable(KEYSPACE_NAME, INDEX_NAME);
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE_NAME).getColumnFamilyStore(TABLE_NAME);
        cfs.disableAutoCompaction();
        return cfs;
    }

    /**
     * Writes the rows read from a fixture with the statements of test/data/dse-compat/README.md: partitions 1 and 3 as
     * listed there, the other rows and the static value of partition 3 with the values read, v = 'val3' for (2, ck1),
     * then the three deletions.
     */
    private void writeFixtureRows(List<ByteBuffer[]> rows)
    {
        for (int i : new int[]{ 1, 3 })
        {
            for (int j = 1; j <= 2; j++)
            {
                int k = 2 * (i - 1) + j;
                execute(String.format("INSERT INTO test_ks.t (id, ck, fu, l, m, n, s, tp, u, v) VALUES (%d, 'ck%d', {street: 'Street%d', zip: %d}, " +
                                      "[%d, %d, %d], {'m': %d}, %d, %d, (%d, 'tuple%d'), {street: 'Avenue%d', zip: %d}, 'val%d')",
                                      i, j, i, 100000 + i, i, i + 1, i + 2, i, 100 * k, 10 * i, i, i, i, 200000 + i, k));
            }
        }
        String insert = "INSERT INTO test_ks.t (" + String.join(", ", COLUMNS) + ") VALUES (" +
                        COLUMNS.stream().map(c -> "?").collect(Collectors.joining(", ")) + ')';
        int ck = COLUMNS.indexOf("ck");
        int v = COLUMNS.indexOf("v");
        for (ByteBuffer[] row : rows)
        {
            if (row[ck] == ByteBufferUtil.UNSET_BYTE_BUFFER)
            {
                // the static row of partition 3
                execute("INSERT INTO test_ks.t (id, s) VALUES (?, ?)", row[0], row[COLUMNS.indexOf("s")]);
                continue;
            }
            if (row[v] == ByteBufferUtil.UNSET_BYTE_BUFFER)
            {
                row = row.clone();
                row[v] = UTF8Type.instance.decompose("val3");
            }
            execute(insert, (Object[]) row);
        }
        execute("DELETE FROM test_ks.t WHERE id = 1");
        execute("DELETE v FROM test_ks.t WHERE id = 2 AND ck = 'ck1'");
        execute("DELETE FROM test_ks.t WHERE id = 3 AND ck >= 'ck1' AND ck <= 'ck2'");
    }

    /** The rows of each value, and of an IN on some of them in {@link #ROW_ORDER}, through the index. */
    private Map<String, List<List<Object>>> answers()
    {
        Map<String, List<List<Object>>> answers = new LinkedHashMap<>();
        for (int k = 1; k <= MAX_VALUE + 1; k++)
            answers.put("val" + k, rows("SELECT id, ck FROM test_ks.t WHERE v = ?", "val" + k));
        List<List<Object>> in = rows("SELECT id, ck FROM test_ks.t WHERE v IN ('val4', 'val50', 'val3', 'val200')");
        in.sort(ROW_ORDER);
        answers.put("in", in);
        return answers;
    }

    /**
     * The rows of each value the README lists: partitions 1 and 3 and v of (2, ck1) deleted, and v = {@code 'val<k>'}
     * for the others, with k = 2 * (id - 1) + j in the 6.8.65 set and in partition 2 of the 6.9.26 set, and
     * k = 2 * id + j in the other partitions of the 6.9.26 set (j is 1 for ck1, 2 for ck2), and those of the IN.
     */
    private static Map<String, List<List<Object>>> documentedRows(DseVersion fixture)
    {
        Map<String, List<List<Object>>> rows = new LinkedHashMap<>();
        for (int k = 1; k <= MAX_VALUE + 1; k++)
            rows.put("val" + k, new ArrayList<>());
        for (int i = 2; i <= 100; i++)
        {
            for (int j = 1; j <= 2; j++)
            {
                if (i == 3 || (i == 2 && j == 1))
                    continue;
                int k = fixture == DseVersion.DSE_6_8_65 || i == 2 ? 2 * (i - 1) + j : 2 * i + j;
                rows.get("val" + k).add(List.of(i, "ck" + j));
            }
        }
        List<List<Object>> in = Stream.of("val4", "val50", "val3", "val200").flatMap(v -> rows.get(v).stream()).sorted(ROW_ORDER).collect(Collectors.toList());
        rows.put("in", in);
        return rows;
    }

    private List<List<Object>> rows(String query, Object... values)
    {
        List<List<Object>> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : execute(query, values))
            rows.add(List.of(row.getInt("id"), row.getString("ck")));
        return rows;
    }

    private static SSTableIndex sstableIndex(ColumnFamilyStore cfs, SSTableReader sstable)
    {
        StorageAttachedIndex index = (StorageAttachedIndex) cfs.indexManager.getIndexByName(INDEX_NAME);
        return index.getIndexContext().getView().getSSTableIndex(sstable.descriptor);
    }

    /** The first 200 hex digits of the SHA-256 of {@code "<k>-0"}, then of {@code "<k>-1"}, and so on. */
    private static String longTerm(int k) throws NoSuchAlgorithmException
    {
        MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
        StringBuilder term = new StringBuilder();
        for (int i = 0; term.length() < 200; i++)
            term.append(Hex.bytesToHex(sha256.digest((k + "-" + i).getBytes(StandardCharsets.UTF_8))));
        return term.substring(0, 200);
    }

    /** A digest of each SAI file of the sstable, by its name without the sstable's prefix. */
    private static Map<String, String> saiDigests(Descriptor descriptor)
    {
        String prefix = descriptor.filenamePart() + Descriptor.FILENAME_SEPARATOR;
        return digests(descriptor.directory.toPath(), prefix);
    }

    private static Map<String, String> fixtureSaiDigests(DseVersion fixture)
    {
        return digests(DseFixtures.sstableDirectory(fixture), FIXTURE_PREFIX);
    }

    private static Map<String, String> digests(Path directory, String prefix)
    {
        Map<String, String> digests = new TreeMap<>();
        try (Stream<Path> files = Files.list(directory))
        {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList()))
            {
                String name = file.getFileName().toString();
                if (name.startsWith(prefix + "SAI"))
                    digests.put(name.substring(prefix.length()), Hex.bytesToHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file))));
            }
        }
        catch (IOException | NoSuchAlgorithmException e)
        {
            throw new AssertionError(e);
        }
        return digests;
    }
}
