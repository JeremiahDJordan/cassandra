/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.io.sstable.format.trie;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import javax.annotation.Nullable;

import com.google.common.base.Predicates;
import com.google.common.base.Throwables;
import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;
import org.junit.function.ThrowingRunnable;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.PackedCells;
import org.apache.cassandra.db.rows.PackedCellsBuilder;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.streaming.DseStreamTestUtil;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.SSTableLoader;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_TRIE_VERIFY_EXTERNAL_PATHS;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/// Tests what checks the tries of trie sstables besides their checksums, with sstables that are malformed but have the right
/// checksums.
public class TrieTablePathVerificationTest extends CQLTester
{
    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());

    private static final String CREATE_TABLE = "CREATE TABLE %s (pk int, ck text, v text, m map<text, text>, d map<double, text>, s map<text, text> static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND compression = {'class': 'NoopCompressor'}";

    private static final ClusteringComparator COMPARATOR = new ClusteringComparator(UTF8Type.instance);

    private SSTableFormat<?, ?> previousFormat;

    /// The size of an int key with its length in the root of a partition.
    private static final int KEY_SIZE = 1 + Integer.BYTES;

    private enum Malformation
    {
        /// A flag that no cell has.
        CELL_FLAGS("Invalid trie cell flags"),
        /// A text that is not UTF-8.
        CELL_VALUE("MarshalException"),
        /// A node with a code that no node has.
        NODE_CODE("invalid node code"),
        /// A row with a leaf that has no path to it.
        LEAF_WITHOUT_PATH("chained prefix to leaf nodes"),
        /// A row with a deletion branch.
        BRANCH_IN_ROW("Deletion branch below the root"),
        /// The rows of a partition in the wrong order.
        PATH_ORDER("key out of order"),
        /// A row that is in the frame of the partition before.
        CHILD_IN_OTHER_FRAME("outside of the TrieTable partition frame"),
        /// A cell of a column that the sstable does not have.
        UNKNOWN_COLUMN("is not one of its header's"),
        /// A cell of a simple column with more in its path.
        CELL_BELOW_COLUMN("below the column's key"),
        /// A row deletion that covers the whole partition.
        DELETION_KIND("outside a row"),
        /// A range tombstone that starts at a marker for the deletions of a column.
        COLUMN_LEVEL_RANGE("outside a row of a partition"),
        /// More packed cells than the payload has.
        PACKED_CELL_COUNT("Packed cells end"),
        PACKED_CELL_ORDER("Packed cells of column m out of order"),
        /// Packed cells with others below them.
        CELL_BELOW_PACKED_CELLS("without its column's marker"),
        /// A key of a packed cell that is not UTF-8.
        PACKED_CELL_PATH("Undecodable path of a packed cell"),
        /// Packed cells with keys that the trie does not order like their type.
        PACKED_DOUBLES("Packed cells of column d, whose cells must be below it"),
        /// Cells that are older than the deletion of their column, packed with it or below it.
        DELETED_PACKED_CELL("that the deletion of its column deletes"),
        DELETED_CELL("that the deletion of its column deletes"),
        STATIC_LIVENESS("Static row of a partition with a liveness"),
        /// A deletion with packed cells that the root of the partition does not tell of.
        UNFLAGGED_COLUMN_DELETION("with deletions of columns with the partition data"),
        /// Deletions that the root of the partition does not tell of.
        UNFLAGGED_DELETIONS("deletions that its partition data does not have"),
        ROW_COUNT("rows with the partition data"),
        LIVE_SUMMARY("but its content has"),
        /// The size of the data of a partition with packed cells.
        PACKED_CELLS_SUMMARY("but its content has"),
        /// A deletion that is newer than the newest one according to the root of the partition.
        MAX_DELETION_TIMESTAMP("after the maximum of the partition data"),
        /// Expiring data that the root of the partition does not tell of, at the timestamp that stands for none there.
        UNFLAGGED_EXPIRING_CELL("after the maximum of the partition data"),
        /// A deletion in the static row that the root of the partition does not tell of.
        UNFLAGGED_STATIC_DELETION("in the static row that is not in the partition data"),
        UNFLAGGED_PARTITION_DELETION("in the static row that is not in the partition data");

        final String expectedError;

        Malformation(String expectedError)
        {
            this.expectedError = expectedError;
        }

        /// Whether a scrub keeps the partition, as it can be read and is right when it is written anew.
        boolean isKeptByScrub()
        {
            switch (this)
            {
                case ROW_COUNT:
                case LIVE_SUMMARY:
                case PACKED_CELLS_SUMMARY:
                case MAX_DELETION_TIMESTAMP:
                case UNFLAGGED_EXPIRING_CELL:
                case UNFLAGGED_STATIC_DELETION:
                case UNFLAGGED_PARTITION_DELETION:
                case PACKED_DOUBLES:
                case DELETED_PACKED_CELL:
                case DELETED_CELL:
                    return true;
                default:
                    return false;
            }
        }
    }

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        PROPERTIES.close();
    }

    @Before
    public void selectTrieFormat()
    {
        previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
    }

    @Test
    public void testScrubChecksPaths() throws Throwable
    {
        for (Malformation malformation : Malformation.values())
        {
            // The static row keeps its liveness, which does no harm.
            if (malformation == Malformation.STATIC_LIVENESS)
                continue;
            TrieTableReader sstable = writeMalformed(malformation);
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstable, OperationType.SCRUB);
                 IScrubber scrubber = TrieTableFormat.getInstance().getScrubber(cfs, txn, new OutputHandler.LogOutput(), IScrubber.options().skipCorrupted().checkData().build()))
            {
                IScrubber.ScrubResult result = scrubber.scrubWithResult();
                assertEquals(malformation.toString(), malformation.isKeptByScrub() ? 0 : 1, result.badPartitions);
                assertEquals(malformation.toString(), malformation.isKeptByScrub() ? 2 : 1, result.goodPartitions);
            }
            assertRows(execute("SELECT v FROM %s WHERE pk = 1"), row("another one"));
            assertEquals(malformation.toString(), malformation.isKeptByScrub(), !execute("SELECT v FROM %s WHERE pk = 0").isEmpty());
            if (malformation == Malformation.PACKED_DOUBLES)
                assertRows(execute("SELECT d FROM %s WHERE pk = 0"), row(map(1.0, "the value")));
            verify(Iterables.getOnlyElement(cfs.getLiveSSTables()), IVerifier.options().extendedVerification(true).validateAllRows(true));
        }
    }

    @Test
    public void testVerify() throws Throwable
    {
        for (Malformation malformation : Malformation.values())
        {
            TrieTableReader sstable = writeMalformed(malformation);
            verify(sstable, IVerifier.options());
            verify(sstable, IVerifier.options().extendedVerification(true));

            Throwable failure = assertThrows(RuntimeException.class, () -> verify(sstable, IVerifier.options().extendedVerification(true).validateAllRows(true)));
            String trace = Throwables.getStackTraceAsString(failure);
            assertTrue(malformation + ": " + trace, trace.contains(malformation.expectedError));
            sstable.unmarkSuspect();

            byte[] data = Files.readAllBytes(sstable.getDataFile().toPath());
            data[0] ^= 1;
            Files.write(sstable.getDataFile().toPath(), data);
            dropCachedChunks();
            assertThrows(RuntimeException.class, () -> verify(sstable, IVerifier.options()));
            assertThrows(RuntimeException.class, () -> verify(sstable, IVerifier.options().extendedVerification(true)));
            sstable.unmarkSuspect();
        }
    }

    /// Statistics by which reads and compactions would leave out the sstable, although it has what they look for.
    @Test
    public void testVerifyStatistics() throws Throwable
    {
        MetadataCollector withoutCells = new MetadataCollector(COMPARATOR)
        {
            @Override
            public void update(CellData<?, ?> cell)
            {
            }
        };
        verifyStatistics(writePartitions((writer, row) -> writeRow(writer, row, new byte[]{ 0 }, cell("the value", 2000)), null, new TrieTablePartitionData(0, 0, 0, 0, Long.MIN_VALUE), withoutCells),
                         "Timestamps of a TrieTable partition from 1000 to 2000");

        MetadataCollector withOtherRows = new MetadataCollector(COMPARATOR)
        {
            @Override
            public void updateClusteringValues(Clustering<?> clustering)
            {
                super.updateClusteringValues(Clustering.make(bytes("b")));
            }
        };
        verifyStatistics(writePartitions(VALID_ROW, null, new TrieTablePartitionData(0, 0, 0, 0, Long.MIN_VALUE), withOtherRows), "outside of");

        MetadataCollector withoutPartitionDeletions = new MetadataCollector(COMPARATOR)
        {
            @Override
            public void updatePartitionDeletion(DeletionTime deletion)
            {
                update(deletion);
            }
        };
        verifyStatistics(writePartitions(VALID_ROW,
                                         RangeTrie.branch(ByteComparable.EMPTY, TrieBackedPartition.BYTE_COMPARABLE_VERSION, TrieTombstoneMarker.covering(500, 500, TrieTombstoneMarker.Kind.PARTITION)),
                                         new TrieTablePartitionData(TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS | TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION, 0, 0, 0, 500),
                                         withoutPartitionDeletions),
                         "without any according to its statistics");

        MetadataCollector withoutDeletionTimes = new MetadataCollector(COMPARATOR)
        {
            @Override
            public void update(CellData<?, ?> cell)
            {
                super.update(cell("the value", cell.timestamp()));
            }
        };
        verifyStatistics(writePartitions((writer, row) -> writeRow(writer, row, new byte[]{ 0 }, new BufferCellData(bytes("the value"), 1000, 2_000_000_000L, 1000, false)),
                                         null,
                                         new TrieTablePartitionData(TrieMemtable.PARTITION_FLAG_HAS_MAX_DELETION_TS | TrieMemtable.PARTITION_FLAG_HAS_CELL_OR_EXPIRING, 0, 0, 0, 1000),
                                         withoutDeletionTimes),
                         "Local deletion times of a TrieTable partition from 2000000000");
    }

    private void verifyStatistics(TrieTableReader sstable, String expectedError) throws Throwable
    {
        verify(sstable, IVerifier.options().extendedVerification(true));
        Throwable failure = assertThrows(RuntimeException.class, () -> verify(sstable, IVerifier.options().extendedVerification(true).validateAllRows(true)));
        String trace = Throwables.getStackTraceAsString(failure);
        assertTrue(trace, trace.contains(expectedError));
    }

    /// A byte that is read as false, where a read of the row does not find it.
    @Test
    public void testVerifyBooleanClustering() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck boolean, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND compression = {'class': 'NoopCompressor'}");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, true, 'the value')");
        flush();
        TrieTableReader sstable = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        verify(sstable, IVerifier.options().extendedVerification(true).validateAllRows(true));

        byte[] data = Files.readAllBytes(sstable.getDataFile().toPath());
        // the value, the end of the clustering and the code of the chain with both
        int clustering = new String(data, StandardCharsets.ISO_8859_1).indexOf("\u0001\u0038\u0071");
        assertTrue(ByteBufferUtil.bytesToHex(ByteBuffer.wrap(data)), clustering > 0);
        data[clustering] = 2;
        writeWithChecksums(sstable, data);
        assertRows(execute("SELECT ck FROM %s WHERE pk = 0"), row(false));
        assertEmpty(execute("SELECT ck FROM %s WHERE pk = 0 AND ck = false"));
        verifyStatistics(sstable, "Another representation of a clustering");
    }

    /// The representation of a tuple is not checked, but those of the other components are.
    @Test
    public void testVerifyBooleanBesideTuple() throws Throwable
    {
        for (String write : new String[]{ "INSERT INTO %s (pk, a, b, v) VALUES (0, true, (5, 6), 'the value')", "DELETE FROM %s WHERE pk = 0 AND a = true" })
        {
            createTable("CREATE TABLE %s (pk int, a boolean, b frozen<tuple<int, int>>, v text, PRIMARY KEY (pk, a, b)) WITH memtable = 'trie' AND compression = {'class': 'NoopCompressor'}");
            disableCompaction();
            execute(write);
            flush();
            TrieTableReader sstable = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
            verify(sstable, IVerifier.options().extendedVerification(true).validateAllRows(true));

            // the start of the clustering or, if both bounds have it, of the last one
            byte[] data = Files.readAllBytes(sstable.getDataFile().toPath());
            String text = new String(data, StandardCharsets.ISO_8859_1);
            int component = Math.max(text.lastIndexOf("\u0040\u0001"), text.lastIndexOf("\u0001\u0040"));
            assertTrue(write + ": " + ByteBufferUtil.bytesToHex(ByteBuffer.wrap(data)), component > 0);
            data[component + (data[component] == 1 ? 0 : 1)] = 2;
            writeWithChecksums(sstable, data);
            verifyStatistics(sstable, "Another representation of a ");
        }
    }

    @Test
    public void testPathsOfTableWithManyColumns() throws Throwable
    {
        // the indexes of the last ones take two bytes
        StringBuilder columns = new StringBuilder();
        for (int i = 0; i < 140; i++)
            columns.append(String.format("v%03d text, ", i));
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, " + columns + "d map<double, text>, m map<text, text>)");
        disableCompaction();
        for (int i = 0; i < 2; i++)
        {
            execute("INSERT INTO %s (pk, v001, v139) VALUES (?, 'x', 'y')", i);
            execute("UPDATE %s SET d = d + {1.0: 'x', 2.0: 'y'}, m = m + {'a': 'b'} WHERE pk = ?", i);
            flush();
        }
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            verify(sstable, IVerifier.options().extendedVerification(true).validateAllRows(true));
        compact();
        verify(Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables()), IVerifier.options().extendedVerification(true).validateAllRows(true));
    }

    @Test
    public void testPathsOfValidSSTables() throws Throwable
    {
        for (String compression : new String[]{ "{'enabled': false}", "{'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}" })
        {
            createTable("CREATE TABLE %s (pk int, ck text, s int static, sm map<int, text> static, v text, m map<int, text>, d map<double, text>, PRIMARY KEY (pk, ck)) WITH compression = " + compression);
            disableCompaction();
            for (int i = 0; i < 2; i++)
            {
                for (int pk = 0; pk < 10; pk++)
                {
                    execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, i);
                    for (int ck = 0; ck < 50; ck++)
                        execute("INSERT INTO %s (pk, ck, v, m) VALUES (?, ?, ?, ?)", pk, "ck" + ck, "v".repeat(ck), map(ck, "x", ck + 1, "y"));
                    execute("INSERT INTO %s (pk, ck, v) VALUES (?, 'expiring', 'v') USING TTL 10000", pk);
                    // elements that are too large to be packed, and others that cannot be
                    execute("UPDATE %s SET m = m + ? WHERE pk = ? AND ck = 'large'", map(i, "x".repeat(10000), i + 1, "y".repeat(10000)), pk);
                    execute("INSERT INTO %s (pk, ck, d) VALUES (?, 'doubles', ?)", pk, map(-1.0, "x", 2.0, "y"));
                    execute("UPDATE %s USING TTL 10000 SET sm[?] = 'x' WHERE pk = ?", i, pk);
                    execute("DELETE sm[7] FROM %s WHERE pk = ?", pk);
                    execute("DELETE m[1], d[2.0] FROM %s WHERE pk = ? AND ck = 'deleted'", pk);
                    execute("DELETE v FROM %s WHERE pk = ? AND ck = 'ck3'", pk);
                    execute("DELETE m[5] FROM %s WHERE pk = ? AND ck = 'ck5'", pk);
                    execute("DELETE m FROM %s WHERE pk = ? AND ck = 'ck6'", pk);
                    execute("DELETE FROM %s WHERE pk = ? AND ck = 'ck7'", pk);
                    execute("DELETE FROM %s WHERE pk = ? AND ck > 'ck2' AND ck < 'ck3'", pk);
                }
                execute("DELETE FROM %s WHERE pk = 3");
                flush();
            }
            for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
                verify(sstable, IVerifier.options().extendedVerification(true).validateAllRows(true));
            compact();
            verify(Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables()), IVerifier.options().extendedVerification(true).validateAllRows(true));
        }
    }

    @Test
    public void testImport() throws Throwable
    {
        for (Malformation malformation : Malformation.values())
        {
            Path directory = moveAway(writeMalformed(malformation));
            assertEquals(List.of(directory.toString()), importFrom(directory, true, false));
            try (WithProperties properties = new WithProperties().set(SSTABLE_TRIE_VERIFY_EXTERNAL_PATHS, false))
            {
                assertEquals(List.of(directory.toString()), importFrom(directory, true, true));
                assertTrue(getCurrentColumnFamilyStore().getLiveSSTables().isEmpty());
                assertEquals(List.of(), importFrom(directory, true, false));
            }
            assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
            // without verification
            assertEquals(List.of(), importFrom(directory, false, false));
            assertEquals(2, getCurrentColumnFamilyStore().getLiveSSTables().size());
        }
    }

    /// The indexes that an sstable does not have are built once it is verified.
    @Test
    public void testImportWithoutPrebuiltIndexes() throws Throwable
    {
        for (boolean verifySSTables : new boolean[]{ true, false })
        {
            Path directory = moveAway(write());
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            assertEquals(List.of(), importFrom(directory, verifySSTables, false));
            assertRows(execute("SELECT ck FROM %s WHERE v = 'a value'"), row("b"));
        }
    }

    @Test
    public void testBulkLoader() throws Throwable
    {
        requireNetworkWithoutDriver();
        for (Malformation malformation : Malformation.values())
        {
            Path directory = moveAway(writeMalformed(malformation));
            assertRefusedWithoutDiskError(() -> bulkLoad(directory));
            assertTrue(getCurrentColumnFamilyStore().getLiveSSTables().isEmpty());
        }

        Path directory = moveAway(write());
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        bulkLoad(directory);
        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 0"), row("a", "the value"), row("b", "a value"));
        assertRows(execute("SELECT ck FROM %s WHERE v = 'a value'"), row("b"));
    }

    @Test
    public void testImportOfValidSSTable() throws Throwable
    {
        Path directory = moveAway(write());
        assertEquals(List.of(), importFrom(directory, true, false));
        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 0"), row("a", "the value"), row("b", "a value"));
    }

    @Test
    public void testStreams() throws Throwable
    {
        for (Malformation malformation : Malformation.values())
        {
            TrieTableReader sstable = writeMalformed(malformation);
            assertRefusedWithoutDiskError(() -> stream(sstable, StreamOperation.BULK_LOAD));
            assertEquals(Collections.singleton(sstable), getCurrentColumnFamilyStore().getLiveSSTables());
            // nothing is left of what was received
            LifecycleTransaction.waitForDeletions();
            assertEquals(1, dataFiles(sstable.descriptor.directory));

            // the nodes of the cluster are trusted
            int received = 0;
            for (StreamOperation operation : new StreamOperation[]{ StreamOperation.REPAIR, StreamOperation.BOOTSTRAP, StreamOperation.REBUILD })
            {
                stream(sstable, operation);
                assertEquals(1 + ++received, getCurrentColumnFamilyStore().getLiveSSTables().size());
            }

            try (WithProperties properties = new WithProperties().set(SSTABLE_TRIE_VERIFY_EXTERNAL_PATHS, false))
            {
                stream(sstable, StreamOperation.BULK_LOAD);
                assertEquals(1 + ++received, getCurrentColumnFamilyStore().getLiveSSTables().size());
            }
        }
    }

    @Test
    public void testBulkLoadOfValidSSTable() throws Throwable
    {
        TrieTableReader sstable = write();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        stream(sstable, StreamOperation.BULK_LOAD);
        boolean streamEntireSSTables = DatabaseDescriptor.streamEntireSSTables();
        DatabaseDescriptor.setStreamEntireSSTables(false);
        try
        {
            DseStreamTestUtil.streamToThisNode(cfs, sstable, false, StreamOperation.BULK_LOAD);
        }
        finally
        {
            DatabaseDescriptor.setStreamEntireSSTables(streamEntireSSTables);
        }
        assertEquals(3, cfs.getLiveSSTables().size());
        assertRows(execute("SELECT ck, v FROM %s WHERE pk = 0"), row("a", "the value"), row("b", "a value"));
    }

    /// Checks that a bulk load refuses an sstable without anything that `disk_failure_policy` applies to.
    private static void assertRefusedWithoutDiskError(ThrowingRunnable bulkLoad)
    {
        List<Throwable> diskErrors = new CopyOnWriteArrayList<>();
        Consumer<Throwable> previousHandler = JVMStabilityInspector.getDiskErrorHandler();
        JVMStabilityInspector.setDiskErrorHandler(t -> {
            if (t instanceof CorruptSSTableException || t instanceof FSError)
                diskErrors.add(t);
        });
        try
        {
            Throwable failure = assertThrows(RuntimeException.class, bulkLoad);
            String trace = Throwables.getStackTraceAsString(failure);
            assertTrue(trace, trace.contains("Malformed trie sstable"));
            // as the task that receives the streams of a table does
            JVMStabilityInspector.inspectThrowable(failure);
        }
        finally
        {
            JVMStabilityInspector.setDiskErrorHandler(previousHandler);
        }
        assertEquals(List.of(), diskErrors);
    }

    private static void bulkLoad(Path directory) throws Throwable
    {
        SSTableLoader.Client client = new SSTableLoader.Client()
        {
            @Override
            public void init(String keyspace)
            {
                Token min = DatabaseDescriptor.getPartitioner().getMinimumToken();
                addRangeForEndpoint(new Range<>(min, min), FBUtilities.getBroadcastAddressAndPort());
            }

            @Override
            public TableMetadataRef getTableMetadata(String tableName)
            {
                return Schema.instance.getTableMetadataRef(KEYSPACE, tableName);
            }
        };
        new SSTableLoader(new File(directory), client, new OutputHandler.LogOutput()).stream().get();
    }

    private void stream(SSTableReader sstable, StreamOperation operation) throws Throwable
    {
        // Whole trie sstables are not received in other modes.
        StorageCompatibilityMode previousMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        try
        {
            DseStreamTestUtil.streamToThisNode(getCurrentColumnFamilyStore(), sstable, true, operation);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(previousMode);
        }
    }

    private void verify(SSTableReader sstable, IVerifier.Options.Builder options) throws Throwable
    {
        try (IVerifier verifier = sstable.getVerifier(getCurrentColumnFamilyStore(), new OutputHandler.LogOutput(), false, options.build()))
        {
            verifier.verify();
        }
    }

    private List<String> importFrom(Path directory, boolean verifySSTables, boolean extendedVerify)
    {
        return getCurrentColumnFamilyStore().importNewSSTables(Set.of(directory.toString()), false, false, verifySSTables, true, false, extendedVerify, true);
    }

    /// Moves the files of the only sstable of the table to another directory.
    private Path moveAway(TrieTableReader sstable) throws Throwable
    {
        getCurrentColumnFamilyStore().clearUnsafe();
        sstable.selfRef().release();
        Path directory = Files.createTempDirectory("import").resolve(KEYSPACE).resolve(sstable.descriptor.directory.name());
        Files.createDirectories(directory);
        for (Component component : sstable.descriptor.discoverComponents())
        {
            File file = sstable.descriptor.fileFor(component);
            Files.move(file.toPath(), directory.resolve(file.name()));
        }
        return directory;
    }

    private static int dataFiles(File directory)
    {
        return directory.tryList((dir, name) -> name.endsWith(Components.DATA.name)).length;
    }

    /// Writes an sstable with two partitions, after `statements` that add to it.
    private TrieTableReader write(String... statements) throws Throwable
    {
        createTable(CREATE_TABLE);
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 'a', 'the value') USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 'b', 'a value') USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 'a', 'another one') USING TIMESTAMP 1000");
        for (String statement : statements)
            execute(statement);
        flush();
        return (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
    }

    /// Writes an sstable with one chunk and two partitions, of which the second, that of the key 0, is malformed.
    private TrieTableReader writeMalformed(Malformation malformation) throws Throwable
    {
        switch (malformation)
        {
            case UNKNOWN_COLUMN:
                return writePartitions((writer, row) -> writeRow(writer, row, new byte[]{ 5 }, cell("the value", 1000)));
            case CELL_BELOW_COLUMN:
                return writePartitions((writer, row) -> writeRow(writer, row, new byte[]{ 0, 5 }, cell("the value", 1000)));
            case PACKED_CELL_PATH:
                return writePartitions((writer, row) -> {
                    writer.startCompactedRow(row, row.length, LivenessInfo.create(1000L, 1000));
                    writePackedCell(writer, append(row, 2), ByteBuffer.wrap(new byte[]{ (byte) 0xFF }), 1000);
                });
            case PACKED_DOUBLES:
                return writePartitions((writer, row) -> {
                    writer.startCompactedRow(row, row.length, LivenessInfo.create(1000L, 1000));
                    writePackedCell(writer, append(row, 1), bytes(1.0), 1000);
                });
            case DELETED_PACKED_CELL:
                return writePartitions((writer, row) -> writeDeletedCell(writer, row, 2, bytes("k1")));
            case DELETED_CELL:
                return writePartitions((writer, row) -> writeDeletedCell(writer, row, 1, bytes(1.0)));
            case STATIC_LIVENESS:
                return writePartitions((writer, row) -> {
                    writer.startCompactedRow(new byte[]{ (byte) TrieBackedPartition.STATIC_CLUSTERING_BYTE }, 1, LivenessInfo.create(1000L, 1000));
                    writeRow(writer, row, new byte[]{ 0 }, cell("the value", 1000));
                });
            case UNFLAGGED_EXPIRING_CELL:
                return writePartitions((writer, row) -> writeRow(writer, row, new byte[]{ 0 }, new BufferCellData(bytes("the value"), Long.MIN_VALUE, 2_000_000_000L, 1000, false)));
            case DELETION_KIND:
                return writePartitions(VALID_ROW, RangeTrie.branch(ByteComparable.EMPTY,
                                                                       TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                       TrieTombstoneMarker.covering(100, 100, TrieTombstoneMarker.Kind.ROW)));
            case COLUMN_LEVEL_RANGE:
                return writePartitions(VALID_ROW, columnLevelRange());
        }

        TrieTableReader sstable = writeToChange(malformation);
        byte[] data = Files.readAllBytes(sstable.getDataFile().toPath());
        String text = new String(data, StandardCharsets.ISO_8859_1);
        // The value of the first row's cell comes before the code of its leaf, a chain with the index of the column and the row.
        int valueStart = text.indexOf("the value");
        int chainCode = valueStart + "the value".length() + 2;
        // The size of the row that is not next to the node comes before the transitions to the rows, and the code after them. It
        // depends on whether there are complex columns which row is next to it.
        int transitions = Math.max(text.indexOf("ba\u0080"), text.indexOf("ba\u00A0"));
        assertTrue(malformation + ": " + ByteBufferUtil.bytesToHex(ByteBuffer.wrap(data)), transitions > 0);
        // The payload of the root of the partition is followed by its length and the code of the root.
        int root = lastRoot(sstable);
        int rootLength = data[root - 2];
        int rootStart = root - 2 - rootLength;
        int packedCells = text.indexOf("k1") - 2;
        switch (malformation)
        {
            case CELL_FLAGS:
                // the header and the timestamp come before the value
                assertEquals(0x44, data[valueStart - 2]);
                data[valueStart - 2] |= 0x10;
                break;
            case CELL_VALUE:
                data[valueStart] = (byte) 0xFF;
                break;
            case NODE_CODE:
                data[transitions + 2] = (byte) 0xC4;
                break;
            case LEAF_WITHOUT_PATH:
                assertEquals(0x70, data[chainCode]);
                data[chainCode] = 1;
                break;
            case BRANCH_IN_ROW:
                // The last two bytes of the value make room for the distance of a branch and its length, between the cell and the
                // liveness of the row, and the code says that they are there.
                int valueEnd = valueStart + "the value".length();
                assertEquals("21211b00702001f5", Hex.bytesToHex(data, valueEnd, 8));
                System.arraycopy(Hex.hexToBytes("1900700301" + "2001f7"), 0, data, valueEnd, 8);
                break;
            case PATH_ORDER:
                data[transitions] = 'a';
                data[transitions + 1] = 'b';
                break;
            case CHILD_IN_OTHER_FRAME:
                // where the leaf of the other partition ends
                int end = text.indexOf("another one") + "another one".length() + 1;
                int distance = transitions - 1 - end;
                assertTrue(distance > 0 && distance < 256);
                data[transitions - 1] = (byte) distance;
                break;
            case PACKED_CELL_COUNT:
                assertEquals(2 << 1, data[packedCells + 1]);
                data[packedCells + 1] = 3 << 1;
                break;
            case PACKED_CELL_ORDER:
                data[packedCells + 3] = '3';
                break;
            case CELL_BELOW_PACKED_CELLS:
                // Instead of a deletion, one microsecond before the row and with a local deletion time of five bytes, a cell with
                // a path of two bytes and a value of four.
                int deletion = text.indexOf("\u00C0\1\2");
                assertTrue(deletion > 0);
                data[deletion] = (byte) 0xDC;
                data[deletion + 1] = 1 << 1;
                data[deletion + 2] = 'k';
                data[deletion + 3] = '2';
                break;
            case UNFLAGGED_COLUMN_DELETION:
                clearFlag(data, rootStart, TrieTablePartitionData.PARTITION_FLAG_HAS_COLUMN_DELETIONS);
                break;
            case UNFLAGGED_DELETIONS:
                clearFlag(data, rootStart, TrieMemtable.PARTITION_FLAG_HAS_DELETION_BRANCH);
                break;
            case UNFLAGGED_STATIC_DELETION:
            case UNFLAGGED_PARTITION_DELETION:
                clearFlag(data, rootStart, TrieMemtable.PARTITION_FLAG_HAS_PARTITION_OR_STATIC_DELETION);
                break;
            case ROW_COUNT:
                // after the type, the key and the timestamp
                assertEquals(2, data[rootStart + KEY_SIZE + 2]);
                data[rootStart + KEY_SIZE + 2] = 3;
                break;
            case LIVE_SUMMARY:
            case PACKED_CELLS_SUMMARY:
                assertEquals(2, data[rootStart + KEY_SIZE + 2]);
                data[rootStart + KEY_SIZE + 3] ^= 1;
                break;
            case MAX_DELETION_TIMESTAMP:
                // the last field, a signed vint from the timestamp of the partition
                assertEquals(2 * 10, data[root - 3]);
                data[root - 3] = 2 * 9;
                break;
            default:
                throw new AssertionError(malformation);
        }
        writeWithChecksums(sstable, data);
        return sstable;
    }

    /// Replaces the data of an sstable with one chunk.
    private static void writeWithChecksums(TrieTableReader sstable, byte[] data) throws Throwable
    {
        int length = data.length - Integer.BYTES;
        ByteBuffer.wrap(data).putInt(length, (int) ChecksumType.CRC32.of(data, 0, length));
        Files.write(sstable.getDataFile().toPath(), data);
        Files.write(sstable.descriptor.fileFor(Components.DIGEST).toPath(),
                    String.valueOf(ChecksumType.CRC32.of(data, 0, data.length)).getBytes(StandardCharsets.UTF_8));
        dropCachedChunks();
    }

    /// Writes an sstable with what the malformation changes.
    private TrieTableReader writeToChange(Malformation malformation) throws Throwable
    {
        switch (malformation)
        {
            case BRANCH_IN_ROW:
                return write("UPDATE %s USING TIMESTAMP 1000 SET v = 'the value!!' WHERE pk = 0 AND ck = 'a'");
            case CELL_FLAGS:
                return write("UPDATE %s USING TIMESTAMP 1010 SET v = 'the value' WHERE pk = 0 AND ck = 'a'");
            case PACKED_CELL_COUNT:
            case PACKED_CELL_ORDER:
            case PACKED_CELLS_SUMMARY:
                return write("UPDATE %s USING TIMESTAMP 1000 SET m = m + {'k1': 'x1', 'k2': 'x2'} WHERE pk = 0 AND ck = 'a'");
            case UNFLAGGED_COLUMN_DELETION:
                return write("UPDATE %s USING TIMESTAMP 1000 SET m = {'k1': 'x1'} WHERE pk = 0 AND ck = 'a'");
            case CELL_BELOW_PACKED_CELLS:
                try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, "1"))
                {
                    return write("UPDATE %s USING TIMESTAMP 1000 SET m = {'k1': 'x1'} WHERE pk = 0 AND ck = 'a'");
                }
            case UNFLAGGED_DELETIONS:
            case MAX_DELETION_TIMESTAMP:
                return write("DELETE FROM %s USING TIMESTAMP 1010 WHERE pk = 0 AND ck = 'c'");
            case UNFLAGGED_STATIC_DELETION:
                return write("DELETE s FROM %s USING TIMESTAMP 1010 WHERE pk = 0");
            case UNFLAGGED_PARTITION_DELETION:
                return write("DELETE FROM %s USING TIMESTAMP 900 WHERE pk = 0");
            default:
                return write();
        }
    }

    private static int lastRoot(TrieTableReader sstable)
    {
        long root = 0;
        try (TrieTablePartitions partitions = sstable.partitions(null, false))
        {
            while (partitions.advance())
                root = partitions.root();
        }
        return (int) root;
    }

    private static void clearFlag(byte[] data, int rootStart, int flag)
    {
        // after the type and the key
        assertTrue((data[rootStart + KEY_SIZE + 1] & flag) != 0);
        data[rootStart + KEY_SIZE + 1] ^= flag;
    }

    private RangeTrie<TrieTombstoneMarker> columnLevelRange() throws Throwable
    {
        ByteComparable start = COMPARATOR.asByteComparable(ClusteringBound.inclusiveStartOf(Clustering.make(bytes("b"))));
        ByteComparable end = COMPARATOR.asByteComparable(ClusteringBound.inclusiveEndOf(Clustering.make(bytes("c"))));
        InMemoryRangeTrie<TrieTombstoneMarker> deletions = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
        InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> mutator = deletions.mutator(TrieBackedPartition.mergeTombstoneRanges(), Predicates.alwaysFalse());
        mutator.apply(RangeTrie.range(start, true, end, false, TrieBackedPartition.BYTE_COMPARABLE_VERSION, TrieTombstoneMarker.covering(100, 100, TrieTombstoneMarker.Kind.RANGE)));
        mutator.apply(RangeTrie.point(start, TrieBackedPartition.BYTE_COMPARABLE_VERSION, true, TrieTombstoneMarker.LevelMarker.COLUMN));
        return deletions;
    }

    /// Writes what is below the root of a partition with a row at the given path.
    private interface PartitionContent
    {
        void write(TrieTableWriter writer, byte[] row) throws Throwable;
    }

    private static final PartitionContent VALID_ROW = (writer, row) -> writeRow(writer, row, new byte[]{ 0 }, cell("the value", 1000));

    private static BufferCellData cell(String value, long timestamp)
    {
        return new BufferCellData(bytes(value), timestamp, Cell.NO_DELETION_TIME, Cell.NO_TTL, false);
    }

    private static byte[] append(byte[] path, int... more)
    {
        byte[] longer = Arrays.copyOf(path, path.length + more.length);
        for (int i = 0; i < more.length; i++)
            longer[path.length + i] = (byte) more[i];
        return longer;
    }

    /// Writes a row with one cell at the given path in it.
    private static void writeRow(TrieTableWriter writer, byte[] row, byte[] cellPath, BufferCellData cell)
    {
        writer.startCompactedRow(row, row.length, LivenessInfo.create(1000L, 1000));
        byte[] path = Arrays.copyOf(row, row.length + cellPath.length);
        System.arraycopy(cellPath, 0, path, row.length, cellPath.length);
        writer.addCompactedCell(path, path.length, cell);
    }

    private static void writePackedCell(TrieTableWriter writer, byte[] column, ByteBuffer key, long timestamp)
    {
        PackedCellsBuilder cells = new PackedCellsBuilder();
        cells.add(key, cell("the value", timestamp));
        writer.addCompactedCells(column, column.length, PackedCells.of(cells));
    }

    /// Writes a row with a complex column whose only cell is older than the deletion of the column.
    private static void writeDeletedCell(TrieTableWriter writer, byte[] row, int column, ByteBuffer key)
    {
        writeRow(writer, row, new byte[]{ 0 }, cell("the value", 1000));
        writer.startCompactedColumn(append(row, column), row.length + 1, DeletionTime.build(2000, 100));
        writer.addCompactedElement(key, cell("a value", 1500));
    }

    private TrieTableReader writePartitions(PartitionContent content) throws Throwable
    {
        return writePartitions(content, null);
    }

    private TrieTableReader writePartitions(PartitionContent content, @Nullable RangeTrie<TrieTombstoneMarker> deletions) throws Throwable
    {
        return writePartitions(content, deletions, new TrieTablePartitionData(0, 0, 0, 0, Long.MIN_VALUE), new MetadataCollector(COMPARATOR));
    }

    /// Writes the partition of the key 1 as [#write] does, and that of the key 0 with the given content, deletions and partition data.
    private TrieTableReader writePartitions(PartitionContent content,
                                            @Nullable RangeTrie<TrieTombstoneMarker> deletions,
                                            TrieTablePartitionData partitionData,
                                            MetadataCollector metadataCollector) throws Throwable
    {
        createTable(CREATE_TABLE);
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();
        byte[] row = ByteSourceInverse.readBytes(COMPARATOR.asByteComparable(Clustering.make(bytes("a"))).asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
        SSTableReader sstable;
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, cfs.metadata))
        {
            TrieTableWriter writer = (TrieTableWriter) TrieTableFormat.getInstance().getWriterFactory()
                                                                      .builder(cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables(), TrieTableFormat.getInstance()))
                                                                      .setKeyCount(2)
                                                                      .setTableMetadataRef(cfs.metadata)
                                                                      .setMetadataCollector(metadataCollector)
                                                                      .setSerializationHeader(new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), EncodingStats.NO_STATS))
                                                                      .addDefaultComponents(Collections.emptyList())
                                                                      .build(txn, cfs);
            writer.startCompactedPartition(cfs.decorateKey(bytes(1)), EncodingStats.NO_STATS);
            writeRow(writer, row, new byte[]{ 0 }, cell("another one", 1000));
            writer.finishCompactedPartition(new TrieTablePartitionData(0, 0, 0, 0, Long.MIN_VALUE), null);
            writer.startCompactedPartition(cfs.decorateKey(bytes(0)), EncodingStats.NO_STATS);
            content.write(writer, row);
            writer.finishCompactedPartition(partitionData, deletions);
            sstable = writer.finish(true, null);
            txn.finish();
        }
        cfs.addSSTable(sstable);
        return (TrieTableReader) sstable;
    }

    private static void dropCachedChunks()
    {
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();
    }
}
