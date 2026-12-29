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

package org.apache.cassandra.io.sstable.format.trie;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.compaction.CompactionController;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TrieCompactionMerger;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.SSTableFlushObserver;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TrieTableFlushObserverTest extends CQLTester
{
    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());

    private SSTableFormat<?, ?> previousFormat;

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
        if (previousFormat != null)
            DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testRequiresDataFilePositionAcceptanceAndRejection() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();

        // Default observer requires data file position and is refused.
        SSTableFlushObserver positionDependent = new SSTableFlushObserver()
        {
            @Override
            public void begin() {}

            @Override
            public void startPartition(DecoratedKey key, long keyPosition, long keyPositionForSASI) {}

            @Override
            public void staticRow(Row staticRow) {}

            @Override
            public void nextUnfilteredCluster(Unfiltered unfiltered) {}

            @Override
            public void complete(SSTable ssTable) {}
        };
        assertTrue(positionDependent.requiresDataFilePosition());
        assertThrows(UnsupportedOperationException.class, () -> openWriter(cfs, metadata, positionDependent).close());

        // Custom observer that does not require data file position is accepted.
        RecordingObserver accepted = new RecordingObserver(false, metadata);
        assertFalse(accepted.requiresDataFilePosition());
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata);
             TrieTableWriter writer = openWriter(cfs, metadata, txn, accepted))
        {
            assertNotNull(writer);
        }

        // Version AA SAI writer requires data file positions and is refused; GA and JA do not.
        SSTableFormat<?, ?> btiFormat = BtiFormat.getInstance();
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata))
        {
            SAIUtil.setCurrentVersion(Version.AA);
            Descriptor aaDesc = cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables(), btiFormat);
            StorageAttachedIndexWriter aaWriter = new StorageAttachedIndexWriter(IndexDescriptor.empty(aaDesc),
                                                                                 metadata,
                                                                                 Collections.emptyList(),
                                                                                 txn,
                                                                                 1,
                                                                                 cfs.metric);
            assertTrue(aaWriter.requiresDataFilePosition());
            assertThrows(UnsupportedOperationException.class, () -> openWriter(cfs, metadata, aaWriter).close());
            aaWriter.abort(null);

            SAIUtil.setCurrentVersion(Version.GA);
            Descriptor gaDesc = cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables());
            StorageAttachedIndexWriter gaWriter = new StorageAttachedIndexWriter(IndexDescriptor.empty(gaDesc),
                                                                                 metadata,
                                                                                 Collections.emptyList(),
                                                                                 txn,
                                                                                 1,
                                                                                 cfs.metric);
            assertFalse(gaWriter.requiresDataFilePosition());
            gaWriter.abort(null);

            SAIUtil.setCurrentVersion(Version.JA);
            Descriptor jaDesc = cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables());
            StorageAttachedIndexWriter jaWriter = new StorageAttachedIndexWriter(IndexDescriptor.empty(jaDesc),
                                                                                 metadata,
                                                                                 Collections.emptyList(),
                                                                                 txn,
                                                                                 1,
                                                                                 cfs.metric);
            assertFalse(jaWriter.requiresDataFilePosition());
            jaWriter.abort(null);
        }
    }

    @Test
    public void testClusteredObserverNotificationsAcrossFlushCompactionAndIndexBuild() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND gc_grace_seconds = 864000");
        disableCompaction();

        // Partition 1 has a live static row and two live regular rows.
        execute("INSERT INTO %s (pk, s) VALUES (1, 100) USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (1, 1, 11, 12) USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (1, 2, 21, 22) USING TIMESTAMP 1000");
        // Partition 2 has a partition-level deletion only and no rows.
        execute("DELETE FROM %s USING TIMESTAMP 500 WHERE pk = 2");
        // Partition 3 has a partition-level deletion and a newer live row.
        execute("DELETE FROM %s USING TIMESTAMP 300 WHERE pk = 3");
        execute("INSERT INTO %s (pk, ck, a) VALUES (3, 1, 31) USING TIMESTAMP 400");
        // Partition 4 has a row-deletion-only row, a cell-deletion-only row, and a live row.
        execute("DELETE FROM %s USING TIMESTAMP 600 WHERE pk = 4 AND ck = 1");
        execute("DELETE a FROM %s USING TIMESTAMP 600 WHERE pk = 4 AND ck = 2");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (4, 3, 41, 42) USING TIMESTAMP 600");
        // Partition 5 has a range deletion and a live row.
        execute("DELETE FROM %s USING TIMESTAMP 700 WHERE pk = 5 AND ck >= 10 AND ck <= 20");
        execute("INSERT INTO %s (pk, ck, a) VALUES (5, 1, 51) USING TIMESTAMP 700");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();

        // Flush with a full-row observer and verify scanRowsForIndexBuild on the flushed SSTable.
        RecordingObserver flushFullObserver = new RecordingObserver(false, metadata);
        SSTableReader flushedFromFull = writeMemtableToTrieSSTable(cfs, metadata, flushFullObserver);
        try
        {
            assertExpectedClusteredFullRowEvents("flush(full-row)", flushFullObserver, false);

            RecordingObserver scanFlushed = scanForIndexBuild((TrieTableReader) flushedFromFull, metadata);
            assertExpectedClusteredFullRowEvents("scanRowsForIndexBuild(flushed)", scanFlushed, false);
        }
        finally
        {
            flushedFromFull.selfRef().release();
        }

        // Flush with a primary-key-only observer.
        RecordingObserver flushPkOnlyObserver = new RecordingObserver(true, metadata);
        SSTableReader flushedFromPkOnly = writeMemtableToTrieSSTable(cfs, metadata, flushPkOnlyObserver);
        try
        {
            assertExpectedClusteredPrimaryKeyEvents("flush(pk-only)", flushPkOnlyObserver);
        }
        finally
        {
            flushedFromPkOnly.selfRef().release();
        }

        // Flush through SortedTableWriter (BTI) to verify partitionLevelDeletion on non-trie SSTables too.
        RecordingObserver btiObserver = new RecordingObserver(false, metadata);
        SSTableReader btiFlushed = writeMemtableToBtiSSTable(cfs, metadata, btiObserver);
        try
        {
            assertPartitionOnlyDeletion("bti-flush", btiObserver, 2, 500L);
            PartitionRecord btiP3 = btiObserver.partition(3);
            assertNotNull(btiP3);
            assertNotNull(btiP3.partitionDeletion);
            assertEquals(300L, btiP3.partitionDeletion.markedForDeleteAt());
            assertTrue(btiP3.deletionBeforeRows);
            assertNull(btiObserver.partition(1).partitionDeletion);
        }
        finally
        {
            btiFlushed.selfRef().release();
        }

        // Compact across two flushed SSTables via TrieCompactionMerger.
        flush();
        execute("INSERT INTO %s (pk, ck, b) VALUES (1, 1, 120) USING TIMESTAMP 2000");
        execute("DELETE FROM %s USING TIMESTAMP 800 WHERE pk = 6");
        execute("DELETE FROM %s USING TIMESTAMP 650 WHERE pk = 4 AND ck = 1");
        execute("DELETE b FROM %s USING TIMESTAMP 650 WHERE pk = 4 AND ck = 2");
        flush();

        Set<SSTableReader> inputs = cfs.getLiveSSTables();
        assertEquals(2, inputs.size());

        RecordingObserver compactionObserver = new RecordingObserver(false, metadata);
        SSTableReader compacted = compactWithObserver(cfs, metadata, inputs, compactionObserver);
        try
        {
            assertExpectedClusteredFullRowEvents("compaction(merge)", compactionObserver, true);
            assertPartitionOnlyDeletion("compaction(merge)", compactionObserver, 6, 800L);

            RecordingObserver scanCompacted = scanForIndexBuild((TrieTableReader) compacted, metadata);
            assertExpectedClusteredFullRowEvents("scanRowsForIndexBuild(compacted)", scanCompacted, true);
            assertPartitionOnlyDeletion("scanRowsForIndexBuild(compacted)", scanCompacted, 6, 800L);

            // Single-input compaction exercises the copyPartition path.
            RecordingObserver copyObserver = new RecordingObserver(false, metadata);
            SSTableReader copied = compactWithObserver(cfs, metadata, Collections.singleton(compacted), copyObserver);
            try
            {
                assertExpectedClusteredFullRowEvents("compaction(copy)", copyObserver, true);
                assertPartitionOnlyDeletion("compaction(copy)", copyObserver, 6, 800L);
            }
            finally
            {
                copied.selfRef().release();
            }
        }
        finally
        {
            compacted.selfRef().release();
        }
    }

    @Test
    public void testSkinnyObserverNotificationsAcrossFlushCompactionAndIndexBuild() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, a int, b int) " +
                    "WITH memtable = 'trie' AND gc_grace_seconds = 864000");
        disableCompaction();

        // Partition 1 has a live row.
        execute("INSERT INTO %s (pk, a, b) VALUES (1, 10, 20) USING TIMESTAMP 1000");
        // Partition 2 has a partition-level deletion only and no rows.
        execute("DELETE FROM %s USING TIMESTAMP 500 WHERE pk = 2");
        // Partition 3 has a partition-level deletion and a newer live row.
        execute("DELETE FROM %s USING TIMESTAMP 300 WHERE pk = 3");
        execute("INSERT INTO %s (pk, a) VALUES (3, 30) USING TIMESTAMP 400");
        // Partition 4 has a cell-deletion-only row.
        execute("DELETE a FROM %s USING TIMESTAMP 600 WHERE pk = 4");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata metadata = cfs.metadata();

        RecordingObserver flushFullObserver = new RecordingObserver(false, metadata);
        SSTableReader flushed = writeMemtableToTrieSSTable(cfs, metadata, flushFullObserver);
        try
        {
            assertExpectedSkinnyEvents("skinny-flush(full-row)", flushFullObserver, false);

            RecordingObserver scanFlushed = scanForIndexBuild((TrieTableReader) flushed, metadata);
            assertExpectedSkinnyEvents("skinny-scan(flushed)", scanFlushed, false);
        }
        finally
        {
            flushed.selfRef().release();
        }

        RecordingObserver flushPkObserver = new RecordingObserver(true, metadata);
        SSTableReader flushedPk = writeMemtableToTrieSSTable(cfs, metadata, flushPkObserver);
        try
        {
            assertPartitionOnlyDeletion("skinny-flush(pk-only)", flushPkObserver, 2, 500L);
            assertEquals(300L, flushPkObserver.partition(3).partitionDeletion.markedForDeleteAt());
            assertTrue(flushPkObserver.partition(3).deletionBeforeRows);
            assertEquals(1, flushPkObserver.partition(3).skinnyRowCount);
            assertEquals(1, flushPkObserver.partition(4).skinnyRowCount);
        }
        finally
        {
            flushedPk.selfRef().release();
        }

        flush();
        execute("DELETE b FROM %s USING TIMESTAMP 650 WHERE pk = 4");
        execute("DELETE FROM %s USING TIMESTAMP 800 WHERE pk = 5");
        flush();

        RecordingObserver compactionObserver = new RecordingObserver(false, metadata);
        SSTableReader compacted = compactWithObserver(cfs, metadata, cfs.getLiveSSTables(), compactionObserver);
        try
        {
            assertExpectedSkinnyEvents("skinny-compaction", compactionObserver, true);
            assertPartitionOnlyDeletion("skinny-compaction", compactionObserver, 5, 800L);

            RecordingObserver scanCompacted = scanForIndexBuild((TrieTableReader) compacted, metadata);
            assertExpectedSkinnyEvents("skinny-scan(compacted)", scanCompacted, true);
            assertPartitionOnlyDeletion("skinny-scan(compacted)", scanCompacted, 5, 800L);
        }
        finally
        {
            compacted.selfRef().release();
        }
    }

    private static void assertExpectedClusteredFullRowEvents(String context, RecordingObserver observer, boolean compacted)
    {
        PartitionRecord p1 = observer.partition(1);
        assertNotNull(context + " pk 1 missing", p1);
        assertNull(context + " pk 1 should have no partition deletion", p1.partitionDeletion);
        assertTrue(context + " pk 1 should have static row", p1.sawStaticRow);
        assertEquals(context + " pk 1 regular clusterings", List.of(1, 2), p1.regularClusterings);
        RowSnapshot p1ck1 = p1.rowsByCk.get(1);
        assertNotNull(p1ck1);
        assertTrue(p1ck1.rowDeletion.isLive());
        assertFalse(p1ck1.livenessEmpty);

        assertPartitionOnlyDeletion(context, observer, 2, 500L);

        PartitionRecord p3 = observer.partition(3);
        assertNotNull(context + " pk 3 missing", p3);
        assertNotNull(context + " pk 3 missing partition deletion", p3.partitionDeletion);
        assertEquals(300L, p3.partitionDeletion.markedForDeleteAt());
        assertTrue(context + " pk 3 partition deletion must precede rows", p3.deletionBeforeRows);
        assertEquals(context + " pk 3 regular clusterings", List.of(1), p3.regularClusterings);

        PartitionRecord p4 = observer.partition(4);
        assertNotNull(context + " pk 4 missing", p4);
        assertNull(context + " pk 4 should have no partition deletion", p4.partitionDeletion);
        assertEquals(context + " pk 4 must include deletion-only rows", List.of(1, 2, 3), p4.regularClusterings);

        RowSnapshot rowDeleted = p4.rowsByCk.get(1);
        assertNotNull(context + " pk 4 ck 1 row missing", rowDeleted);
        assertFalse(context + " pk 4 ck 1 must carry row deletion", rowDeleted.rowDeletion.isLive());
        assertEquals(compacted ? 650L : 600L, rowDeleted.rowDeletion.markedForDeleteAt());
        assertTrue(context + " pk 4 ck 1 should have empty liveness", rowDeleted.livenessEmpty);

        RowSnapshot cellDeleted = p4.rowsByCk.get(2);
        assertNotNull(context + " pk 4 ck 2 row missing", cellDeleted);
        assertTrue(context + " pk 4 ck 2 should have live row deletion", cellDeleted.rowDeletion.isLive());
        assertTrue(context + " pk 4 ck 2 should have empty liveness", cellDeleted.livenessEmpty);
        assertEquals(Long.valueOf(600L), cellDeleted.tombstoneTimestamps.get("a"));
        if (compacted)
            assertEquals(Long.valueOf(650L), cellDeleted.tombstoneTimestamps.get("b"));

        PartitionRecord p5 = observer.partition(5);
        assertNotNull(context + " pk 5 missing", p5);
        assertNull(context + " pk 5 should have no partition deletion", p5.partitionDeletion);
        assertEquals(context + " pk 5 regular clusterings", List.of(1), p5.regularClusterings);
    }

    private static void assertExpectedClusteredPrimaryKeyEvents(String context, RecordingObserver observer)
    {
        PartitionRecord p1 = observer.partition(1);
        assertNotNull(context + " pk 1 missing", p1);
        assertNull(context + " pk 1 should have no partition deletion", p1.partitionDeletion);
        assertTrue(context + " pk 1 should have static row", p1.sawStaticRow);
        assertEquals(context + " pk 1 regular clusterings", List.of(1, 2), p1.regularClusterings);

        assertPartitionOnlyDeletion(context, observer, 2, 500L);

        PartitionRecord p3 = observer.partition(3);
        assertNotNull(context + " pk 3 missing", p3);
        assertNotNull(context + " pk 3 missing partition deletion", p3.partitionDeletion);
        assertEquals(300L, p3.partitionDeletion.markedForDeleteAt());
        assertTrue(context + " pk 3 partition deletion must precede rows", p3.deletionBeforeRows);
        assertEquals(context + " pk 3 regular clusterings", List.of(1), p3.regularClusterings);

        PartitionRecord p4 = observer.partition(4);
        assertNotNull(context + " pk 4 missing", p4);
        assertNull(context + " pk 4 should have no partition deletion", p4.partitionDeletion);
        assertEquals(context + " pk 4 must include deletion-only rows", List.of(1, 2, 3), p4.regularClusterings);

        PartitionRecord p5 = observer.partition(5);
        assertNotNull(context + " pk 5 missing", p5);
        assertNull(context + " pk 5 should have no partition deletion", p5.partitionDeletion);
        assertEquals(context + " pk 5 regular clusterings", List.of(1), p5.regularClusterings);
    }

    private static void assertExpectedSkinnyEvents(String context, RecordingObserver observer, boolean compacted)
    {
        PartitionRecord p1 = observer.partition(1);
        assertNotNull(context + " pk 1 missing", p1);
        assertNull(context + " pk 1 should have no partition deletion", p1.partitionDeletion);
        assertEquals(1, p1.skinnyRowCount);
        assertNotNull(p1.skinnyRow);
        assertFalse(p1.skinnyRow.livenessEmpty);

        assertPartitionOnlyDeletion(context, observer, 2, 500L);

        PartitionRecord p3 = observer.partition(3);
        assertNotNull(context + " pk 3 missing", p3);
        assertNotNull(context + " pk 3 missing partition deletion", p3.partitionDeletion);
        assertEquals(300L, p3.partitionDeletion.markedForDeleteAt());
        assertTrue(context + " pk 3 partition deletion must precede row", p3.deletionBeforeRows);
        assertEquals(1, p3.skinnyRowCount);

        PartitionRecord p4 = observer.partition(4);
        assertNotNull(context + " pk 4 missing", p4);
        assertNull(context + " pk 4 should have no partition deletion", p4.partitionDeletion);
        assertEquals(1, p4.skinnyRowCount);
        assertNotNull(p4.skinnyRow);
        assertTrue(p4.skinnyRow.rowDeletion.isLive());
        assertTrue(p4.skinnyRow.livenessEmpty);
        assertEquals(Long.valueOf(600L), p4.skinnyRow.tombstoneTimestamps.get("a"));
        if (compacted)
            assertEquals(Long.valueOf(650L), p4.skinnyRow.tombstoneTimestamps.get("b"));
    }

    private static void assertPartitionOnlyDeletion(String context, RecordingObserver observer, int pk, long expectedTs)
    {
        PartitionRecord record = observer.partition(pk);
        assertNotNull(context + " pk " + pk + " missing", record);
        assertNotNull(context + " pk " + pk + " missing partition deletion", record.partitionDeletion);
        assertEquals(expectedTs, record.partitionDeletion.markedForDeleteAt());
        assertFalse(context + " pk " + pk + " should have no static row", record.sawStaticRow);
        assertTrue(context + " pk " + pk + " should have no regular rows", record.regularClusterings.isEmpty());
        assertEquals(context + " pk " + pk + " should have no skinny row", 0, record.skinnyRowCount);
    }

    private static SSTableReader writeMemtableToTrieSSTable(ColumnFamilyStore cfs,
                                                            TableMetadata metadata,
                                                            RecordingObserver observer)
    {
        Memtable current = cfs.getTracker().getView().getCurrentMemtable();
        assertTrue("Expected TrieMemtable", current instanceof TrieMemtable);
        TrieMemtable memtable = (TrieMemtable) current;

        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata);
             TrieTableWriter writer = openWriter(cfs, metadata, txn, observer))
        {
            Memtable.FlushablePartitionSet<?> flushSet = memtable.getFlushSet(null, null);
            TreeMap<DecoratedKey, TrieBackedPartition> sorted = new TreeMap<>();
            flushSet.forEach(p -> {
                assertTrue(p instanceof TrieBackedPartition);
                TrieBackedPartition tbp = (TrieBackedPartition) p;
                sorted.put(tbp.partitionKey(), tbp);
            });
            for (TrieBackedPartition partition : sorted.values())
                writer.appendTrie(partition);
            SSTableReader reader = writer.finish(true, null);
            txn.finish();
            return reader;
        }
    }

    private static SSTableReader writeMemtableToBtiSSTable(ColumnFamilyStore cfs,
                                                           TableMetadata metadata,
                                                           RecordingObserver observer)
    {
        Memtable current = cfs.getTracker().getView().getCurrentMemtable();
        assertTrue("Expected TrieMemtable", current instanceof TrieMemtable);
        TrieMemtable memtable = (TrieMemtable) current;

        Index.Group group = mock(Index.Group.class);
        when(group.getFlushObserver(any(Descriptor.class), any(LifecycleNewTracker.class), any(TableMetadata.class), anyLong()))
            .thenReturn(observer);
        when(group.componentsForNewSSTable()).thenReturn(Collections.emptySet());
        List<Index.Group> groups = Collections.singletonList(group);

        SSTableFormat<?, ?> btiFormat = BtiFormat.getInstance();
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata);
             SSTableWriter writer = btiFormat.getWriterFactory()
                                             .builder(cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables(), btiFormat))
                                             .setKeyCount(10)
                                             .setTableMetadataRef(cfs.metadata)
                                             .setMetadataCollector(new MetadataCollector(metadata.comparator))
                                             .setSerializationHeader(new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), EncodingStats.NO_STATS))
                                             .addDefaultComponents(groups)
                                             .setSecondaryIndexGroups(groups)
                                             .build(txn, cfs))
        {
            Memtable.FlushablePartitionSet<?> flushSet = memtable.getFlushSet(null, null);
            TreeMap<DecoratedKey, TrieBackedPartition> sorted = new TreeMap<>();
            flushSet.forEach(p -> {
                TrieBackedPartition tbp = (TrieBackedPartition) p;
                sorted.put(tbp.partitionKey(), tbp);
            });
            for (TrieBackedPartition partition : sorted.values())
                writer.append(partition.unfilteredIterator());
            SSTableReader reader = writer.finish(true, null);
            txn.finish();
            return reader;
        }
    }

    private static SSTableReader compactWithObserver(ColumnFamilyStore cfs,
                                                     TableMetadata metadata,
                                                     Set<SSTableReader> inputs,
                                                     RecordingObserver observer)
    {
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.COMPACTION, cfs.metadata);
             CompactionController controller = new CompactionController(cfs, inputs, Integer.MIN_VALUE);
             TrieCompactionMerger merger = new TrieCompactionMerger(OperationType.COMPACTION, inputs, null, controller, FBUtilities.nowInSeconds());
             TrieTableWriter writer = openWriter(cfs, metadata, txn, observer))
        {
            CompactionAwareWriter caw = new CompactionAwareWriter(cfs, cfs.getDirectories(), txn, inputs, false)
            {
                @Override
                public SSTableWriter trieWriterFor(DecoratedKey key)
                {
                    return writer;
                }

                @Override
                protected boolean shouldSwitchWriterInCurrentLocation(DecoratedKey key)
                {
                    return false;
                }
            };
            while (merger.hasNext())
                merger.compactNextPartition(caw);

            SSTableReader reader = writer.finish(true, null);
            txn.finish();
            return reader;
        }
    }

    private static RecordingObserver scanForIndexBuild(TrieTableReader reader, TableMetadata metadata)
    {
        RecordingObserver recorded = new RecordingObserver(false, metadata);
        Ref<SSTableReader> ref = reader.tryRef();
        assertNotNull(ref);
        try
        {
            reader.scanRowsForIndexBuild(metadata, new TrieTableReader.IndexBuildConsumer()
            {
                @Override
                public void startPartition(DecoratedKey key, long position)
                {
                    recorded.startPartition(key, position, position);
                }

                @Override
                public void partitionLevelDeletion(DeletionTime deletionTime)
                {
                    recorded.partitionLevelDeletion(deletionTime);
                }

                @Override
                public void row(Row row)
                {
                    TrieTableWriter.notifyRow(recorded, row);
                }
            });
        }
        finally
        {
            ref.release();
        }
        return recorded;
    }

    private static TrieTableWriter openWriter(ColumnFamilyStore cfs, TableMetadata metadata, SSTableFlushObserver observer)
    {
        LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.FLUSH, cfs.metadata);
        try
        {
            return openWriter(cfs, metadata, txn, observer);
        }
        catch (Throwable t)
        {
            txn.abort();
            throw t;
        }
    }

    private static TrieTableWriter openWriter(ColumnFamilyStore cfs,
                                              TableMetadata metadata,
                                              LifecycleTransaction txn,
                                              SSTableFlushObserver observer)
    {
        Index.Group group = mock(Index.Group.class);
        when(group.getFlushObserver(any(Descriptor.class), any(LifecycleNewTracker.class), any(TableMetadata.class), anyLong()))
            .thenReturn(observer);
        when(group.componentsForNewSSTable()).thenReturn(Collections.emptySet());
        List<Index.Group> groups = Collections.singletonList(group);
        return TrieTableFormat.getInstance().getWriterFactory()
                              .builder(cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables()))
                              .setKeyCount(10)
                              .setTableMetadataRef(cfs.metadata)
                              .setMetadataCollector(new MetadataCollector(metadata.comparator))
                              .setSerializationHeader(new SerializationHeader(false, metadata, metadata.regularAndStaticColumns(), EncodingStats.NO_STATS))
                              .addDefaultComponents(groups)
                              .setSecondaryIndexGroups(groups)
                              .build(txn, cfs);
    }

    private static final class RowSnapshot
    {
        final DeletionTime rowDeletion;
        final boolean livenessEmpty;
        final Map<String, Long> tombstoneTimestamps = new HashMap<>();

        RowSnapshot(Row row, TableMetadata metadata)
        {
            this.rowDeletion = row.deletion().time();
            this.livenessEmpty = row.primaryKeyLivenessInfo().isEmpty();
            for (String colName : new String[]{ "a", "b" })
            {
                ColumnMetadata col = metadata.getColumn(ByteBufferUtil.bytes(colName));
                if (col == null)
                    continue;
                Cell<?> cell = row.getCell(col);
                if (cell != null && cell.isTombstone())
                    tombstoneTimestamps.put(colName, cell.timestamp());
            }
        }
    }

    private static final class PartitionRecord
    {
        DeletionTime partitionDeletion;
        boolean deletionBeforeRows = true;
        boolean sawStaticRow;
        final List<Integer> regularClusterings = new ArrayList<>();
        final Map<Integer, RowSnapshot> rowsByCk = new HashMap<>();
        int skinnyRowCount;
        RowSnapshot skinnyRow;
    }

    private static final class RecordingObserver implements SSTableFlushObserver
    {
        private final boolean pkOnly;
        private final TableMetadata metadata;
        private final Map<Integer, PartitionRecord> partitions = new HashMap<>();
        private PartitionRecord current;

        RecordingObserver(boolean pkOnly, TableMetadata metadata)
        {
            this.pkOnly = pkOnly;
            this.metadata = metadata;
        }

        PartitionRecord partition(int pk)
        {
            return partitions.get(pk);
        }

        @Override
        public boolean requiresDataFilePosition()
        {
            return false;
        }

        @Override
        public boolean acceptsPrimaryKeyOnlyNotifications()
        {
            return pkOnly;
        }

        @Override
        public void begin()
        {
        }

        @Override
        public void startPartition(DecoratedKey key, long keyPosition, long keyPositionForSASI)
        {
            int pk = Int32Type.instance.compose(key.getKey());
            current = new PartitionRecord();
            PartitionRecord prev = partitions.put(pk, current);
            assertNull("Duplicate startPartition for pk=" + pk, prev);
        }

        @Override
        public void partitionLevelDeletion(DeletionTime deletionTime)
        {
            assertNotNull("partitionLevelDeletion before startPartition", current);
            assertFalse("partitionLevelDeletion must not be called with LIVE", deletionTime.isLive());
            assertNull("Duplicate partitionLevelDeletion", current.partitionDeletion);
            if (current.sawStaticRow || !current.regularClusterings.isEmpty() || current.skinnyRowCount > 0)
                current.deletionBeforeRows = false;
            current.partitionDeletion = deletionTime;
        }

        @Override
        public void staticRow(Row staticRow)
        {
            assertNotNull("staticRow before startPartition", current);
            if (!staticRow.isEmpty())
                current.sawStaticRow = true;
        }

        @Override
        public void nextUnfilteredCluster(Unfiltered unfiltered)
        {
            assertNotNull("nextUnfilteredCluster before startPartition", current);
            if (!unfiltered.isRow())
                return;
            Row row = (Row) unfiltered;
            if (row.isStatic())
            {
                current.sawStaticRow = true;
            }
            else if (metadata.hasClustering())
            {
                int ck = Int32Type.instance.compose(row.clustering().bufferAt(0));
                current.regularClusterings.add(ck);
                current.rowsByCk.put(ck, new RowSnapshot(row, metadata));
            }
            else
            {
                current.skinnyRowCount++;
                current.skinnyRow = new RowSnapshot(row, metadata);
            }
        }

        @Override
        public void addPrimaryKey(DecoratedKey key, Clustering<?> clustering)
        {
            assertNotNull("addPrimaryKey before startPartition", current);
            if (clustering == Clustering.STATIC_CLUSTERING)
                current.sawStaticRow = true;
            else if (metadata.hasClustering())
                current.regularClusterings.add(Int32Type.instance.compose(clustering.bufferAt(0)));
            else
                current.skinnyRowCount++;
        }

        @Override
        public void complete(SSTable ssTable)
        {
        }
    }
}
