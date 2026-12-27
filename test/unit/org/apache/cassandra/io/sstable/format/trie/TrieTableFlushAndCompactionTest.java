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

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.AbstractCompactionTask;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.CompactionRealm;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.CompactionTasks;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.db.compaction.writers.MaxSSTableSizeWriter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.streaming.CassandraOutgoingFile;
import org.apache.cassandra.db.streaming.DseStreamTestUtil;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.compress.EncryptorTest;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TrieTableFlushAndCompactionTest extends CQLTester
{
    private static final String SAVED_STORAGE_COMPAT_MODE = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getString();

    static
    {
        CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(StorageCompatibilityMode.NONE.name());
    }

    private SSTableFormat<?, ?> previousFormat;

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        if (SAVED_STORAGE_COMPAT_MODE != null)
            CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(SAVED_STORAGE_COMPAT_MODE);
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
    }

    @Test
    public void testDirectFlushSimpleAndUnifiedSharded() throws Throwable
    {
        // Standard STCS (SimpleSSTableMultiWriter)
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v int, m map<text, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();

        for (int pk = 0; pk < 30; pk++)
        {
            execute("INSERT INTO %s (pk, ck, s, v, m) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?",
                    pk, 1, "s-" + pk, pk * 10, map("k", pk), 100L + pk);
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP ?",
                    pk, 2, pk * 20, 200L + pk);
        }
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> live = cfs.getLiveSSTables();
        assertFalse(live.isEmpty());
        for (SSTableReader r : live)
            assertTrue("Expected TrieTableReader, got " + r.getClass(), r instanceof TrieTableReader);

        assertRows(execute("SELECT pk, ck, s, v, m FROM %s WHERE pk = 7"),
                   row(7, 1, "s-7", 70, map("k", 7)),
                   row(7, 2, "s-7", 140, null));

        // UCS sharded flush (ShardedMultiWriter with 4 base shards)
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4'}");
        disableCompaction();

        for (int pk = 0; pk < 80; pk++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP 500", pk, pk % 5, pk);
        flush();

        ColumnFamilyStore ucsCfs = getCurrentColumnFamilyStore();
        assertFalse(ucsCfs.getLiveSSTables().isEmpty());
        for (SSTableReader r : ucsCfs.getLiveSSTables())
            assertTrue("Expected TrieTableReader from UCS flush, got " + r.getClass(), r instanceof TrieTableReader);

        for (int pk = 0; pk < 80; pk++)
            assertRows(execute("SELECT pk, ck, v FROM %s WHERE pk = ?", pk), row(pk, pk % 5, pk));
    }

    @Test
    public void testTrieCompactionMergeAndRepeatedPartialCellMarkers() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a int, b int, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND gc_grace_seconds = 86400 " +
                    "AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();

        // SSTable 1: initial live values at ts=100
        execute("INSERT INTO %s (pk, ck, s, a, b, m) VALUES (1, 1, 9, 10, 20, {1: 100, 2: 200}) USING TIMESTAMP 100");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (1, 2, 30, 40) USING TIMESTAMP 100");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (2, 1, 50, 60) USING TIMESTAMP 100");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable1 = cfs.getLiveSSTables().iterator().next();
        assertTrue(sstable1 instanceof TrieTableReader);

        // SSTable 2: static cell tombstone, regular cell tombstone, complex element tombstone, row delete
        execute("DELETE s FROM %s USING TIMESTAMP 200 WHERE pk = 1");
        execute("DELETE a FROM %s USING TIMESTAMP 200 WHERE pk = 1 AND ck = 1");
        execute("DELETE m[1] FROM %s USING TIMESTAMP 200 WHERE pk = 1 AND ck = 1");
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 1 AND ck = 2");
        flush();

        // SSTable 3: newer live update on pk=2 + unrelated partition pk=3
        execute("UPDATE %s USING TIMESTAMP 250 SET a = 55 WHERE pk = 2 AND ck = 1");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (3, 1, 70, 80) USING TIMESTAMP 250");
        flush();

        // First partial compaction of SSTables 2 and 3 (leaving SSTable 1 untouched)
        List<SSTableReader> toCompact = new ArrayList<>();
        for (SSTableReader r : cfs.getLiveSSTables())
        {
            if (!r.equals(sstable1))
                toCompact.add(r);
        }
        assertEquals(2, toCompact.size());

        CompactionManager.instance.forceUserDefinedCompaction(
            toCompact.get(0).getFilename() + "," + toCompact.get(1).getFilename());

        SSTableReader compactedFirst = null;
        for (SSTableReader r : cfs.getLiveSSTables())
        {
            assertTrue(r instanceof TrieTableReader);
            if (!r.equals(sstable1))
                compactedFirst = r;
        }

        // Full and projected column reads must all honor Kind.CELL and static tombstones.
        assertRows(execute("SELECT pk, ck, s, a, b, m FROM %s WHERE pk = 1"),
                   row(1, 1, null, null, 20, map(2, 200)));
        assertRows(execute("SELECT a FROM %s WHERE pk = 1 AND ck = 1"), row((Object) null));
        assertRows(execute("SELECT s FROM %s WHERE pk = 1"), row((Object) null));
        assertRows(execute("SELECT m FROM %s WHERE pk = 1 AND ck = 1"), row(map(2, 200)));

        // Second partial compaction: compact compactedFirst with a new SSTable 4, still leaving SSTable 1 untouched!
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (4, 1, 90, 95) USING TIMESTAMP 300");
        flush();
        List<SSTableReader> secondBatch = new ArrayList<>();
        for (SSTableReader r : cfs.getLiveSSTables())
        {
            if (!r.equals(sstable1))
                secondBatch.add(r);
        }
        assertEquals(2, secondBatch.size());
        CompactionManager.instance.forceUserDefinedCompaction(
            secondBatch.get(0).getFilename() + "," + secondBatch.get(1).getFilename());

        // Deletion-only rows and Kind.CELL markers must survive repeated partial compactions.
        assertRows(execute("SELECT pk, ck, s, a, b, m FROM %s WHERE pk = 1"),
                   row(1, 1, null, null, 20, map(2, 200)));
        assertRows(execute("SELECT pk, ck, a, b FROM %s WHERE pk = 2"),
                   row(2, 1, 55, 60));
        assertRows(execute("SELECT pk, ck, a, b FROM %s WHERE pk = 3"),
                   row(3, 1, 70, 80));
        assertRows(execute("SELECT pk, ck, a, b FROM %s WHERE pk = 4"),
                   row(4, 1, 90, 95));

        // Full major compaction
        compact();
        assertEquals(1, cfs.getLiveSSTables().size());
        assertTrue(cfs.getLiveSSTables().iterator().next() instanceof TrieTableReader);

        assertRows(execute("SELECT pk, ck, s, a, b, m FROM %s WHERE pk = 1"),
                   row(1, 1, null, null, 20, map(2, 200)));
    }

    @Test
    public void testCellTombstoneInsideEnclosingRangeAndOverlappingRowDeletion() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND gc_grace_seconds = 86400 " +
                    "AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();

        // SSTable 1: live rows ck=1..5 at ts=100
        for (int ck = 1; ck <= 5; ck++)
            execute("INSERT INTO %s (pk, ck, a, b) VALUES (1, ?, ?, ?) USING TIMESTAMP 100", ck, ck * 10, ck * 100);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable1 = cfs.getLiveSSTables().iterator().next();

        // SSTable 2: enclosing range deletion ck in [1, 5] at ts=200 + newer row deletion at ck=2 (ts=250)
        // + newer cell deletion on ck=3.a (ts=300). Both flush and compaction must preserve the enclosing range
        // on both sides of ck=2 and ck=3 in forward and reverse order.
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 1 AND ck >= 1 AND ck <= 5");
        execute("DELETE FROM %s USING TIMESTAMP 250 WHERE pk = 1 AND ck = 2");
        execute("DELETE a FROM %s USING TIMESTAMP 300 WHERE pk = 1 AND ck = 3");
        flush();

        // SSTable 3: unrelated partition to trigger partial compaction with SSTable 2
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (2, 1, 1, 2) USING TIMESTAMP 300");
        flush();

        List<SSTableReader> toCompact = new ArrayList<>();
        for (SSTableReader r : cfs.getLiveSSTables())
        {
            if (!r.equals(sstable1))
                toCompact.add(r);
        }
        CompactionManager.instance.forceUserDefinedCompaction(
            toCompact.get(0).getFilename() + "," + toCompact.get(1).getFilename());

        // Forward and reverse reads on pk=1 must return empty (all 5 rows shadowed by range deletion).
        assertEmpty(execute("SELECT pk, ck, a, b FROM %s WHERE pk = 1 ORDER BY ck ASC"));
        assertEmpty(execute("SELECT pk, ck, a, b FROM %s WHERE pk = 1 ORDER BY ck DESC"));
        assertRows(execute("SELECT pk, ck, a, b FROM %s WHERE pk = 2"), row(2, 1, 1, 2));
    }

    @Test
    public void testStaticAndRegularSchemaEvolutionAndCompactionAfterDrop() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s2 text static, r2 int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND gc_grace_seconds = 86400 " +
                    "AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();

        execute("INSERT INTO %s (pk, ck, s2, r2) VALUES (1, 1, 'static-val', 20) USING TIMESTAMP 100");
        flush();

        // Add columns that sort BEFORE existing regular and static columns, changing column indices independently.
        execute("ALTER TABLE %s ADD r1 int");
        execute("ALTER TABLE %s ADD s1 text static");

        execute("INSERT INTO %s (pk, ck, s1, r1, r2) VALUES (1, 2, 'new-static', 11, 22) USING TIMESTAMP 200");
        flush();

        assertRows(execute("SELECT pk, ck, s1, s2, r1, r2 FROM %s WHERE pk = 1"),
                   row(1, 1, "new-static", "static-val", null, 20),
                   row(1, 2, "new-static", "static-val", 11, 22));

        // Drop r1 and compact historical SSTables that contained r1; writer construction must not fail.
        execute("ALTER TABLE %s DROP r1 USING TIMESTAMP 300");
        compact();

        assertRows(execute("SELECT pk, ck, s1, s2, r2 FROM %s WHERE pk = 1"),
                   row(1, 1, "new-static", "static-val", 20),
                   row(1, 2, "new-static", "static-val", 22));
    }

    @Test
    public void testCompactionAcrossOutputSSTablesWithColumnAddedInBetween() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, b int, c int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        int partitions = 10;
        for (int pk = 0; pk < partitions; pk++)
            execute("INSERT INTO %s (pk, ck, b, c) VALUES (?, 1, ?, ?) USING TIMESTAMP 100", pk, pk, pk);
        flush();
        for (int pk = 0; pk < partitions; pk++)
        {
            execute("INSERT INTO %s (pk, ck, b, c) VALUES (?, 2, ?, ?) USING TIMESTAMP 200", pk, pk + 100, pk + 100);
            execute("DELETE c FROM %s USING TIMESTAMP 200 WHERE pk = ? AND ck = 1", pk);
            execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = ? AND ck = 3", pk);
        }
        flush();

        // Each partition is written to an sstable of its own, and a column that sorts before the others is added once
        // the first one is written.
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String addColumn = formatQuery("ALTER TABLE %s ADD a int");
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION))
        {
            new CompactionTask(cfs, txn, 0, false, null)
            {
                @Override
                public CompactionAwareWriter getCompactionAwareWriter(CompactionRealm realm,
                                                                      Directories directories,
                                                                      Set<SSTableReader> nonExpiredSSTables)
                {
                    return new MaxSSTableSizeWriter(realm, directories, transaction, nonExpiredSSTables, 1, 0)
                    {
                        private int writers;

                        @Override
                        protected void switchCompactionWriter(Directories.DataDirectory directory, DecoratedKey nextKey)
                        {
                            if (writers++ == 1)
                                schemaChange(addColumn);
                            super.switchCompactionWriter(directory, nextKey);
                        }
                    };
                }
            }.execute(CompactionManager.instance.active);
        }
        assertTrue(cfs.getLiveSSTables().size() > 2);

        // Writes older than the deletions, which they still shadow.
        for (int pk = 0; pk < partitions; pk++)
        {
            execute("INSERT INTO %s (pk, ck, c) VALUES (?, 1, -1) USING TIMESTAMP 150", pk);
            execute("INSERT INTO %s (pk, ck, b) VALUES (?, 3, -1) USING TIMESTAMP 150", pk);
        }
        flush();
        for (int pk = 0; pk < partitions; pk++)
            assertRows(execute("SELECT ck, a, b, c FROM %s WHERE pk = ?", pk),
                       row(1, null, pk, null),
                       row(2, null, pk + 100, pk + 100));
    }

    @Test
    public void testTrieCompactionPurgesAfterGcGraceAndRespectsOverlap() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND gc_grace_seconds = 0 " +
                    "AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();

        // SSTable 1: live row at ts=100
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 100) USING TIMESTAMP 100");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable1 = cfs.getLiveSSTables().iterator().next();

        // SSTable 2: partition deletion on pk=1 at ts=200 + live row on pk=2
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 1");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 200) USING TIMESTAMP 200");
        flush();

        // SSTable 3: deletion-only partition pk=99 at ts=200 (no overlap with SSTable 1)
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 99");
        flush();

        // Wait > 1 second so localDeletionTime < gcBefore (gc_grace_seconds = 0)
        Thread.sleep(1500);

        List<SSTableReader> subSet = new ArrayList<>();
        for (SSTableReader r : cfs.getLiveSSTables())
        {
            if (!r.equals(sstable1))
                subSet.add(r);
        }
        CompactionManager.instance.forceUserDefinedCompaction(
            subSet.get(0).getFilename() + "," + subSet.get(1).getFilename());

        assertEmpty(execute("SELECT * FROM %s WHERE pk = 1"));
        assertRows(execute("SELECT pk, ck, v FROM %s WHERE pk = 2"), row(2, 1, 200));

        compact();
        assertEmpty(execute("SELECT * FROM %s WHERE pk = 1"));
        assertRows(execute("SELECT pk, ck, v FROM %s WHERE pk = 2"), row(2, 1, 200));
        TrieTableReader finalSstable = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
        assertEquals("Only pk=2 should remain after full purge", 1L, finalSstable.estimatedKeys());
    }

    @Test
    public void testMixedFormatBtiAndTrieCompactionAndOutgoingStreamPlan() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();

        // Flush SSTable 1 in BTI format
        DatabaseDescriptor.setSelectedSSTableFormat(BtiFormat.getInstance());
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 10) USING TIMESTAMP 100");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 20) USING TIMESTAMP 100");
        flush();

        // Switch to TrieTable format and flush SSTable 2
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        execute("UPDATE %s USING TIMESTAMP 200 SET v = 25 WHERE pk = 1 AND ck = 2");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 30) USING TIMESTAMP 200");
        flush();

        // Compact BTI + TrieTable together -> produces a single TrieTableReader with merged data
        compact();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(1, cfs.getLiveSSTables().size());
        SSTableReader compacted = cfs.getLiveSSTables().iterator().next();
        assertTrue(compacted instanceof TrieTableReader);

        assertRows(execute("SELECT pk, ck, v FROM %s WHERE pk = 1"),
                   row(1, 1, 10),
                   row(1, 2, 25));
        assertRows(execute("SELECT pk, ck, v FROM %s WHERE pk = 2"),
                   row(2, 1, 30));

        // Verify CassandraOutgoingFile advertises 1 file (not whole-SSTable manifest count) when peer does not support trie tables.
        Token minTok = cfs.getPartitioner().getMinimumToken();
        List<Range<Token>> fullRange = Collections.singletonList(new Range<>(minTok, minTok));
        List<SSTableReader.PartitionPositionBounds> sections = compacted.getPositionsForRanges(fullRange);
        Ref<SSTableReader> refOld = compacted.ref();
        CassandraOutgoingFile legacyPlan = new CassandraOutgoingFile(StreamOperation.REPAIR, refOld, sections, fullRange, 2, CassandraOutgoingFile.BtiDaReceiver.ENTIRE, false);
        try
        {
            assertEquals("Peer without trie-table support must receive a 1-file legacy stream plan", 1, legacyPlan.getNumFiles());
        }
        finally
        {
            legacyPlan.finish();
        }
    }

    @Test
    public void testExpiredCellTtlPurgeAndScrubAfterDrop() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND gc_grace_seconds = 1 " +
                    "AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();

        // Update cells with TTL=2s (> gc_grace_seconds=1s) without expiring primary-key liveness.
        // Once expired, writeTime = expTime - ttl is already older than gcBefore, so compaction purges them physically.
        execute("UPDATE %s USING TTL 2 SET a = 10, b = 20 WHERE pk = 1 AND ck = 1");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (2, 1, 30, 40)");
        flush();

        Thread.sleep(2500);
        compact();

        assertEmpty(execute("SELECT pk, ck, a, b FROM %s WHERE pk = 1"));
        assertRows(execute("SELECT pk, ck, a, b FROM %s WHERE pk = 2"), row(2, 1, 30, 40));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader compacted = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
        assertEquals("Expired partition pk=1 should be physically purged on compaction", 1L, compacted.estimatedKeys());

        // Drop column a and scrub the TrieTable SSTable; scrubber must succeed without error.
        execute("ALTER TABLE %s DROP a");
        cfs.scrub(true, IScrubber.options().skipCorrupted().build(), 1);
        assertRows(execute("SELECT pk, ck, b FROM %s WHERE pk = 2"), row(2, 1, 40));
    }

    @Test
    public void testNestedInnerDeletionPurgePreservesEnclosingRangeAndPartitionDeletion() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND gc_grace_seconds = 3 " +
                    "AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();

        // SSTable 1: higher-timestamp inner COLUMN and ROW deletions written first (older localDeletionTime).
        execute("DELETE m FROM %s USING TIMESTAMP 200 WHERE pk = 1 AND ck = 3");
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 1 AND ck = 4");
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 2 AND ck = 1");
        flush();
        long afterFirstDeletes = FBUtilities.nowInSeconds();

        // Advance past at least 2 whole seconds so SSTable 2's localDeletionTime is strictly above afterFirstDeletes + 1.
        while (FBUtilities.nowInSeconds() < afterFirstDeletes + 2)
            Thread.sleep(100);

        // SSTable 2: lower-timestamp enclosing RANGE and PARTITION deletions written later (newer localDeletionTime),
        // plus pk=4 having a ROW deletion (ts=100) + inner simple cell tombstone (ts=200) and a COLUMN deletion
        // (ts=100) + inner complex element tombstone (ts=200) to verify repeated compaction of nested Point(CELL).
        execute("DELETE FROM %s USING TIMESTAMP 100 WHERE pk = 1 AND ck >= 1 AND ck <= 5");
        execute("DELETE FROM %s USING TIMESTAMP 100 WHERE pk = 2");
        execute("DELETE FROM %s USING TIMESTAMP 100 WHERE pk = 4 AND ck = 1");
        execute("DELETE v FROM %s USING TIMESTAMP 200 WHERE pk = 4 AND ck = 1");
        execute("DELETE m FROM %s USING TIMESTAMP 100 WHERE pk = 4 AND ck = 2");
        execute("DELETE m[1] FROM %s USING TIMESTAMP 200 WHERE pk = 4 AND ck = 2");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        // First compaction with gcBefore=0 merges SSTable 1 + SSTable 2 into one TrieTable without purging either.
        Util.compactAll(cfs, 0L).get();

        execute("INSERT INTO %s (pk, ck, v) VALUES (3, 1, 99) USING TIMESTAMP 300");
        flush();

        // Second compaction with gcBefore = afterFirstDeletes + 1 deterministically purges SSTable 1's inner
        // COLUMN/ROW deletions while retaining SSTable 2's outer RANGE/PARTITION and pk=4 nested deletions.
        Util.compactAll(cfs, afterFirstDeletes + 1).get();

        assertEquals(1, cfs.getLiveSSTables().size());
        TrieTableReader compacted = (TrieTableReader) cfs.getLiveSSTables().iterator().next();

        // pk=1 must retain one unbroken RANGE deletion [1..5] at ts=100 with no hole at ck=3 or ck=4.
        DecoratedKey dk1 = cfs.decorateKey(Int32Type.instance.decompose(1));
        try (UnfilteredRowIterator it = compacted.rowIterator(dk1, Slices.ALL, ColumnFilter.all(cfs.metadata()), false, SSTableReadsListener.NOOP_LISTENER))
        {
            List<Unfiltered> items = new ArrayList<>();
            while (it.hasNext())
                items.add(it.next());
            assertEquals("Expected single unbroken open+close range tombstone pair", 2, items.size());
            assertTrue(items.get(0).isRangeTombstoneMarker());
            assertTrue(items.get(1).isRangeTombstoneMarker());
            RangeTombstoneMarker open = (RangeTombstoneMarker) items.get(0);
            RangeTombstoneMarker close = (RangeTombstoneMarker) items.get(1);
            assertTrue(open.isOpen(false));
            assertEquals(100L, open.openDeletionTime(false).markedForDeleteAt());
            assertTrue(close.isClose(false));
            assertEquals(100L, close.closeDeletionTime(false).markedForDeleteAt());
        }

        // pk=2 must retain its PARTITION deletion at ts=100 with no phantom empty row at ck=1.
        DecoratedKey dk2 = cfs.decorateKey(Int32Type.instance.decompose(2));
        try (UnfilteredRowIterator it = compacted.rowIterator(dk2, Slices.ALL, ColumnFilter.all(cfs.metadata()), false, SSTableReadsListener.NOOP_LISTENER))
        {
            assertEquals(100L, it.partitionLevelDeletion().markedForDeleteAt());
            assertFalse("Purged inner ROW deletion should not leave a phantom row under PARTITION deletion", it.hasNext());
        }

        assertRows(execute("SELECT pk, ck, v FROM %s WHERE pk = 3"), row(3, 1, 99));
        assertEmpty(execute("SELECT pk, ck, v, m FROM %s WHERE pk = 4"));
    }

    @Test
    public void testCompactionDropsDeletionsCoveredByNewerOnes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();
        for (int pk = 1; pk <= 2; pk++)
        {
            execute("DELETE FROM %s USING TIMESTAMP 100 WHERE pk = ? AND ck = 1", pk);
            execute("DELETE m FROM %s USING TIMESTAMP 100 WHERE pk = ? AND ck = 2", pk);
            execute("DELETE v FROM %s USING TIMESTAMP 100 WHERE pk = ? AND ck = 3", pk);
        }
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 1 AND ck >= 0 AND ck < 10");
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 2");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Util.compactAll(cfs, 0L).get();

        SSTableReader compacted = Iterables.getOnlyElement(cfs.getLiveSSTables());
        try (UnfilteredRowIterator it = partitionOf(compacted, 1))
        {
            assertEquals(200L, ((RangeTombstoneMarker) it.next()).openDeletionTime(false).markedForDeleteAt());
            assertEquals(200L, ((RangeTombstoneMarker) it.next()).closeDeletionTime(false).markedForDeleteAt());
            assertFalse(it.hasNext());
        }
        try (UnfilteredRowIterator it = partitionOf(compacted, 2))
        {
            assertEquals(200L, it.partitionLevelDeletion().markedForDeleteAt());
            assertFalse(it.hasNext());
        }
    }

    @Test
    public void testCompactionLeavesTheSameAsBti() throws Throwable
    {
        long seed = System.nanoTime();
        List<String> bti = compactRandomDeletions(BtiFormat.getInstance(), seed);
        List<String> trie = compactRandomDeletions(TrieTableFormat.getInstance(), seed);
        assertSameContents(seed, bti, trie);

        Config.CorruptedTombstoneStrategy strategy = DatabaseDescriptor.getCorruptedTombstoneStrategy();
        try
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.disabled);
            assertSameContents(seed, bti, compactRandomDeletions(TrieTableFormat.getInstance(), seed));
        }
        finally
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(strategy);
        }
    }

    /// A deletion of a collection that is purged covers an older one in an sstable whose row has nothing else.
    @Test
    public void testPurgedDeletionOfCollectionCoversOlderOne() throws Throwable
    {
        List<String> bti = compactDeletionsOfCollection(BtiFormat.getInstance());
        List<String> trie = compactDeletionsOfCollection(TrieTableFormat.getInstance());
        assertEquals(bti, trie);
    }

    private List<String> compactDeletionsOfCollection(SSTableFormat<?, ?> format) throws Throwable
    {
        DatabaseDescriptor.setSelectedSSTableFormat(format);
        createTable("CREATE TABLE %s (pk int, ck int, v int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND gc_grace_seconds = 864000");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        PartitionUpdate.SimpleBuilder older = PartitionUpdate.simpleBuilder(cfs.metadata(), 1).timestamp(2).nowInSec(109);
        older.row(1).delete("m");
        older.buildAsMutation().apply();
        flush();
        PartitionUpdate.SimpleBuilder newer = PartitionUpdate.simpleBuilder(cfs.metadata(), 1).timestamp(8).nowInSec(103);
        newer.row(1).add("v", 1).add("m", Collections.singletonMap(1, 1));
        newer.buildAsMutation().apply();
        flush();
        try (CompactionTasks tasks = cfs.getCompactionStrategy().getUserDefinedTasks(cfs.getLiveSSTables(), 105))
        {
            for (AbstractCompactionTask task : tasks)
                task.execute();
        }
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        List<String> rows = new ArrayList<>();
        try (UnfilteredRowIterator it = partitionOf(sstable, 1))
        {
            while (it.hasNext())
                rows.add(it.next().toString(cfs.metadata(), true));
        }
        return rows;
    }

    /// The deletions of a partition are recorded when they are merged, but only up to a number of them.
    @Test
    public void testCompactionOfRangesLeavesTheSameAsBti() throws Throwable
    {
        long seed = System.nanoTime();
        for (int ranges : new int[]{ 10, 500, 5000 })
            assertSameContents(seed, compactRandomRanges(BtiFormat.getInstance(), seed, ranges), compactRandomRanges(TrieTableFormat.getInstance(), seed, ranges));
    }

    /// Compacts two sstables of ranges that overlap or are adjacent, a part of which can be purged, and returns what is left
    /// in both directions. No two of them have the same timestamp.
    private List<String> compactRandomRanges(SSTableFormat<?, ?> format, long seed, int ranges) throws Throwable
    {
        Random random = new Random(seed);
        DatabaseDescriptor.setSelectedSSTableFormat(format);
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<Integer> timestamps = new ArrayList<>();
        for (int i = 0; i < ranges; i++)
            timestamps.add(1 + i);
        Collections.shuffle(timestamps, random);
        for (int i = 0; i < ranges; i++)
        {
            int start = random.nextInt(ranges);
            PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(cfs.metadata(), 0)
                                                                   .timestamp(timestamps.get(i))
                                                                   .nowInSec(100 + random.nextInt(10));
            builder.addRangeTombstone().start(start).end(start + random.nextInt(4));
            builder.row(random.nextInt(ranges)).add("v", i);
            builder.buildAsMutation().apply();
            if (i == ranges / 2)
                flush();
        }
        flush();
        try (CompactionTasks tasks = cfs.getCompactionStrategy().getUserDefinedTasks(cfs.getLiveSSTables(), 105))
        {
            for (AbstractCompactionTask task : tasks)
                task.execute();
        }

        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertEquals(format.name(), sstable.descriptor.getFormat().name());
        List<String> contents = new ArrayList<>();
        for (boolean isReversed : new boolean[]{ false, true })
        {
            StringBuilder content = new StringBuilder();
            try (UnfilteredRowIterator it = sstable.rowIterator(sstable.decorateKey(Int32Type.instance.decompose(0)), Slices.ALL,
                                                                ColumnFilter.all(cfs.metadata()), isReversed, SSTableReadsListener.NOOP_LISTENER))
            {
                while (it.hasNext())
                    content.append('\n').append(it.next().toString(cfs.metadata(), true));
            }
            contents.add(withoutDeletionKinds(content));
        }
        return contents;
    }

    private static void assertSameContents(long seed, List<String> bti, List<String> trie)
    {
        List<String> differences = new ArrayList<>();
        for (int pk = 0; pk < bti.size(); pk++)
        {
            if (!bti.get(pk).equals(trie.get(pk)))
                differences.add("BTI: " + bti.get(pk) + "\nTrie: " + trie.get(pk));
        }
        assertTrue("Seed " + seed + ", " + differences.size() + " differences:\n" + String.join("\n", differences), differences.isEmpty());
    }

    /// Compacts three sstables of random writes and deletions with random timestamps and local deletion times, a part of
    /// which can be purged, and returns what is left of each partition. Half of the partitions are also in an sstable that
    /// is not compacted, with data that only the older deletions shadow.
    private List<String> compactRandomDeletions(SSTableFormat<?, ?> format, long seed) throws Throwable
    {
        int partitions = 500;
        Random random = new Random(seed);
        DatabaseDescriptor.setSelectedSSTableFormat(format);
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (int sstable = 0; sstable < 3; sstable++)
        {
            for (int pk = 0; pk < partitions; pk++)
            {
                for (int i = random.nextInt(4); i >= 0; i--)
                    applyRandomUpdate(cfs.metadata(), pk, random);
            }
            flush();
        }
        Set<SSTableReader> compacting = cfs.getLiveSSTables();
        for (int pk = 0; pk < partitions; pk += 2)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 0, 0) USING TIMESTAMP 5", pk);
        flush();

        try (CompactionTasks tasks = cfs.getCompactionStrategy().getUserDefinedTasks(compacting, 105))
        {
            for (AbstractCompactionTask task : tasks)
                task.execute();
        }
        Set<SSTableReader> compacted = new HashSet<>(cfs.getLiveSSTables());
        compacted.removeIf(sstable -> sstable.getMinTimestamp() == 5 && sstable.getMaxTimestamp() == 5);
        SSTableReader sstable = Iterables.getOnlyElement(compacted);
        assertEquals(format.name(), sstable.descriptor.getFormat().name());

        List<String> contents = new ArrayList<>();
        for (int pk = 0; pk < partitions; pk++)
        {
            StringBuilder content = new StringBuilder("Partition " + pk);
            try (UnfilteredRowIterator it = partitionOf(sstable, pk))
            {
                content.append(' ').append(it.partitionLevelDeletion()).append('\n').append(it.staticRow().toString(cfs.metadata(), true));
                while (it.hasNext())
                    content.append('\n').append(it.next().toString(cfs.metadata(), true));
            }
            contents.add(withoutDeletionKinds(content));
        }
        return contents;
    }

    /// Only the deletions of a trie give their kind.
    private static String withoutDeletionKinds(StringBuilder content)
    {
        return content.toString().replaceAll("\\[(PARTITION|RANGE|ROW|COLUMN|CELL)]", "");
    }

    private static UnfilteredRowIterator partitionOf(SSTableReader sstable, int pk)
    {
        return sstable.rowIterator(sstable.decorateKey(Int32Type.instance.decompose(pk)), Slices.ALL, ColumnFilter.all(sstable.metadata()),
                                   false, SSTableReadsListener.NOOP_LISTENER);
    }

    private static void applyRandomUpdate(TableMetadata metadata, int pk, Random random)
    {
        int kind = random.nextInt(10);
        // BTI keeps a collection deletion equal to the deletion around it, and a trie does not, so the ones of
        // collections have local deletion times of their own.
        int nowInSec = 100 + 2 * random.nextInt(5) + (kind == 5 || kind == 8 ? 1 : 0);
        PartitionUpdate.SimpleBuilder builder = PartitionUpdate.simpleBuilder(metadata, pk)
                                                               .timestamp(1 + random.nextInt(10))
                                                               .nowInSec(nowInSec);
        int ck = random.nextInt(4);
        switch (kind)
        {
            case 0:
                builder.delete();
                break;
            case 1:
            case 2:
                builder.addRangeTombstone().start(ck).end(ck + random.nextInt(3));
                break;
            case 3:
            case 4:
                builder.row(ck).delete();
                break;
            case 5:
                builder.row(ck).delete("m");
                break;
            case 6:
                builder.row(ck).delete("v");
                break;
            case 7:
                builder.row(ck).appendAll("m", Collections.singletonMap(random.nextInt(2), 1));
                break;
            case 8:
                builder.row(ck).add("v", 1).add("m", Collections.singletonMap(random.nextInt(2), 2));
                break;
            default:
                if (random.nextBoolean())
                    builder.row().add("s", 1);
                else
                    builder.ttl(1 + random.nextInt(5)).row(ck).add("v", 2);
        }
        builder.buildAsMutation().apply();
    }

    @Test
    public void testStreamingWholeFileAndLegacyFallback() throws Throwable
    {
        testStreamingWholeFileAndLegacyFallback("{'class': 'LZ4Compressor'}");
    }

    @Test
    public void testStreamingOfEncryptedTable() throws Throwable
    {
        testStreamingWholeFileAndLegacyFallback("{'class': 'Encryptor', 'cipher_algorithm': 'AES/CBC/PKCS5Padding', 'secret_key_strength': 128, " +
                                                "'key_provider': '" + EncryptorTest.KeyProviderFactoryStub.class.getName() + "'}");
    }

    private void testStreamingWholeFileAndLegacyFallback(String compression) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, payload text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'} AND compression = " + compression);
        disableCompaction();

        // Include a > 64 KiB value so TrieTableLegacyStreamWriter flushes multiple LZ4 stream chunks.
        StringBuilder sb = new StringBuilder(80 * 1024);
        for (int i = 0; i < 80 * 1024; i++)
            sb.append((char) ('a' + (i % 26)));
        String largePayload = sb.toString();

        execute("INSERT INTO %s (pk, ck, s, payload) VALUES (1, 1, 'st-1', ?) USING TIMESTAMP 100", largePayload);
        execute("INSERT INTO %s (pk, ck, payload) VALUES (2, 1, 'small') USING TIMESTAMP 100");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader source = cfs.getLiveSSTables().iterator().next();
        assertTrue(source instanceof TrieTableReader);

        // Verify legacy fallback (stream_entire_sstables = false -> TrieTableLegacyStreamWriter -> CassandraStreamReader).
        boolean prevEntire = DatabaseDescriptor.streamEntireSSTables();
        StorageCompatibilityMode prevMode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStreamEntireSSTables(false);
            DseStreamTestUtil.streamToThisNode(cfs, source, false);

            // Whole-SSTable TrieTable receive must be rejected outside NONE compatibility mode.
            DatabaseDescriptor.setStreamEntireSSTables(true);
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            assertThrows(IOException.class, () -> DseStreamTestUtil.streamToThisNode(cfs, source, true));

            // Verify whole-SSTable streaming succeeds in NONE mode.
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            DseStreamTestUtil.streamToThisNode(cfs, source, true);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(prevMode);
            DatabaseDescriptor.setStreamEntireSSTables(prevEntire);
        }

        assertRows(execute("SELECT pk, ck, s, payload FROM %s WHERE pk = 1"), row(1, 1, "st-1", largePayload));
        assertRows(execute("SELECT pk, ck, payload FROM %s WHERE pk = 2"), row(2, 1, "small"));
    }

    /// Deletions of collections, with and without elements, arrive the same in both ways of streaming.
    @Test
    public void testStreamingOfDeletedCollections() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<int, int>, sm map<int, int> static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        Map<Integer, Integer> large = new HashMap<>();
        for (int i = 0; i < 1000; i++)
            large.put(i, i);
        execute("INSERT INTO %s (pk, ck, m, sm) VALUES (1, 1, ?, {1: 1}) USING TIMESTAMP 100", large);
        execute("INSERT INTO %s (pk, ck, m) VALUES (1, 2, {1: 1}) USING TIMESTAMP 100");
        execute("DELETE m FROM %s USING TIMESTAMP 100 WHERE pk = 1 AND ck = 3");
        execute("DELETE m[1], m[2] FROM %s USING TIMESTAMP 100 WHERE pk = 1 AND ck IN (1, 2, 4)");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader source = Iterables.getOnlyElement(cfs.getLiveSSTables());
        List<String> expected = rowsOf(source, 1);
        boolean prevEntire = DatabaseDescriptor.streamEntireSSTables();
        StorageCompatibilityMode prevMode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            for (boolean entire : new boolean[]{ false, true })
            {
                Set<SSTableReader> before = new HashSet<>(cfs.getLiveSSTables());
                DatabaseDescriptor.setStreamEntireSSTables(entire);
                DseStreamTestUtil.streamToThisNode(cfs, source, entire);
                SSTableReader received = Iterables.getOnlyElement(Sets.difference(cfs.getLiveSSTables(), before));
                assertEquals(expected, rowsOf(received, 1));
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(prevMode);
            DatabaseDescriptor.setStreamEntireSSTables(prevEntire);
        }
    }

    private List<String> rowsOf(SSTableReader sstable, int pk) throws Throwable
    {
        List<String> rows = new ArrayList<>();
        try (UnfilteredRowIterator it = partitionOf(sstable, pk))
        {
            rows.add(it.staticRow().toString(sstable.metadata(), true));
            while (it.hasNext())
                rows.add(it.next().toString(sstable.metadata(), true));
        }
        return rows;
    }

    @Test
    public void testInvalidRowDeletionMarkedSuspectOnReadAndCompaction() throws Throwable
    {
        Config.CorruptedTombstoneStrategy prevStrat = DatabaseDescriptor.getCorruptedTombstoneStrategy();
        try
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.exception);
            createTable("CREATE TABLE %s (id int, id2 int, b text, PRIMARY KEY (id, id2)) WITH memtable = 'trie'");
            disableCompaction();

            execute("INSERT INTO %s (id, id2, b) VALUES (1, 1, 'ok')");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            RowUpdateBuilder.deleteRowAt(cfs.metadata(), System.currentTimeMillis() * 1000, -1, 22, 33).apply();
            flush();

            SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
            assertTrue(sstable instanceof TrieTableReader);

            // Compaction must detect invalid row deletion, mark suspect, and surface CorruptSSTableException -> MarshalException.
            Throwable compErr = assertThrows(Throwable.class, cfs::forceMajorCompaction);
            assertTrue("Expected CorruptSSTableException in cause chain, got: " + compErr,
                       hasCause(compErr, CorruptSSTableException.class));
            assertTrue("Expected MarshalException in cause chain, got: " + compErr,
                       hasCause(compErr, MarshalException.class));
            assertTrue(sstable.isMarkedSuspect());
            sstable.unmarkSuspect();

            // Read path must also detect invalid row deletion and mark suspect.
            Throwable readErr = assertThrows(CorruptSSTableException.class,
                                             () -> execute("SELECT * FROM %s WHERE id = 22"));
            assertTrue("Expected MarshalException cause on read, got: " + readErr,
                       hasCause(readErr, MarshalException.class));
            assertTrue(sstable.isMarkedSuspect());
            sstable.unmarkSuspect();
        }
        finally
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(prevStrat);
        }
    }

    @Test
    public void testCorruptTrieCompactionWrapsAsCorruptSSTableException() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compression = {'enabled': 'false'}");
        disableCompaction();

        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 'good-payload-value-1')", i);
        flush();
        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, 2, 'good-payload-value-2')", i);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
        assertEquals(2, sstables.size());
        SSTableReader toCorrupt = sstables.get(0);
        assertTrue(toCorrupt instanceof TrieTableReader);

        try (RandomAccessFile raf = new RandomAccessFile(toCorrupt.getFilename(), "rw"))
        {
            long len = raf.length();
            byte[] junk = new byte[(int) Math.min(256, Math.max(16, len / 2))];
            for (int i = 0; i < junk.length; i++)
                junk[i] = (byte) (0xA5 ^ i);
            raf.seek(0);
            raf.write(junk);
        }
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(toCorrupt.getDataFile());

        Throwable err = assertThrows(Throwable.class, cfs::forceMajorCompaction);
        assertTrue("Expected CorruptSSTableException from corrupt trie compaction, got: " + err,
                   hasCause(err, CorruptSSTableException.class));
        assertTrue("Expected corrupted sstable to be marked suspect", toCorrupt.isMarkedSuspect());
        toCorrupt.unmarkSuspect();
    }

    @Test
    public void testNoSummaryWithExpiredOrInvalidLiveness() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        long now = FBUtilities.nowInSeconds();
        List<LivenessInfo> livenesses = List.of(LivenessInfo.create(1, now),
                                                LivenessInfo.withExpirationTime(1, 100, now + 100),
                                                LivenessInfo.withExpirationTime(1, LivenessInfo.EXPIRED_LIVENESS_TTL, now + 100),
                                                LivenessInfo.withExpirationTime(1, -5, now + 100),
                                                LivenessInfo.withExpirationTime(1, 100, CellData.INVALID_DELETION_TIME));
        TreeMap<DecoratedKey, PartitionUpdate> partitions = new TreeMap<>();
        TableMetadata metadata = currentTableMetadata();
        for (int pk = 0; pk < livenesses.size(); pk++)
        {
            Row.Builder row = BTreeRow.unsortedBuilder();
            row.newRow(Clustering.make(Int32Type.instance.decompose(0)));
            row.addPrimaryKeyLivenessInfo(livenesses.get(pk));
            DecoratedKey key = metadata.partitioner.decorateKey(Int32Type.instance.decompose(pk));
            partitions.put(key, PartitionUpdate.singleRowUpdate(metadata, key, row.build()));
        }

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SerializationHeader header = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), EncodingStats.NO_STATS);
        Set<Integer> summarized = new HashSet<>();
        try (SSTableTxnWriter writer = SSTableTxnWriter.create(cfs, cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables()),
                                                               partitions.size(), 0, null, false, header))
        {
            for (PartitionUpdate partition : partitions.values())
                writer.append(partition.unfilteredIterator());
            TrieTableReader sstable = (TrieTableReader) Iterables.getOnlyElement(writer.finish(true, null));
            try (TrieTableReader.Scan scan = sstable.openVerifyingScan();
                 TrieTablePartitions written = scan.partitions(null))
            {
                while (written.advance())
                {
                    if (written.partitionData().liveSummary != null)
                        summarized.add(Int32Type.instance.compose(written.key().getKey()));
                }
            }
            finally
            {
                sstable.selfRef().release();
            }
        }
        assertEquals(Sets.newHashSet(0, 1), summarized);
    }

    @Test
    public void testTombstoneCountOfDeletionsInsideOthers() throws Throwable
    {
        assertSameTombstonesAsBti("DELETE FROM %s USING TIMESTAMP 10 WHERE pk = 0 AND ck = 0",
                                  "DELETE m[1] FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 0",
                                  "DELETE FROM %s USING TIMESTAMP 10 WHERE pk = 0 AND ck > 1 AND ck < 5",
                                  "DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 3",
                                  "DELETE m FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 4",
                                  "DELETE v FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 4");
        assertSameTombstonesAsBti("DELETE FROM %s USING TIMESTAMP 10 WHERE pk = 0",
                                  "DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck > 1 AND ck < 5",
                                  "DELETE FROM %s USING TIMESTAMP 30 WHERE pk = 0 AND ck > 3 AND ck < 8",
                                  "DELETE FROM %s USING TIMESTAMP 40 WHERE pk = 0 AND ck = 2");
    }

    @Test
    public void testTombstoneCountOfCompactedDeletionsInsideOthers() throws Throwable
    {
        // a compaction moves the deletions of elements from the live content to the deletions
        for (String step : new String[]{ "FLUSH", "COMPACT" })
        {
            // the deletions of the collection are only covered in the first row
            assertSameTombstonesAsBti("DELETE m FROM %s USING TIMESTAMP 10 WHERE pk = 0 AND ck = 0",
                                      "DELETE m[1] FROM %s USING TIMESTAMP 12 WHERE pk = 0 AND ck = 0",
                                      "DELETE m FROM %s USING TIMESTAMP 30 WHERE pk = 0 AND ck = 1",
                                      "DELETE m[1] FROM %s USING TIMESTAMP 32 WHERE pk = 0 AND ck = 1",
                                      "DELETE m[1] FROM %s USING TIMESTAMP 32 WHERE pk = 0 AND ck = 2",
                                      step,
                                      "DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 0",
                                      "DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 1",
                                      "DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 2");
            assertSameTombstonesAsBti("DELETE m FROM %s USING TIMESTAMP 10 WHERE pk = 0 AND ck = 0",
                                      step,
                                      "DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 0");
        }
    }

    @Test
    public void testCopiedRowWithInvalidCells() throws Throwable
    {
        int maxValueSize = DatabaseDescriptor.getMaxValueSize();
        try
        {
            String value = "x".repeat(2 * 1024 * 1024 + 10);
            // The merge can have either sstable first.
            for (int i = 0; i < 5; i++)
            {
                SSTableReader sstable = Iterables.getOnlyElement(flushOverlapping("USING TIMESTAMP 1", value));
                DatabaseDescriptor.setMaxValueSize(2 * 1024 * 1024);
                assertCompactionBlames(sstable);
                DatabaseDescriptor.setMaxValueSize(maxValueSize);
            }
        }
        finally
        {
            DatabaseDescriptor.setMaxValueSize(maxValueSize);
        }
    }

    @Test
    public void testPackedElementLongerThanMaxValueSize() throws Throwable
    {
        int maxValueSize = DatabaseDescriptor.getMaxValueSize();
        try (WithProperties packedSize = new WithProperties().set(CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, 4 << 20))
        {
            Map<Integer, String> m = Map.of(1, "x".repeat((2 << 20) + 10));
            for (String write : new String[]{ "INSERT INTO %s (pk, ck, m) VALUES (0, 1, ?)", "UPDATE %s SET m = m + ? WHERE pk = 0 AND ck = 1" })
            {
                createTable("CREATE TABLE %s (pk int, ck int, m map<int, text>, PRIMARY KEY (pk, ck)) " +
                            "WITH memtable = 'trie' AND compression = {'enabled': 'false'}");
                disableCompaction();
                execute("INSERT INTO %s (pk, ck, m) VALUES (0, 0, {1: 'other'})");
                flush();
                Set<SSTableReader> others = new HashSet<>(getCurrentColumnFamilyStore().getLiveSSTables());
                execute(write, m);
                flush();
                DatabaseDescriptor.setMaxValueSize(2 << 20);
                assertCompactionBlames(Iterables.getOnlyElement(Sets.difference(getCurrentColumnFamilyStore().getLiveSSTables(), others)));
                DatabaseDescriptor.setMaxValueSize(maxValueSize);
            }
        }
        finally
        {
            DatabaseDescriptor.setMaxValueSize(maxValueSize);
        }
    }

    /// Partitions and rows are copied if an sstable only has some of the columns of the others.
    @Test
    public void testCompactionOfSSTablesWithDifferentColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b text, m map<int, text>, s text static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        String[] columns = { "b", "a", "m", "s" };
        Object[] values = { "text", 5, map(1, "one", 2, "two"), "static" };
        for (int i = 0; i < columns.length; i++)
        {
            for (int ck = 0; ck < 50; ck++)
            {
                if (columns[i].equals("s"))
                    execute("INSERT INTO %s (pk, s) VALUES (?, ?)", i, values[i]);
                else
                    execute("INSERT INTO %s (pk, ck, " + columns[i] + ") VALUES (?, ?, ?)", i, ck, values[i]);
                if (!columns[i].equals("s"))
                    execute("INSERT INTO %s (pk, ck, " + columns[i] + ") VALUES (100, ?, ?)", 100 * i + ck, values[i]);
            }
            flush();
            if (i == 1)
                execute("ALTER TABLE %s ADD aa int");
        }
        execute("INSERT INTO %s (pk, ck, aa) VALUES (1, 7, 8)");
        flush();
        Object[][] expected = getRows(execute("SELECT * FROM %s"));
        assertEquals(301, expected.length);
        compact();
        assertRows(execute("SELECT * FROM %s"), expected);
        SSTableReader compacted = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        try (IVerifier verifier = compacted.getVerifier(getCurrentColumnFamilyStore(), new OutputHandler.LogOutput(), true,
                                                        IVerifier.options().extendedVerification(true).validateAllRows(true).build()))
        {
            verifier.verify();
        }
    }

    /// The rows of small partitions are held for the index, and those of large ones are read back.
    @Test
    public void testIndexOfCompactedPartitionsOfAllSizes() throws Throwable
    {
        for (String compression : new String[]{ "{'enabled': false}", "{'class': 'LZ4Compressor'}" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, b blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND compression = " + compression);
            createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
            disableCompaction();
            int[] rowCounts = { 1, 40, 3, 300, 2, 40, 40 };
            Random random = new Random(1);
            byte[] value = new byte[1 << 16];
            for (int round = 0; round < 2; round++)
            {
                for (int pk = 0; pk < rowCounts.length; pk++)
                {
                    for (int ck = round; ck < rowCounts[pk]; ck += 2)
                    {
                        random.nextBytes(value);
                        execute("INSERT INTO %s (pk, ck, v, b) VALUES (?, ?, ?, ?)", pk, ck, ck, ByteBuffer.wrap(value));
                    }
                }
                flush();
            }
            compact();
            assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
            for (int ck : new int[]{ 0, 1, 2, 3, 39, 40, 200, 299 })
            {
                Set<Integer> expected = new HashSet<>();
                for (int pk = 0; pk < rowCounts.length; pk++)
                {
                    if (ck < rowCounts[pk])
                        expected.add(pk);
                }
                Set<Integer> found = new HashSet<>();
                for (Object[] row : getRows(execute("SELECT pk, ck FROM %s WHERE v = ?", ck)))
                {
                    assertEquals(ck, row[1]);
                    assertTrue(found.add((Integer) row[0]));
                }
                assertEquals(expected, found);
            }
        }
    }

    /// Makes two sstables with rows of a partition, and returns the one that has a row with `value`.
    private List<SSTableReader> flushOverlapping(String times, String value) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compression = {'enabled': 'false'}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 'other') USING TIMESTAMP 1");
        flush();
        Set<SSTableReader> others = new HashSet<>(cfs.getLiveSSTables());
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, ?) " + times, value);
        flush();
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
        sstables.removeAll(others);
        return sstables;
    }

    /// Replaces the data of an uncompressed sstable that has one partition.
    private static void writeWithChecksum(SSTableReader sstable, byte[] data) throws IOException
    {
        try (RandomAccessFile file = new RandomAccessFile(sstable.getFilename(), "rw"))
        {
            file.write(data);
        }
        try (SequentialWriter writer = new SequentialWriter(sstable.descriptor.fileFor(TrieTableFormat.Components.CRC), SequentialWriterOption.newBuilder().finishOnClose(true).build()))
        {
            writer.writeInt(PageAware.PAGE_SIZE);
            for (int start = 0; start < data.length; start += PageAware.PAGE_SIZE)
                writer.writeInt((int) ChecksumType.CRC32.of(data, start, Math.min(data.length - start, PageAware.PAGE_SIZE)));
        }
        if (ChunkCache.instance != null)
        {
            ChunkCache.instance.invalidateFileNow(sstable.getDataFile());
            ChunkCache.instance.invalidateFileNow(sstable.descriptor.fileFor(TrieTableFormat.Components.CRC));
        }
    }

    private void assertCompactionBlames(SSTableReader sstable)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Throwable error = assertThrows(Throwable.class, cfs::forceMajorCompaction);
        assertTrue("Expected a CorruptSSTableException, got " + error, hasCause(error, CorruptSSTableException.class));
        for (SSTableReader live : cfs.getLiveSSTables())
        {
            assertEquals(live.descriptor.toString(), live.descriptor.equals(sstable.descriptor), live.isMarkedSuspect());
            live.unmarkSuspect();
        }
    }

    @Test
    public void testCorruptDeletionsAreBlamedOnTheirSSTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compression = {'enabled': 'false'}");
        disableCompaction();
        for (int i = 0; i < 3; i++)
        {
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, 0)", i);
            execute("DELETE FROM %s WHERE pk = 0 AND ck > ? AND ck < ?", 10 * (i + 1), 10 * (i + 1) + 5);
            flush();
        }

        // whichever the merge has first, and without the check that reads the deletions of each by themselves before
        Config.CorruptedTombstoneStrategy strategy = DatabaseDescriptor.getCorruptedTombstoneStrategy();
        try
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.disabled);
            for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
            {
                byte[] valid = Files.readAllBytes(sstable.getDataFile().toPath());
                int corrupted = 0;
                for (int position = 0; position < valid.length - FrameTrailer.size(1); position++)
                {
                    byte[] data = valid.clone();
                    data[position] ^= (byte) 0xFF;
                    writeWithChecksum(sstable, data);
                    if (!hasOnlyInvalidDeletions((TrieTableReader) sstable))
                        continue;
                    ++corrupted;
                    assertCompactionBlames(sstable);
                }
                assertTrue(corrupted > 0);
                writeWithChecksum(sstable, valid);
            }
        }
        finally
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(strategy);
        }
        getCurrentColumnFamilyStore().forceMajorCompaction();
        assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
    }

    /// Whether the live content of the only partition can be read, but not its deletions.
    private static boolean hasOnlyInvalidDeletions(TrieTableReader sstable)
    {
        try (TrieTableReader.Scan scan = sstable.openVerifyingScan();
             TrieTablePartitions partitions = scan.partitions(null))
        {
            assertTrue(partitions.advance());
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = partitions.trie().cursor(Direction.FORWARD))
            {
                for (long position = cursor.encodedPosition(); !Cursor.isExhausted(position); position = cursor.advance())
                    cursor.content();
            }
            try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = partitions.trie().cursor(Direction.FORWARD);
                 RangeCursor<TrieTombstoneMarker> deletions = cursor.deletionBranchCursor(Direction.FORWARD))
            {
                if (deletions == null)
                    return false;
                try
                {
                    for (long position = deletions.encodedPosition(); !Cursor.isExhausted(position); position = deletions.advance())
                        deletions.content();
                    return false;
                }
                catch (RuntimeException | AssertionError e)
                {
                    return true;
                }
            }
        }
        catch (RuntimeException | AssertionError e)
        {
            return false;
        }
    }

    @Test
    public void testCompactionLeavesNothingOfDeletionsInsideNewerRowDeletion() throws Throwable
    {
        String deleteRow = "DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck = 0";
        countTombstones(TrieTableFormat.getInstance(), deleteRow);
        int expected = onlyPartitionData().totalDeletionBranchMarkers;
        for (String deletion : new String[]{ "DELETE m FROM %s USING TIMESTAMP 10 WHERE pk = 0 AND ck = 0",
                                             "DELETE m[1] FROM %s USING TIMESTAMP 10 WHERE pk = 0 AND ck = 0" })
        {
            for (String step : new String[]{ "FLUSH", "COMPACT" })
            {
                countTombstones(TrieTableFormat.getInstance(), deletion, step, deleteRow);
                assertEquals(deletion + ' ' + step, expected, onlyPartitionData().totalDeletionBranchMarkers);
            }
        }
    }

    private TrieTablePartitionData onlyPartitionData()
    {
        TrieTableReader sstable = (TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        try (TrieTableReader.Scan scan = sstable.openVerifyingScan();
             TrieTablePartitions partitions = scan.partitions(null))
        {
            assertTrue(partitions.advance());
            return partitions.partitionData();
        }
    }

    @Test
    public void testPartitionTombstoneCountWithRangeInsidePartitionDeletion() throws Throwable
    {
        assertSameTombstonesAsBti("DELETE FROM %s USING TIMESTAMP 10 WHERE pk = 0",
                                  "FLUSH",
                                  "DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0 AND ck > 1 AND ck < 5");
        assertEquals(2, onlyPartitionData().tombstoneCount);
    }

    /// Applies the statements, each of which can be FLUSH or COMPACT, with each format, compacts the sstables if there are
    /// several, and compares the number of tombstones in the statistics.
    private void assertSameTombstonesAsBti(String... statements) throws Throwable
    {
        assertEquals(countTombstones(BtiFormat.getInstance(), statements), countTombstones(TrieTableFormat.getInstance(), statements), 0.01);
    }

    private double countTombstones(SSTableFormat<?, ?> format, String... statements) throws Throwable
    {
        DatabaseDescriptor.setSelectedSSTableFormat(format);
        createTable("CREATE TABLE %s (pk int, ck int, v int, m map<int, int>, PRIMARY KEY (pk, ck)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();
        for (String statement : statements)
        {
            if (statement.equals("FLUSH") || statement.equals("COMPACT"))
                flush();
            if (statement.equals("COMPACT"))
                Util.compactAll(getCurrentColumnFamilyStore(), 0L).get();
            else if (!statement.equals("FLUSH"))
                execute(statement);
        }
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        if (cfs.getLiveSSTables().size() > 1)
            Util.compactAll(cfs, 0L).get();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertEquals(format.name(), sstable.descriptor.getFormat().name());
        return sstable.getDroppableTombstonesBefore(FBUtilities.nowInSeconds() + 1000);
    }

    private static boolean hasCause(Throwable t, Class<? extends Throwable> expected)
    {
        for (Throwable cur = t; cur != null; cur = cur.getCause())
        {
            if (expected.isInstance(cur))
                return true;
        }
        return false;
    }
}
