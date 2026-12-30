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

package org.apache.cassandra.db.compaction;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.schema.CompactionParams.TombstoneOption;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Garbage collection, overlapping-tombstone compaction, and exhausted trie iterators must release cached chunks and
 * SSTableReader references.
 */
public class GarbageCollectBuffersTest extends CQLTester
{
    private static final int WIDE_CELL_BYTES = 20 * 1024;

    private SSTableFormat<?, ?> previousFormat;
    private Config.DiskAccessMode previousMode;
    private boolean previousChunkCacheEnabled;

    @Before
    public void readThroughChunkCache()
    {
        previousFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        previousMode = DatabaseDescriptor.getDiskAccessMode();
        previousChunkCacheEnabled = ChunkCache.instance.isEnabled();
        DatabaseDescriptor.setSelectedSSTableFormat(TrieTableFormat.getInstance());
        DatabaseDescriptor.setDiskAccessMode(Config.DiskAccessMode.standard);
        ChunkCache.instance.enable(true);
    }

    @After
    public void restoreSettings()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(previousFormat);
        DatabaseDescriptor.setDiskAccessMode(previousMode);
        ChunkCache.instance.enable(previousChunkCacheEnabled);
    }

    @Test
    public void testReplacedCells() throws Throwable
    {
        testGarbageCollectCell(1);
    }

    @Test
    public void testRowOfOtherSSTableOnly() throws Throwable
    {
        testGarbageCollectCell(2);
    }

    @Test
    public void testReplacedCellsByRowWithTombstone() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH memtable = 'trie'");
        disableCompaction();
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, 1, 1, 1)");
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, 2, 1, 1)");
        flush();
        execute("DELETE FROM %s WHERE k = 1 AND c = 1");
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, 3, 2, 2)");
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, 4, 2, 2)");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Map<SSTableReader, Integer> beforeRefs = refCounts(cfs);
        ChunksInUse.assertNone();
        cfs.garbageCollect(TombstoneOption.ROW, 1);
        ChunksInUse.assertNone();
        assertRefsReleased(cfs, beforeRefs);
        assertRows(execute("SELECT c, a, b FROM %s WHERE k = 1"),
                   row(2, 1, 1),
                   row(3, 2, 2),
                   row(4, 2, 2));
    }

    @Test
    public void testProvideOverlappingTombstonesCell() throws Throwable
    {
        testProvideOverlappingTombstones("cell", false);
    }

    @Test
    public void testProvideOverlappingTombstonesRow() throws Throwable
    {
        testProvideOverlappingTombstones("row", true);
    }

    private void testProvideOverlappingTombstones(String option, boolean withDeletion) throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY (k, c)) " +
                    "WITH memtable = 'trie' AND compaction = {'class': 'SizeTieredCompactionStrategy', 'provide_overlapping_tombstones': '" + option + "'}");
        disableCompaction();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, 1, 1, 1)");
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, 2, 1, 1)");
        flush();
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, 2, 2, 2)");
        flush();

        Collection<Descriptor> older = new ArrayList<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            older.add(sstable.descriptor);
        assertThat(older).hasSize(2);

        if (withDeletion)
        {
            execute("DELETE FROM %s WHERE k = 1 AND c = 1");
            execute("INSERT INTO %s (k, c, a, b) VALUES (1, 3, 3, 3)");
            execute("INSERT INTO %s (k, c, a, b) VALUES (1, 4, 4, 4)");
        }
        else
        {
            execute("INSERT INTO %s (k, c, a, b) VALUES (1, 1, 3, 3)");
            execute("INSERT INTO %s (k, c, a, b) VALUES (1, 2, 3, 3)");
            execute("INSERT INTO %s (k, c, a, b) VALUES (1, 3, 3, 3)");
        }
        flush();
        assertThat(cfs.getLiveSSTables()).hasSize(3);

        Map<SSTableReader, Integer> beforeRefs = refCounts(cfs);
        ChunksInUse.assertNone();
        FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(cfs, older, CompactionManager.NO_GC));
        ChunksInUse.assertNone();
        assertRefsReleased(cfs, beforeRefs);

        if (withDeletion)
            assertRows(execute("SELECT c, a, b FROM %s WHERE k = 1"),
                       row(2, 2, 2),
                       row(3, 3, 3),
                       row(4, 4, 4));
        else
            assertRows(execute("SELECT c, a, b FROM %s WHERE k = 1"),
                       row(1, 3, 3),
                       row(2, 3, 3),
                       row(3, 3, 3));
    }

    @Test
    public void testMultiChunkWideRowGarbageCollect() throws Throwable
    {
        for (TombstoneOption option : new TombstoneOption[]{ TombstoneOption.CELL, TombstoneOption.ROW })
        {
            createTable("CREATE TABLE %s (k int, c int, c0 blob, c1 blob, c2 blob, c3 blob, PRIMARY KEY (k, c)) " +
                        "WITH memtable = 'trie' AND compression = {'enabled': false}");
            disableCompaction();

            execute("INSERT INTO %s (k, c, c0, c1, c2, c3) VALUES (1, 1, ?, ?, ?, ?)",
                    wideBlob(1, 0), wideBlob(1, 1), wideBlob(1, 2), wideBlob(1, 3));
            execute("INSERT INTO %s (k, c, c0, c1, c2, c3) VALUES (1, 2, ?, ?, ?, ?)",
                    wideBlob(2, 0), wideBlob(2, 1), wideBlob(2, 2), wideBlob(2, 3));
            flush();

            execute("INSERT INTO %s (k, c, c0, c1, c2, c3) VALUES (1, 1, ?, ?, ?, ?)",
                    wideBlob(11, 0), wideBlob(11, 1), wideBlob(11, 2), wideBlob(11, 3));
            execute("INSERT INTO %s (k, c, c0, c1, c2, c3) VALUES (1, 3, ?, ?, ?, ?)",
                    wideBlob(13, 0), wideBlob(13, 1), wideBlob(13, 2), wideBlob(13, 3));
            if (option == TombstoneOption.ROW)
                execute("DELETE FROM %s WHERE k = 1 AND c = 2");
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            Map<SSTableReader, Integer> beforeRefs = refCounts(cfs);
            ChunksInUse.assertNone();
            cfs.garbageCollect(option, 1);
            ChunksInUse.assertNone();
            assertRefsReleased(cfs, beforeRefs);

            if (option == TombstoneOption.ROW)
                assertRows(execute("SELECT c, c0 FROM %s WHERE k = 1"),
                           row(1, wideBlob(11, 0)),
                           row(3, wideBlob(13, 0)));
            else
                assertRows(execute("SELECT c, c0 FROM %s WHERE k = 1"),
                           row(1, wideBlob(11, 0)),
                           row(2, wideBlob(2, 0)),
                           row(3, wideBlob(13, 0)));
        }
    }

    @Test
    public void testLiveAndReverseReadExhaustedWithoutClose() throws Throwable
    {
        for (boolean withDeletion : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (k int, s0 blob static, s1 blob static, c int, v0 blob, v1 blob, PRIMARY KEY (k, c)) " +
                        "WITH memtable = 'trie' AND compression = {'enabled': false}");
            disableCompaction();
            execute("INSERT INTO %s (k, s0, s1) VALUES (1, ?, ?)", wideBlob(0, 0), wideBlob(0, 1));
            for (int c = 1; c <= 4; c++)
                execute("INSERT INTO %s (k, c, v0, v1) VALUES (1, ?, ?, ?)", c, wideBlob(c, 0), wideBlob(c, 1));
            if (withDeletion)
                execute("DELETE FROM %s WHERE k = 1 AND c = 2");
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
            TableMetadata metadata = cfs.metadata();
            DecoratedKey key = metadata.partitioner.decorateKey(ByteBufferUtil.bytes(1));

            for (boolean reversed : new boolean[]{ false, true })
            {
                Map<SSTableReader, Integer> beforeRefs = refCounts(cfs);
                ChunksInUse.assertNone();
                UnfilteredRowIterator drained = sstable.rowIterator(key, Slices.ALL, ColumnFilter.all(metadata), reversed, SSTableReadsListener.NOOP_LISTENER);
                List<Unfiltered> items = new ArrayList<>();
                while (drained.hasNext())
                    items.add(drained.next());
                assertThat(items).isNotEmpty();
                ChunksInUse.assertNone();
                assertRefsReleased(cfs, beforeRefs);
                drained.close();
                ChunksInUse.assertNone();
                assertRefsReleased(cfs, beforeRefs);
            }
        }
    }

    /**
     * The older sstable has the row with the given clustering, and the newer one has clustering 1.
     */
    private void testGarbageCollectCell(int older) throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH memtable = 'trie'");
        disableCompaction();
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, ?, 1, 1)", older);
        flush();
        execute("INSERT INTO %s (k, c, a, b) VALUES (1, 1, 2, 2)");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Map<SSTableReader, Integer> beforeRefs = refCounts(cfs);
        ChunksInUse.assertNone();
        cfs.garbageCollect(TombstoneOption.CELL, 1);
        ChunksInUse.assertNone();
        assertRefsReleased(cfs, beforeRefs);
    }

    private static ByteBuffer wideBlob(int rowId, int colId)
    {
        byte[] bytes = new byte[WIDE_CELL_BYTES];
        Arrays.fill(bytes, (byte) (rowId * 31 + colId + 1));
        return ByteBuffer.wrap(bytes);
    }

    private static Map<SSTableReader, Integer> refCounts(ColumnFamilyStore cfs)
    {
        Map<SSTableReader, Integer> counts = new HashMap<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            counts.put(sstable, sstable.selfRef().globalCount());
        return counts;
    }

    private static void assertRefsReleased(ColumnFamilyStore cfs, Map<SSTableReader, Integer> before)
    {
        Awaitility.await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> {
            Set<SSTableReader> live = cfs.getLiveSSTables();
            for (Map.Entry<SSTableReader, Integer> entry : before.entrySet())
            {
                SSTableReader sstable = entry.getKey();
                int expected = live.contains(sstable) ? entry.getValue() : 0;
                assertThat(sstable.selfRef().globalCount()).isEqualTo(expected);
            }
        });
    }
}
