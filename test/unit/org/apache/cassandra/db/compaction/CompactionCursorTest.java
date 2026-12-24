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

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import com.google.common.collect.Iterables;
import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.RateLimiter;

import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.Util;
import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.compaction.IteratorFromCursor;
import org.apache.cassandra.io.sstable.compaction.SortedStringTableCursor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

public class CompactionCursorTest extends CQLTester
{
    @Test
    public void testCursorsAreClosedWhenBuildingOneFails()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int pk = 0; pk < 2; pk++)
        {
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
            flush();
        }
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());

        List<RandomAccessReader> opened = new ArrayList<>();
        SSTableReader first = Mockito.spy(sstables.get(0));
        Mockito.doAnswer(invocation -> {
            RandomAccessReader reader = Mockito.spy((RandomAccessReader) invocation.callRealMethod());
            opened.add(reader);
            return reader;
        }).when(first).openDataReaderForScan(Mockito.any(), Mockito.any());
        SSTableReader second = Mockito.spy(sstables.get(1));
        FSReadError error = new FSReadError(new IOException("injected read error"), second.getFilename());
        Mockito.doThrow(error).when(second).openDataReaderForScan(Mockito.any(), Mockito.any());

        try (CompactionController controller = new CompactionController(cfs, Collections.emptySet(), Integer.MIN_VALUE))
        {
            assertThatThrownBy(() -> new CompactionCursor(OperationType.COMPACTION, Arrays.asList(first, second), null, controller,
                                                          RateLimiter.create(Double.MAX_VALUE), FBUtilities.nowInSeconds()))
            .isSameAs(error);
        }
        assertEquals(1, opened.size());
        Mockito.verify(opened.get(0)).close();
    }

    /**
     * Row liveness with a negative TTL is corrupt data whatever the corrupted_tombstone_strategy, for cursors as for
     * iterators.
     */
    @Test
    public void testRowWithNegativeTTL()
    {
        createTable("CREATE TABLE %s (pk int, ck int, PRIMARY KEY (pk, ck)) WITH memtable = 'skiplist'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        LivenessInfo liveness = LivenessInfo.withExpirationTime(1, -5, FBUtilities.nowInSeconds());
        Row row = BTreeRow.noCellLiveRow(Clustering.make(ByteBufferUtil.bytes(1)), liveness);
        new Mutation(PartitionUpdate.singleRowUpdate(cfs.metadata(), cfs.decorateKey(ByteBufferUtil.bytes(1)), row)).applyUnsafe();
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

        Config.CorruptedTombstoneStrategy strategy = DatabaseDescriptor.getCorruptedTombstoneStrategy();
        DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.disabled);
        try
        {
            assertThatThrownBy(() -> readAll(sstable.getScanner())).isInstanceOf(CorruptSSTableException.class);
            assertThatThrownBy(() -> readAll(new IteratorFromCursor(cfs.metadata(), new SortedStringTableCursor(sstable))))
            .isInstanceOf(CorruptSSTableException.class);
        }
        finally
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(strategy);
        }
    }

    /**
     * The length of a value is corrupt and spans the next row, so that what follows the value reads as the row after it.
     */
    @Test
    public void testValueLengthSpansNextRow() throws IOException
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH compression = {'enabled': 'false'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int ck = 1; ck <= 3; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?) USING TIMESTAMP 1", ck, ByteBufferUtil.bytes(0x11111111 * ck));
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        int value = dataOffsetOf(sstable, 0x11111111);
        int rowSize = dataOffsetOf(sstable, 0x22222222) - value;
        overwriteData(sstable, value - 1, 4 + rowSize);

        assertCorrupt(sstable);
    }

    @Test(timeout = 60000)
    public void testCellCountDoesNotFitInt() throws IOException
    {
        testCellCountDoesNotFitInt(0xF0, 0x80, 0, 0, 0); // 0x80000000
        testCellCountDoesNotFitInt(0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF); // -1
    }

    private void testCellCountDoesNotFitInt(int... count) throws IOException
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH compression = {'enabled': 'false'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        execute("INSERT INTO %s (pk, ck, m) VALUES (0, 1, ?) USING TIMESTAMP 1", map(0x11111111, 1));
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        // the flags and the path length are between the cell count and the path of the first cell
        overwriteData(sstable, dataOffsetOf(sstable, 0x11111111) - 3, count);

        assertCorrupt(sstable);
    }

    private static int dataOffsetOf(SSTableReader sstable, int value) throws IOException
    {
        return Bytes.indexOf(Files.readAllBytes(Paths.get(sstable.getFilename())), Ints.toByteArray(value));
    }

    private static void overwriteData(SSTableReader sstable, int offset, int... bytes) throws IOException
    {
        try (RandomAccessFile file = new RandomAccessFile(sstable.getFilename(), "rw"))
        {
            file.seek(offset);
            for (int b : bytes)
                file.write(b);
        }
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(sstable.getDataFile());
    }

    private static void assertCorrupt(SSTableReader sstable)
    {
        assertThatThrownBy(() -> readAll(new IteratorFromCursor(sstable.metadata(), new SortedStringTableCursor(sstable))))
        .isInstanceOf(CorruptSSTableException.class);
    }

    private static void readAll(UnfilteredPartitionIterator partitions)
    {
        try (partitions)
        {
            Util.consume(partitions);
        }
    }
}
