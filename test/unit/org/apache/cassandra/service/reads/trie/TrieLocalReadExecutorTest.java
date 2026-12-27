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

package org.apache.cassandra.service.reads.trie;

import java.io.UncheckedIOException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.NavigableSet;
import java.util.Random;
import java.util.TreeSet;
import java.util.UUID;

import com.dynatrace.hash4j.hashing.HashValue128;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import com.dynatrace.hash4j.hashing.HashStream128;
import com.dynatrace.hash4j.hashing.Hashing;
import com.google.common.collect.Iterables;
import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringBound;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Columns;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.io.compress.DeflateCompressor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitions;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.metrics.ClearableHistogram;
import org.apache.cassandra.metrics.LatencyMetrics;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.trie.TrieReadCommand.ResponseUse;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.memory.BufferPools;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TrieLocalReadExecutorTest extends CQLTester
{
    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());
    private static SSTableFormat<?, ?> savedFormat;

    @BeforeClass
    public static void configureTrieTable()
    {
        DatabaseDescriptor.daemonInitialization();
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(TrieTableFormat.NAME));
    }

    @AfterClass
    public static void restoreFormat()
    {
        if (savedFormat != null)
            DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
        PROPERTIES.close();
    }

    @Test
    public void testSinglePartitionExactVsSummarizedAndMaxTimestampSkip() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();

        // Flush 200 live rows into an older TrieTable SSTable at ts=100.
        for (int ck = 0; ck < 200; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?) USING TIMESTAMP 100", ck, "old-" + ck);
        flush();

        // Write a newer range tombstone deleting [0..195] at ts=200 plus 2 newer live rows at ts=201.
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 1 AND ck >= 0 AND ck <= 195");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 198, 'new-198') USING TIMESTAMP 201");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 200, 'new-200') USING TIMESTAMP 201");

        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        long now = FBUtilities.nowInSeconds();
        ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                            now,
                                                            ColumnFilter.all(meta),
                                                            RowFilter.none(),
                                                            DataLimits.cqlLimits(10),
                                                            dk,
                                                            new ClusteringIndexSliceFilter(Slices.ALL, false));

        int prevBudget = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
        try
        {
            DatabaseDescriptor.setTrieReadExactTombstoneBudget(64);
            TrieReadResponse.TrieDataResponse exactRsp;
            try (ReadExecutionController controller = cmd.executionController(false))
            {
                exactRsp = TrieLocalReadExecutor.executeData(cmd, cfs, controller);
            }
            // Live rows surviving: 196, 197, 198, 199, 200 => 5 rows!
            assertEquals(5, exactRsp.rowCount);
            assertFalse(exactRsp.hasMoreData());
            assertEquals(TrieSummaryMode.EXACT, exactRsp.summaryMode());
            assertEquals(1, exactRsp.deletionSummary.exactDeletions.size());

            // Now add 300 individual row tombstones in memtable so budget=16 switches to SUMMARIZED.
            for (int ck = 1000; ck < 1300; ck++)
                execute("DELETE FROM %s USING TIMESTAMP 300 WHERE pk = 1 AND ck = ?", ck);

            DatabaseDescriptor.setTrieReadExactTombstoneBudget(16);
            TrieReadResponse.TrieDataResponse sumRsp;
            try (ReadExecutionController controller = cmd.executionController(false))
            {
                sumRsp = TrieLocalReadExecutor.executeData(cmd, cfs, controller);
            }
            assertEquals(5, sumRsp.rowCount);
            assertEquals(TrieSummaryMode.SUMMARIZED, sumRsp.summaryMode());
            assertFalse(sumRsp.deletionSummary.spans.isEmpty());
            assertEquals(300L, sumRsp.deletionSummary.spans.get(0).maxDeletionOrExpiringTs);

            // Digest query returns TrieDigestResponse matching executeData().toDigestResponse().
            ReadCommand digestCmd = cmd.copyAsDigestQuery(ReplicaUtils.full(FBUtilities.getBroadcastAddressAndPort()));
            TrieReadResponse digestRsp;
            try (ReadExecutionController controller = digestCmd.executionController(false))
            {
                digestRsp = TrieLocalReadExecutor.execute(digestCmd, cfs, controller);
            }
            assertTrue(digestRsp.isDigestResponse());
            assertEquals(sumRsp.digest(), digestRsp.digest());
        }
        finally
        {
            DatabaseDescriptor.setTrieReadExactTombstoneBudget(prevBudget);
        }
    }

    @Test
    public void testStaticReversedAndRangeLimitsWithTruncatedPartitions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();

        execute("INSERT INTO %s (pk, s) VALUES (1, 's1')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 'v11')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 'v12')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 3, 'v13')");
        execute("INSERT INTO %s (pk, s) VALUES (2, 's2')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 10, 'v210')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 20, 'v220')");
        flush();

        // Reversed single-partition read with LIMIT 2 on pk=1.
        DecoratedKey dk1 = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ReadCommand revCmd = SinglePartitionReadCommand.create(meta,
                                                               FBUtilities.nowInSeconds(),
                                                               ColumnFilter.all(meta),
                                                               RowFilter.none(),
                                                               DataLimits.cqlLimits(2),
                                                               dk1,
                                                               new ClusteringIndexSliceFilter(Slices.ALL, true));
        TrieReadResponse.TrieDataResponse revRsp;
        try (ReadExecutionController controller = revCmd.executionController(false))
        {
            revRsp = TrieLocalReadExecutor.executeData(revCmd, cfs, controller);
        }
        assertEquals(2, revRsp.rowCount);
        assertTrue(revRsp.isReversed());
        assertTrue(revRsp.hasMoreData());
        assertNotNull(revRsp.lastClusteringPath);

        // Range read with PER PARTITION LIMIT 1 and global LIMIT 10 -> both partitions truncated!
        PartitionRangeReadCommand rangeCmd = PartitionRangeReadCommand.create(
            meta,
            FBUtilities.nowInSeconds(),
            ColumnFilter.all(meta),
            RowFilter.none(),
            DataLimits.cqlLimits(10, 1),
            DataRange.allData(meta.partitioner));
        TrieReadResponse.TrieDataResponse rangeRsp;
        try (ReadExecutionController controller = rangeCmd.executionController(false))
        {
            rangeRsp = TrieLocalReadExecutor.executeData(rangeCmd, cfs, controller);
        }
        assertEquals(2, rangeRsp.rowCount);
        assertFalse(rangeRsp.hasMoreData());
        assertEquals(2, rangeRsp.truncatedPartitions.size());
    }

    @Test
    public void testStep2DeletionCheckCoveringRangeExpiredAndRetryDetection() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();

        // Range deletion covering [10..20] at ts=500, plus an expired cell at ck=30 (ts=400, ttl=1), plus live at ck=40 (ts=100).
        execute("DELETE FROM %s USING TIMESTAMP 500 WHERE pk = 1 AND ck >= 10 AND ck <= 20");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 30, 'expiring') USING TIMESTAMP 400 AND TTL 1");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 40, 'live') USING TIMESTAMP 100");

        long nowLater = FBUtilities.nowInSeconds() + 5;
        DecoratedKey dk1 = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ReadCommand step1Cmd = SinglePartitionReadCommand.create(meta,
                                                                 nowLater,
                                                                 ColumnFilter.all(meta),
                                                                 RowFilter.none(),
                                                                 DataLimits.cqlLimits(10),
                                                                 dk1,
                                                                 new ClusteringIndexSliceFilter(Slices.ALL, false));
        TrieReadResponse.TrieDataResponse step1Rsp;
        try (ReadExecutionController controller = step1Cmd.executionController(false))
        {
            step1Rsp = TrieLocalReadExecutor.executeData(step1Cmd, cfs, controller);
        }
        long viewGen = step1Rsp.viewGeneration;
        long truncGen = step1Rsp.truncateGeneration;
        UUID schemaVer = step1Rsp.tableSchemaVersion();

        ByteBuffer pkBuf = Int32Type.instance.decompose(1);
        byte[] ck15 = clusteringBytes(meta, 15);
        byte[] ck30v = cellBytes(meta, 30, "v");
        byte[] ck40 = clusteringBytes(meta, 40);

        ColumnMetadata vCol = meta.getColumn(ByteBuffer.wrap("v".getBytes()));
        int vIdx = TrieBackedRow.columnIdsMap(meta.regularAndStaticColumns().regulars).getValue(vCol.name);

        // 1. Check ck=15 (covered by range deletion@500) and ck=30.v (expired cell@400) with INCLUDE_REPAIR_DATA.
        TrieDeletionCheckRequest req = new TrieDeletionCheckRequest(
            meta.id,
            schemaVer,
            viewGen,
            truncGen,
            nowLater,
            5000,
            TrieDeletionCheckRequest.FLAG_SINGLE_PARTITION | TrieDeletionCheckRequest.FLAG_INCLUDE_REPAIR_DATA,
            pkBuf,
            new ByteBuffer[0],
            new int[0],
            new ByteBuffer[]{ vCol.name.bytes },
            new int[]{ vIdx },
            Arrays.asList(new TrieDeletionCheckRequest.Candidate(ck15, TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS, 100L),
                          new TrieDeletionCheckRequest.Candidate(ck30v, TrieDeletionCheckRequest.ENTRY_KIND_CELL, 100L)));

        TrieDeletionCheckResponse rsp = TrieDeletionCheckExecutor.execute(req, cfs);
        assertEquals(TrieDeletionCheckResponse.Status.OK, rsp.status);
        assertEquals(2, rsp.results.size());
        assertEquals(0, rsp.results.get(0).candidateIndex);
        assertEquals(TrieDeletionCheckResponse.KIND_RANGE_DELETION, rsp.results.get(0).resultKind);
        assertEquals(500L, rsp.results.get(0).timestamp);
        assertNotNull(rsp.results.get(0).rangeStartBound);
        assertNotNull(rsp.results.get(0).rangeEndBound);
        assertEquals(1, rsp.results.get(1).candidateIndex);
        assertEquals(TrieDeletionCheckResponse.KIND_EXPIRED_CELL, rsp.results.get(1).resultKind);
        assertEquals(400L, rsp.results.get(1).timestamp);
        assertNotNull(rsp.results.get(1).valueBytes);

        // 2. Concurrent live write detection: ck=40 has live liveness at ts=100 >= minTs=50 -> VIEW_OR_CONCURRENT_WRITE_RETRY.
        TrieDeletionCheckRequest liveConflictReq = new TrieDeletionCheckRequest(
            meta.id,
            schemaVer,
            viewGen,
            truncGen,
            nowLater,
            5000,
            TrieDeletionCheckRequest.FLAG_SINGLE_PARTITION,
            pkBuf,
            new ByteBuffer[0],
            new int[0],
            new ByteBuffer[]{ vCol.name.bytes },
            new int[]{ vIdx },
            Collections.singletonList(new TrieDeletionCheckRequest.Candidate(ck40, TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS, 50L)));
        assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                     TrieDeletionCheckExecutor.execute(liveConflictReq, cfs).status);

        // 3. Concurrent ordinary memtable mutation (without flush) bumps write epoch -> VIEW_OR_CONCURRENT_WRITE_RETRY.
        execute("UPDATE %s USING TIMESTAMP 600 SET v = NULL WHERE pk = 1 AND ck = 40");
        assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                     TrieDeletionCheckExecutor.execute(req, cfs).status);

        // 4. Flush bumps viewGeneration -> VIEW_OR_CONCURRENT_WRITE_RETRY with stale viewGen.
        flush();
        assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                     TrieDeletionCheckExecutor.execute(req, cfs).status);

        // 5. Schema change bumps tableSchemaVersion -> SCHEMA_CHANGED_RETRY with stale schemaVer.
        alterTable("ALTER TABLE %s ADD a text");
        assertEquals(TrieDeletionCheckResponse.Status.SCHEMA_CHANGED_RETRY,
                     TrieDeletionCheckExecutor.execute(req, cfs).status);
    }

    @Test
    public void testPartitionDeletionInSstableSuppressesOlderMemtableInsert() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();

        // Flush partition deletion at ts=200 (SSTable maxTimestamp == 200), then insert older row at ts=100 into memtable.
        execute("DELETE FROM %s USING TIMESTAMP 200 WHERE pk = 1");
        flush();
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 'stale') USING TIMESTAMP 100");

        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                            FBUtilities.nowInSeconds(),
                                                            ColumnFilter.all(meta),
                                                            RowFilter.none(),
                                                            DataLimits.cqlLimits(10),
                                                            dk,
                                                            new ClusteringIndexSliceFilter(Slices.ALL, false));
        TrieReadResponse.TrieDataResponse rsp;
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            rsp = TrieLocalReadExecutor.executeData(cmd, cfs, controller);
        }
        assertEquals("Flushed partition deletion must suppress older memtable insert", 0, rsp.rowCount);
    }

    @Test
    public void testUpdateOnlyRowProjectionAndComplexSubSelection() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a text, b text, m map<text, int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();

        // Row has NO primary-key liveness (UPDATE-only), only unqueried column 'a' and map element m['k2'].
        execute("UPDATE %s SET a = 'a1', m['k2'] = 2 WHERE pk = 1 AND ck = 1");

        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ColumnMetadata bCol = meta.getColumn(ByteBuffer.wrap("b".getBytes()));
        ColumnMetadata mCol = meta.getColumn(ByteBuffer.wrap("m".getBytes()));

        // Projection querying only 'b' (all regular columns fetched, only 'b' queried).
        ColumnFilter bFilter = ColumnFilter.allRegularColumnsBuilder(meta, false).add(bCol).build();
        ReadCommand bCmd = SinglePartitionReadCommand.create(meta,
                                                             FBUtilities.nowInSeconds(),
                                                             bFilter,
                                                             RowFilter.none(),
                                                             DataLimits.cqlLimits(10),
                                                             dk,
                                                             new ClusteringIndexSliceFilter(Slices.ALL, false));
        TrieReadResponse.TrieDataResponse bRsp;
        try (ReadExecutionController controller = bCmd.executionController(false))
        {
            bRsp = TrieLocalReadExecutor.executeData(bCmd, cfs, controller);
        }
        assertEquals(1, bRsp.rowCount);
        int materializedRows = 0;
        try (PartitionIterator pi = TrieReadResult.single(bCmd, meta, bRsp).toPartitionIterator())
        {
            while (pi.hasNext())
            {
                try (RowIterator ri = pi.next())
                {
                    while (ri.hasNext())
                    {
                        Row r = ri.next();
                        assertNotNull(r);
                        materializedRows++;
                    }
                }
            }
        }
        assertEquals("UPDATE-only row must survive projection onto null column", 1, materializedRows);

        // Sub-selection querying only m['k1'] when only m['k2'] exists.
        ColumnFilter mFilter = ColumnFilter.allRegularColumnsBuilder(meta, false)
                                           .select(mCol, CellPath.create(UTF8Type.instance.decompose("k1")))
                                           .build();
        ReadCommand mCmd = SinglePartitionReadCommand.create(meta,
                                                             FBUtilities.nowInSeconds(),
                                                             mFilter,
                                                             RowFilter.none(),
                                                             DataLimits.cqlLimits(10),
                                                             dk,
                                                             new ClusteringIndexSliceFilter(Slices.ALL, false));
        TrieReadResponse.TrieDataResponse mRsp;
        try (ReadExecutionController controller = mCmd.executionController(false))
        {
            mRsp = TrieLocalReadExecutor.executeData(mCmd, cfs, controller);
        }
        assertEquals(1, mRsp.rowCount);
        int subSelRows = 0;
        try (PartitionIterator pi = TrieReadResult.single(mCmd, meta, mRsp).toPartitionIterator())
        {
            while (pi.hasNext())
            {
                try (RowIterator ri = pi.next())
                {
                    while (ri.hasNext())
                    {
                        ri.next();
                        subSelRows++;
                    }
                }
            }
        }
        assertEquals("UPDATE-only row must survive complex sub-selection on missing map key", 1, subSelRows);
    }

    @Test
    public void testNestedRangeAndRowDeletionBounds() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();

        // Enclosing range deletion [10..20] at ts=500 with a newer nested row deletion at ck=15 (ts=600).
        execute("DELETE FROM %s USING TIMESTAMP 500 WHERE pk = 1 AND ck >= 10 AND ck <= 20");
        execute("DELETE FROM %s USING TIMESTAMP 600 WHERE pk = 1 AND ck = 15");

        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        long now = FBUtilities.nowInSeconds();
        ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                            now,
                                                            ColumnFilter.all(meta),
                                                            RowFilter.none(),
                                                            DataLimits.cqlLimits(10),
                                                            dk,
                                                            new ClusteringIndexSliceFilter(Slices.ALL, false));
        TrieReadResponse.TrieDataResponse rsp;
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            rsp = TrieLocalReadExecutor.executeData(cmd, cfs, controller);
        }
        assertEquals(TrieSummaryMode.EXACT, rsp.summaryMode());

        ColumnMetadata vCol = meta.getColumn(ByteBuffer.wrap("v".getBytes()));
        int vIdx = TrieBackedRow.columnIdsMap(meta.regularAndStaticColumns().regulars).getValue(vCol.name);
        TrieDeletionCheckRequest req = new TrieDeletionCheckRequest(
            meta.id,
            rsp.tableSchemaVersion(),
            rsp.viewGeneration,
            rsp.truncateGeneration,
            now,
            5000,
            TrieDeletionCheckRequest.FLAG_SINGLE_PARTITION | TrieDeletionCheckRequest.FLAG_INCLUDE_REPAIR_DATA,
            Int32Type.instance.decompose(1),
            new ByteBuffer[0],
            new int[0],
            new ByteBuffer[]{ vCol.name.bytes },
            new int[]{ vIdx },
            Collections.singletonList(new TrieDeletionCheckRequest.Candidate(clusteringBytes(meta, 12), TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS, 100L)));
        TrieDeletionCheckResponse delRsp = TrieDeletionCheckExecutor.execute(req, cfs);
        assertEquals(TrieDeletionCheckResponse.Status.OK, delRsp.status);
        assertEquals(1, delRsp.results.size());
        assertEquals(TrieDeletionCheckResponse.KIND_RANGE_DELETION, delRsp.results.get(0).resultKind);
        assertNotNull(delRsp.results.get(0).rangeStartBound);
        assertNotNull(delRsp.results.get(0).rangeEndBound);
        // Bounds must be valid clustering bounds (not the nested row path ck=15).
        assertFalse(Arrays.equals(clusteringBytes(meta, 15), delRsp.results.get(0).rangeEndBound));
    }

    @Test
    public void testFullRingExcludingBoundsOnFlushedTrieTableAndSinglePassForwardScan() throws Throwable
    {
        // Full-ring ExcludingBounds(min, min) scan on a flushed TrieTable with no clustering columns.
        createTable("CREATE TABLE %s (k text PRIMARY KEY, v text)");
        ColumnFamilyStore cfs0 = getCurrentColumnFamilyStore();
        execute("UPDATE %s SET v = 'cluster' WHERE k = 'local'");
        flush();

        TableMetadata meta0 = cfs0.metadata();
        PartitionPosition minPos = meta0.partitioner.getMinimumToken().minKeyBound();
        DataRange fullRing = new DataRange(new ExcludingBounds<>(minPos, minPos),
                                           new ClusteringIndexSliceFilter(Slices.ALL, false));
        PartitionRangeReadCommand rangeCmd = PartitionRangeReadCommand.create(meta0,
                                                                              FBUtilities.nowInSeconds(),
                                                                              ColumnFilter.all(meta0),
                                                                              RowFilter.none(),
                                                                              DataLimits.cqlLimits(10),
                                                                              fullRing);
        TrieReadResponse.TrieDataResponse rangeRsp;
        try (ReadExecutionController controller = rangeCmd.executionController(false))
        {
            rangeRsp = TrieLocalReadExecutor.executeData(rangeCmd, cfs0, controller);
        }
        assertEquals(1, rangeRsp.rowCount);

        // Single-pass forward scan with static row, INSERT live rows, UPDATE-only rows, complex map, and limit.
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v text, m map<text, int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (pk, ck, s, v, m) VALUES (1, 1, 'st', 'v1', {'a': 1, 'b': 2})");
        execute("UPDATE %s SET v = 'v2', m = {'a': 3, 'c': 4} WHERE pk = 1 AND ck = 2");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 3, 'v3')");
        flush();

        TableMetadata meta = cfs.metadata();
        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ColumnMetadata vCol = meta.getColumn(ByteBuffer.wrap("v".getBytes()));
        ColumnMetadata mCol = meta.getColumn(ByteBuffer.wrap("m".getBytes()));

        ReadCommand spCmd = SinglePartitionReadCommand.create(meta,
                                                              FBUtilities.nowInSeconds(),
                                                              ColumnFilter.all(meta),
                                                              RowFilter.none(),
                                                              DataLimits.cqlLimits(2),
                                                              dk,
                                                              new ClusteringIndexSliceFilter(Slices.ALL, false));
        TrieReadResponse.TrieDataResponse spRsp;
        try (ReadExecutionController controller = spCmd.executionController(false))
        {
            spRsp = TrieLocalReadExecutor.executeData(spCmd, cfs, controller);
        }
        assertEquals(2, spRsp.rowCount);
        assertTrue(spRsp.hasMoreData());
        try (PartitionIterator pi = TrieReadResult.single(spCmd, meta, spRsp).toPartitionIterator())
        {
            assertTrue(pi.hasNext());
            try (RowIterator ri = pi.next())
            {
                assertFalse(ri.staticRow().isEmpty());
                assertTrue(ri.hasNext());
                Row r1 = ri.next();
                assertEquals(1, Int32Type.instance.compose(r1.clustering().bufferAt(0)).intValue());
                assertEquals("v1", UTF8Type.instance.compose(r1.getCell(vCol).buffer()));
                assertEquals(1, Int32Type.instance.compose(r1.getCell(mCol, CellPath.create(UTF8Type.instance.decompose("a"))).buffer()).intValue());
                assertEquals(2, Int32Type.instance.compose(r1.getCell(mCol, CellPath.create(UTF8Type.instance.decompose("b"))).buffer()).intValue());
                assertTrue(ri.hasNext());
                Row r2 = ri.next();
                assertEquals(2, Int32Type.instance.compose(r2.clustering().bufferAt(0)).intValue());
                assertEquals("v2", UTF8Type.instance.compose(r2.getCell(vCol).buffer()));
                assertEquals(3, Int32Type.instance.compose(r2.getCell(mCol, CellPath.create(UTF8Type.instance.decompose("a"))).buffer()).intValue());
                assertEquals(4, Int32Type.instance.compose(r2.getCell(mCol, CellPath.create(UTF8Type.instance.decompose("c"))).buffer()).intValue());
                assertFalse(ri.hasNext());
            }
        }

        // Collection sub-selection across consecutive rows must reset ColumnFilter.Tester per row.
        ColumnFilter subFilter = ColumnFilter.selectionBuilder()
                                             .select(mCol, CellPath.create(UTF8Type.instance.decompose("a")))
                                             .build();
        ReadCommand subCmd = SinglePartitionReadCommand.create(meta,
                                                               FBUtilities.nowInSeconds(),
                                                               subFilter,
                                                               RowFilter.none(),
                                                               DataLimits.cqlLimits(10),
                                                               dk,
                                                               new ClusteringIndexSliceFilter(Slices.ALL, false));
        TrieReadResponse.TrieDataResponse subRsp;
        try (ReadExecutionController controller = subCmd.executionController(false))
        {
            subRsp = TrieLocalReadExecutor.executeData(subCmd, cfs, controller);
        }
        try (PartitionIterator pi = TrieReadResult.single(subCmd, meta, subRsp).toPartitionIterator())
        {
            assertTrue(pi.hasNext());
            try (RowIterator ri = pi.next())
            {
                Row r1 = ri.next();
                assertEquals(1, Int32Type.instance.compose(r1.getCell(mCol, CellPath.create(UTF8Type.instance.decompose("a"))).buffer()).intValue());
                Row r2 = ri.next();
                assertNotNull(r2.getCell(mCol, CellPath.create(UTF8Type.instance.decompose("a"))));
                assertEquals(3, Int32Type.instance.compose(r2.getCell(mCol, CellPath.create(UTF8Type.instance.decompose("a"))).buffer()).intValue());
            }
        }

        // Byte-limited paging on UPDATE-only rows accounts for LivenessInfo.EMPTY.dataSize().
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfsBytes = getCurrentColumnFamilyStore();
        execute("UPDATE %s SET v = 10 WHERE pk = 1 AND ck = 1");
        execute("UPDATE %s SET v = 20 WHERE pk = 1 AND ck = 2");
        flush();

        TableMetadata metaBytes = cfsBytes.metadata();
        DecoratedKey dkBytes = metaBytes.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ReadCommand byteCmd = SinglePartitionReadCommand.create(metaBytes,
                                                                FBUtilities.nowInSeconds(),
                                                                ColumnFilter.all(metaBytes),
                                                                RowFilter.none(),
                                                                DataLimits.cqlLimits(10).withBytesLimit(32),
                                                                dkBytes,
                                                                new ClusteringIndexSliceFilter(Slices.ALL, false));
        TrieReadResponse.TrieDataResponse byteRsp;
        try (ReadExecutionController controller = byteCmd.executionController(false))
        {
            byteRsp = TrieLocalReadExecutor.executeData(byteCmd, cfsBytes, controller);
        }
        assertEquals(1, byteRsp.rowCount);
        assertTrue(byteRsp.hasMoreData());
    }

    @Test
    public void testDigestMatchesAcrossStorageLayoutsAndDigestQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, a text, b int, m map<text, int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();

        execute("INSERT INTO %s (pk, s) VALUES (1, 's1') USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (1, 1, 'a1', 1) USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, a, m) VALUES (1, 2, 'a2', {'x': 1, 'y': 2}) USING TIMESTAMP 1100 AND TTL 100000");
        execute("UPDATE %s USING TIMESTAMP 1200 SET b = 3 WHERE pk = 1 AND ck = 3");
        execute("INSERT INTO %s (pk, ck, a) VALUES (2, 1, 'p2') USING TIMESTAMP 1300");
        String[] newer = { "INSERT INTO %s (pk, ck, a, b) VALUES (1, 4, 'a4', 4) USING TIMESTAMP 5000",
                           "UPDATE %s USING TIMESTAMP 5100 SET m['z'] = 26 WHERE pk = 1 AND ck = 1",
                           "INSERT INTO %s (pk, ck, b) VALUES (3, 7, 7) USING TIMESTAMP 5200" };
        for (String query : newer)
            execute(query);

        long now = FBUtilities.nowInSeconds();
        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ColumnMetadata aCol = meta.getColumn(ByteBuffer.wrap("a".getBytes()));
        ColumnMetadata mCol = meta.getColumn(ByteBuffer.wrap("m".getBytes()));
        ColumnFilter subSelection = ColumnFilter.allRegularColumnsBuilder(meta, false)
                                                .add(aCol)
                                                .select(mCol, CellPath.create(UTF8Type.instance.decompose("z")))
                                                .build();
        ReadCommand[] commands = {
            SinglePartitionReadCommand.create(meta, now, ColumnFilter.all(meta), RowFilter.none(), DataLimits.NONE, dk,
                                              new ClusteringIndexSliceFilter(Slices.ALL, false)),
            SinglePartitionReadCommand.create(meta, now, ColumnFilter.all(meta), RowFilter.none(), DataLimits.NONE, dk,
                                              new ClusteringIndexSliceFilter(Slices.ALL, true)),
            SinglePartitionReadCommand.create(meta, now, subSelection, RowFilter.none(), DataLimits.cqlLimits(2), dk,
                                              new ClusteringIndexSliceFilter(Slices.ALL, false)),
            PartitionRangeReadCommand.create(meta, now, ColumnFilter.all(meta), RowFilter.none(), DataLimits.NONE,
                                             DataRange.allData(meta.partitioner)),
            PartitionRangeReadCommand.create(meta, now, ColumnFilter.all(meta), RowFilter.none(), DataLimits.cqlLimits(3),
                                             DataRange.allData(meta.partitioner))
        };

        // All in the memtable.
        HashValue128[] expected = new HashValue128[commands.length];
        for (int i = 0; i < commands.length; i++)
            expected[i] = checkedDigest(commands[i], cfs);

        // One sstable.
        flush();
        assertDigests(commands, cfs, expected);

        // The same sstable and the newer writes again in the memtable.
        for (String query : newer)
            execute(query);
        assertDigests(commands, cfs, expected);

        // Two sstables with different minimum timestamps.
        flush();
        assertEquals(2, cfs.getLiveSSTables().size());
        assertDigests(commands, cfs, expected);
    }

    @Test
    public void testDigestIndependentOfLiveEncodingStats() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a text, m map<text, int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();

        execute("INSERT INTO %s (pk, ck, a) VALUES (1, 1, 'a1') USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, a, m) VALUES (1, 2, 'a2', {'x': 1}) USING TIMESTAMP 2000 AND TTL 100000");

        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                            FBUtilities.nowInSeconds(),
                                                            ColumnFilter.all(meta),
                                                            RowFilter.none(),
                                                            DataLimits.NONE,
                                                            dk,
                                                            new ClusteringIndexSliceFilter(Slices.ALL, false));
        TrieReadResponse.TrieDataResponse rsp;
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            rsp = TrieLocalReadExecutor.executeData(cmd, cfs, controller);
        }

        // The same live entries encoded against other stats.
        EncodingStats otherStats = new EncodingStats(1, 1, 0);
        OnDiskTrie<Object> live = OnDiskTrie.open(rsp.liveTrieBuffer(),
                                                  new TrieTableSerDe.ContentSerDe(new SerializationHeader(false, meta, meta.regularAndStaticColumns(), rsp.liveEncodingStats)),
                                                  TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                  false,
                                                  rsp.liveTrieRootPos);
        byte[] otherBytes;
        long otherRoot;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SerializationHeader otherHeader = new SerializationHeader(false, meta, meta.regularAndStaticColumns(), otherStats);
            otherRoot = OnDiskTrieWriter.write(live, false, new TrieTableSerDe.ContentSerDe(otherHeader), out);
            otherBytes = out.toByteArray();
        }
        assertFalse(Arrays.equals(rsp.liveTrieBytesCopy(), otherBytes));

        TrieReadResponse.TrieDataResponse other = rsp.toBuilder().liveEncodingStats(otherStats).liveTrie(otherBytes, otherRoot).build();
        assertEquals(rsp.digest(), other.digest());
    }

    @Test
    public void testForwardReadMatchesReversedRead() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, a text, b int, m map<text, int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();

        execute("INSERT INTO %s (pk, s) VALUES (1, 's1') USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (1, 1, 'a1', 1) USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, a, m) VALUES (1, 2, 'a2', {'x': 1, 'y': 2}) USING TIMESTAMP 1100 AND TTL 100000");
        execute("UPDATE %s USING TIMESTAMP 1200 SET b = 3 WHERE pk = 1 AND ck = 3");
        execute("UPDATE %s USING TIMESTAMP 1200 SET m['q'] = 9 WHERE pk = 1 AND ck = 4");
        execute("INSERT INTO %s (pk, ck, a) VALUES (1, 5, 'gone') USING TIMESTAMP 1300 AND TTL 1");
        execute("UPDATE %s USING TIMESTAMP 1400 SET a = 'expiring', b = 6 WHERE pk = 1 AND ck = 6");
        execute("UPDATE %s USING TTL 1 AND TIMESTAMP 1500 SET a = 'gone' WHERE pk = 1 AND ck = 6");
        execute("DELETE b FROM %s USING TIMESTAMP 1600 WHERE pk = 1 AND ck = 1");
        flush();
        execute("UPDATE %s USING TIMESTAMP 2000 SET a = 'mem' WHERE pk = 1 AND ck = 7");
        execute("DELETE m['y'] FROM %s USING TIMESTAMP 2100 WHERE pk = 1 AND ck = 2");

        long later = FBUtilities.nowInSeconds() + 10;
        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ColumnMetadata aCol = meta.getColumn(ByteBuffer.wrap("a".getBytes()));
        ColumnMetadata mCol = meta.getColumn(ByteBuffer.wrap("m".getBytes()));
        ColumnFilter[] filters = { ColumnFilter.all(meta),
                                   ColumnFilter.allRegularColumnsBuilder(meta, false)
                                               .add(aCol)
                                               .select(mCol, CellPath.create(UTF8Type.instance.decompose("x")))
                                               .build() };
        for (ColumnFilter filter : filters)
        {
            List<String> forward = readRows(SinglePartitionReadCommand.create(meta, later, filter, RowFilter.none(), DataLimits.NONE, dk,
                                                                              new ClusteringIndexSliceFilter(Slices.ALL, false)), cfs);
            List<String> reversed = readRows(SinglePartitionReadCommand.create(meta, later, filter, RowFilter.none(), DataLimits.NONE, dk,
                                                                               new ClusteringIndexSliceFilter(Slices.ALL, true)), cfs);
            Collections.reverse(reversed.subList(1, reversed.size()));
            assertEquals(reversed, forward);

            List<String> limited = readRows(SinglePartitionReadCommand.create(meta, later, filter, RowFilter.none(), DataLimits.cqlLimits(3), dk,
                                                                              new ClusteringIndexSliceFilter(Slices.ALL, false)), cfs);
            assertEquals(forward.subList(0, 4), limited);

            List<String> range = readRows(PartitionRangeReadCommand.create(meta, later, filter, RowFilter.none(), DataLimits.NONE,
                                                                           DataRange.allData(meta.partitioner)), cfs);
            assertEquals(forward, range);
        }
    }

    @Test
    public void testTimestampBelowThatOfTheMemtable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();

        // The memtable's minimum timestamp ignores a write at exactly TIMESTAMP_EPOCH, and the later row comes first.
        long epoch = EncodingStats.TIMESTAMP_EPOCH;
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 2) USING TIMESTAMP ?", epoch);
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 1) USING TIMESTAMP ?", epoch + 10);

        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                            FBUtilities.nowInSeconds(),
                                                            ColumnFilter.all(meta),
                                                            RowFilter.none(),
                                                            DataLimits.NONE,
                                                            dk,
                                                            new ClusteringIndexSliceFilter(Slices.ALL, false));
        TrieReadResponse.TrieDataResponse rsp;
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            rsp = TrieLocalReadExecutor.executeData(cmd, cfs, controller);
        }
        ColumnMetadata vCol = meta.getColumn(ByteBuffer.wrap("v".getBytes()));
        long[] expectedTimestamps = { epoch + 10, epoch };
        int rowIndex = 0;
        try (PartitionIterator pi = TrieReadResult.single(cmd, meta, rsp).toPartitionIterator();
             RowIterator ri = pi.next())
        {
            while (ri.hasNext())
            {
                Row row = ri.next();
                assertEquals(expectedTimestamps[rowIndex], row.primaryKeyLivenessInfo().timestamp());
                assertEquals(expectedTimestamps[rowIndex], row.getCell(vCol).timestamp());
                assertEquals(rowIndex + 1, Int32Type.instance.compose(row.getCell(vCol).buffer()).intValue());
                rowIndex++;
            }
        }
        assertEquals(2, rowIndex);
        checkedDigest(cmd, cfs);
    }

    @Test
    public void testReadsOfOneSstableMatchMemtable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, s text static, sm map<text, int> static, a text, b int, m map<text, int>, l list<int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        long timestamp = 1000;
        for (int ck = 0; ck < 300; ck++)
            execute("INSERT INTO %s (pk, ck, s, a, m) VALUES (1, ?, 'static', ?, {'x': 1, 'y': 2}) USING TIMESTAMP ?", "row" + ck, "value" + ck, ++timestamp);
        execute("UPDATE %s USING TIMESTAMP 5000 SET sm['k'] = 7 WHERE pk = 2");
        execute("INSERT INTO %s (pk, ck, l) VALUES (3, 'only', [1, 2, 3]) USING TIMESTAMP 5001");
        for (int ck = 0; ck < 50; ck++)
            execute("INSERT INTO %s (pk, ck, s, a, b) VALUES (4, ?, 'expiring', ?, ?) USING TIMESTAMP 5002 AND TTL ?", "row" + ck, "a" + ck, ck, 10000 + ck % 5 * 1000);
        execute("INSERT INTO %s (pk, ck, a) VALUES (5, 'deleted', 'a') USING TIMESTAMP 5003");
        execute("DELETE FROM %s USING TIMESTAMP 5004 WHERE pk = 5 AND ck = 'deleted'");
        execute("INSERT INTO %s (pk, ck, a) VALUES (5, 'live', 'a') USING TIMESTAMP 5005");
        execute("UPDATE %s USING TIMESTAMP 5006 SET a = 'updated' WHERE pk = 6 AND ck = 'without liveness'");

        TableMetadata meta = cfs.metadata();
        ColumnFilter all = ColumnFilter.all(meta);
        ColumnFilter withoutStatics = ColumnFilter.selection(new RegularAndStaticColumns(Columns.NONE, meta.regularColumns()));
        ColumnFilter oneColumn = ColumnFilter.selection(meta, RegularAndStaticColumns.of(meta.getColumn(ByteBufferUtil.bytes("a"))), true);
        ClusteringIndexFilter wholePartition = new ClusteringIndexSliceFilter(Slices.ALL, false);
        ClusteringIndexFilter slices = new ClusteringIndexSliceFilter(slices(meta, "row10", "row15", "row2", "row21", "row290", "z"), false);
        ClusteringIndexFilter names = new ClusteringIndexNamesFilter(FBUtilities.singleton(clustering("row20"), meta.comparator), false);
        long now = FBUtilities.nowInSeconds();
        List<ReadCommand> commands = new ArrayList<>();
        for (long nowInSec : new long[]{ now, now + 12500, now + 100000 })
        {
            for (DataLimits limits : new DataLimits[]{ DataLimits.NONE,
                                                       DataLimits.cqlLimits(1),
                                                       DataLimits.cqlLimits(5),
                                                       DataLimits.cqlLimits(300),
                                                       DataLimits.cqlLimits(301),
                                                       DataLimits.cqlLimits(DataLimits.NO_LIMIT, 5),
                                                       DataLimits.cqlLimits(DataLimits.NO_LIMIT, 300) })
            {
                addCommands(commands, meta, nowInSec, all, limits, wholePartition);
                addCommands(commands, meta, nowInSec, all, limits, slices);
            }
            for (ColumnFilter columns : new ColumnFilter[]{ all, withoutStatics, oneColumn })
                for (ClusteringIndexFilter filter : new ClusteringIndexFilter[]{ wholePartition, slices, names })
                    addCommands(commands, meta, nowInSec, columns, DataLimits.cqlLimits(40), filter);
        }

        List<List<String>> expected = readAll(commands, cfs);
        flush();
        assertEquals(expected, readAll(commands, cfs));
        // Rewritten row by row, then together with a partition from another sstable.
        assertEquals(CompactionManager.AllSSTableOpStatus.SUCCESSFUL, cfs.scrub(true, IScrubber.options().build(), 1));
        assertEquals(expected, readAll(commands, cfs));
        // Other sstables with other timestamps, first with a partition that the reads see and that is not in the first
        // sstable, then with the same data again.
        execute("INSERT INTO %s (pk, ck, s, a) VALUES (7, 'other', 'static', 'a') USING TIMESTAMP 1");
        expected = readAll(commands, cfs);
        flush();
        assertEquals(expected, readAll(commands, cfs));
        execute("UPDATE %s USING TIMESTAMP 5006 SET a = 'updated' WHERE pk = 6 AND ck = 'without liveness'");
        execute("INSERT INTO %s (pk, ck, a) VALUES (5, 'live', 'a') USING TIMESTAMP 5005");
        flush();
        assertEquals(3, cfs.getLiveSSTables().size());
        assertEquals(expected, readAll(commands, cfs));
        compact();
        assertEquals(1, cfs.getLiveSSTables().size());
        assertEquals(expected, readAll(commands, cfs));
    }

    @Test
    public void testReadsOfSeveralSourcesMatchCompactedSstable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, s text static, sm map<text, int> static, a text, b int, m map<text, int>, l list<int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        Random random = new Random(20261222);
        List<ReadCommand> commands = new ArrayList<>();
        long now = FBUtilities.nowInSeconds();
        for (long nowInSec : new long[]{ now, now + 20000 })
            for (DataLimits limits : new DataLimits[]{ DataLimits.NONE, DataLimits.cqlLimits(3), DataLimits.cqlLimits(DataLimits.NO_LIMIT, 2) })
                for (ClusteringIndexFilter filter : new ClusteringIndexFilter[]{ new ClusteringIndexSliceFilter(Slices.ALL, false),
                                                                                 new ClusteringIndexSliceFilter(slices(meta, "row2", "row4", "row6", "row8"), false),
                                                                                 new ClusteringIndexSliceFilter(Slices.ALL, true),
                                                                                 new ClusteringIndexNamesFilter(FBUtilities.singleton(clustering("row5"), meta.comparator), false) })
                    addCommands(commands, meta, nowInSec, ColumnFilter.all(meta), limits, filter);
        ColumnFilter oneElement = ColumnFilter.allRegularColumnsBuilder(meta, false)
                                              .add(meta.getColumn(ByteBufferUtil.bytes("a")))
                                              .select(meta.getColumn(ByteBufferUtil.bytes("m")), CellPath.create(UTF8Type.instance.decompose("k1")))
                                              .build();
        addCommands(commands, meta, now, oneElement, DataLimits.NONE, new ClusteringIndexSliceFilter(Slices.ALL, false));

        long timestamp = 1000;
        for (int round = 0; round < 5; round++)
        {
            for (int source = 0; source < 4; source++)
            {
                if (source > 0)
                    flush();
                for (int i = 0; i < 40; i++)
                    writeAtRandom(random, ++timestamp);
            }
            List<List<String>> expected = readAll(commands, cfs);
            flush();
            assertEquals(expected, readAll(commands, cfs));
            compact();
            assertEquals(1, cfs.getLiveSSTables().size());
            assertEquals(expected, readAll(commands, cfs));
        }
    }

    /// Compaction drops the tombstone of a cell that has a newer value, also if that has expired.
    @Test
    public void testReadsOfReplacedStaticCellMatchCompactedSstable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, s text static, sm map<text, int> static, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        for (int pk = 1; pk <= 6; pk++)
        {
            execute("INSERT INTO %s (pk, ck) VALUES (?, 'row1') USING TIMESTAMP 1000", pk);
            execute("INSERT INTO %s (pk, ck) VALUES (?, 'row2') USING TIMESTAMP 1000", pk);
        }
        flush();
        for (int pk = 1; pk <= 6; pk++)
            execute("DELETE s, sm['k'] FROM %s USING TIMESTAMP 2000 WHERE pk = ?", pk);
        flush();
        compact();
        for (int pk = 1; pk <= 6; pk++)
            execute("UPDATE %s USING TIMESTAMP 3000 AND TTL ? SET s = 's', sm['k'] = 1 WHERE pk = ?", pk % 2 * 10000, pk);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        List<ReadCommand> commands = new ArrayList<>();
        long now = FBUtilities.nowInSeconds();
        for (long nowInSec : new long[]{ now, now + 20000 })
            addCommands(commands, meta, nowInSec, ColumnFilter.all(meta), DataLimits.cqlLimits(1), new ClusteringIndexSliceFilter(slices(meta, "row1", "row2"), false));
        List<List<String>> expected = readAll(commands, cfs);
        flush();
        assertEquals(expected, readAll(commands, cfs));
        compact();
        assertEquals(1, cfs.getLiveSSTables().size());
        assertEquals(expected, readAll(commands, cfs));
    }

    /// Of different lengths, and with bytes that can be taken for the index of a column.
    private static final String[] CLUSTERINGS = { "row0", "row0\1\1\1\1", "row1", "row1\1\0\1\0\1" };

    @Test
    public void testReadsOfRowsMatchCompactedSstable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, s int static, a int, b int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        TableMetadata meta = getCurrentColumnFamilyStore().metadata();
        checkReadsOfRowsMatchCompactedSstable(this::writeSimpleColumnsAtRandom,
                                              ColumnFilter.all(meta),
                                              ColumnFilter.selection(new RegularAndStaticColumns(Columns.NONE, meta.regularColumns())),
                                              ColumnFilter.selection(meta, RegularAndStaticColumns.of(meta.getColumn(ByteBufferUtil.bytes("a"))), true));
    }

    @Test
    public void testReadsOfCollectionsMatchCompactedSstable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, s map<int, int> static, a int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        TableMetadata meta = getCurrentColumnFamilyStore().metadata();
        ColumnMetadata map = meta.getColumn(ByteBufferUtil.bytes("m"));
        checkReadsOfRowsMatchCompactedSstable(this::writeCollectionsAtRandom,
                                              ColumnFilter.all(meta),
                                              ColumnFilter.selection(new RegularAndStaticColumns(Columns.NONE, meta.regularColumns())),
                                              ColumnFilter.selection(meta, RegularAndStaticColumns.of(map), true),
                                              ColumnFilter.selectionBuilder().select(map, CellPath.create(ByteBufferUtil.bytes(1))).build());
    }

    @Test
    public void testReadsOfElementsMatchCompactedSstable() throws Throwable
    {
        checkReadsOfElementsMatchCompactedSstable();
    }

    @Test
    public void testReadsOfElementsThatAreNotPackedMatchCompactedSstable() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, 0))
        {
            checkReadsOfElementsMatchCompactedSstable();
        }
    }

    private void checkReadsOfElementsMatchCompactedSstable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, s map<int, int> static, a int, c set<int>, m map<int, int>, z int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        TableMetadata meta = getCurrentColumnFamilyStore().metadata();
        ColumnMetadata a = meta.getColumn(ByteBufferUtil.bytes("a"));
        ColumnMetadata z = meta.getColumn(ByteBufferUtil.bytes("z"));
        ColumnMetadata s = meta.getColumn(ByteBufferUtil.bytes("s"));
        ColumnMetadata m = meta.getColumn(ByteBufferUtil.bytes("m"));
        checkReadsOfRowsMatchCompactedSstable(this::writeMoreColumnsAtRandom,
                                              ColumnFilter.allRegularColumnsBuilder(meta, false).select(m, elementPath(1)).build(),
                                              ColumnFilter.allRegularColumnsBuilder(meta, true).select(m, elementPath(0)).add(a).build(),
                                              ColumnFilter.allRegularColumnsBuilder(meta, false).select(m, elementPath(0)).slice(m, elementPath(2), elementPath(6)).select(m, elementPath(7)).add(z).build(),
                                              ColumnFilter.allRegularColumnsBuilder(meta, false).slice(m, CellPath.BOTTOM, elementPath(0)).slice(m, elementPath(2), CellPath.TOP).build(),
                                              ColumnFilter.allRegularColumnsBuilder(meta, false).slice(m, elementPath(6), elementPath(1)).select(s, elementPath(1)).build(),
                                              ColumnFilter.allRegularColumnsBuilder(meta, true).add(z).build());
    }

    private static CellPath elementPath(int key)
    {
        return CellPath.create(ByteBufferUtil.bytes(key));
    }

    private interface RandomWriter
    {
        void write(Random random, long timestamp) throws Throwable;
    }

    private void checkReadsOfRowsMatchCompactedSstable(RandomWriter writer, ColumnFilter... columnFilters) throws Throwable
    {
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        List<ClusteringIndexFilter> filters = new ArrayList<>();
        for (String ck : CLUSTERINGS)
            filters.add(rowsFilter(meta, false, ck));
        filters.add(rowsFilter(meta, false, CLUSTERINGS[0], CLUSTERINGS[2]));
        filters.add(rowsFilter(meta, false, CLUSTERINGS));
        filters.add(rowsFilter(meta, true, CLUSTERINGS[1], CLUSTERINGS[2], CLUSTERINGS[3]));
        List<ReadCommand> commands = new ArrayList<>();
        long now = FBUtilities.nowInSeconds();
        for (long nowInSec : new long[]{ now, now + 20000 })
            for (ColumnFilter columns : columnFilters)
                for (int pk = 0; pk < 3; pk++)
                    for (ClusteringIndexFilter filter : filters)
                        commands.add(SinglePartitionReadCommand.create(meta, nowInSec, columns, RowFilter.none(), DataLimits.NONE,
                                                                       meta.partitioner.decorateKey(Int32Type.instance.decompose(pk)), filter));
        List<ReadCommand> withSlices = new ArrayList<>(commands);
        ClusteringComparator comparator = meta.comparator;
        Slice slice = Slice.make(ClusteringBound.inclusiveStartOf(comparator.make(CLUSTERINGS[1])), ClusteringBound.exclusiveEndOf(comparator.make(CLUSTERINGS[3])));
        for (ColumnFilter columns : columnFilters)
            for (int pk = 0; pk < 3; pk++)
                for (Slices slices : new Slices[]{ Slices.ALL, Slices.with(comparator, slice) })
                    for (DataLimits limits : new DataLimits[]{ DataLimits.NONE, DataLimits.cqlLimits(2) })
                        withSlices.add(SinglePartitionReadCommand.create(meta, now, columns, RowFilter.none(), limits,
                                                                         meta.partitioner.decorateKey(Int32Type.instance.decompose(pk)),
                                                                         new ClusteringIndexSliceFilter(slices, false)));

        Random random = new Random(20261223);
        long timestamp = 1000;
        for (int round = 0; round < 8; round++)
        {
            for (int source = 0; source < 5; source++)
            {
                if (source > 0)
                    flush();
                for (int i = 0; i < 8; i++)
                    writer.write(random, ++timestamp);
            }
            List<List<String>> expected = readAll(commands, cfs);
            List<List<String>> expectedProjected = readAll(commands, cfs, ResponseUse.COMPARED);
            List<List<String>> expectedRows = readQueriedData(withSlices, cfs, ResponseUse.MERGED);
            checkQueriedData(expectedRows, withSlices, cfs);
            flush();
            assertEquals(expected, readAll(commands, cfs));
            assertEquals(expectedProjected, readAll(commands, cfs, ResponseUse.COMPARED));
            checkQueriedData(expectedRows, withSlices, cfs);
            compact();
            assertEquals(1, cfs.getLiveSSTables().size());
            assertEquals(expected, readAll(commands, cfs));
            assertEquals(expectedProjected, readAll(commands, cfs, ResponseUse.COMPARED));
            checkQueriedData(expectedRows, withSlices, cfs);
        }
    }

    private static void checkQueriedData(List<List<String>> expected, List<ReadCommand> commands, ColumnFamilyStore cfs)
    {
        assertEquals(expected, readQueriedData(commands, cfs, ResponseUse.SINGLE));
        assertEquals(expected, readQueriedData(commands, cfs, ResponseUse.COMPARED));
        int budget = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
        try
        {
            // Too few to list the deletions of a partition before its rows are merged
            DatabaseDescriptor.setTrieReadExactTombstoneBudget(1);
            for (ResponseUse use : EnumSet.complementOf(EnumSet.of(ResponseUse.COUNT)))
                assertEquals(expected, readQueriedData(commands, cfs, use));
        }
        finally
        {
            DatabaseDescriptor.setTrieReadExactTombstoneBudget(budget);
        }
    }

    /// The rows that the client gets.
    private static List<List<String>> readQueriedData(List<ReadCommand> commands, ColumnFamilyStore cfs, ResponseUse use)
    {
        List<List<String>> results = new ArrayList<>();
        for (ReadCommand cmd : commands)
        {
            TrieReadResponse.TrieDataResponse rsp = read(cmd, cfs, use);
            List<String> rows = new ArrayList<>();
            try (PartitionIterator pi = TrieReadResult.single(cmd, cfs.metadata(), rsp).toPartitionIterator())
            {
                while (pi.hasNext())
                {
                    try (RowIterator ri = pi.next())
                    {
                        while (ri.hasNext())
                        {
                            Row row = ri.next();
                            rows.add(row.clustering().toString(cfs.metadata()) + ' ' + queriedCells(ri.staticRow(), cmd.columnFilter())
                                     + ' ' + queriedCells(row, cmd.columnFilter()));
                        }
                    }
                }
            }
            results.add(rows);
        }
        return results;
    }

    private static TrieReadResponse.TrieDataResponse read(ReadCommand cmd, ColumnFamilyStore cfs, ResponseUse use)
    {
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            if (use == ResponseUse.MERGED)
                return TrieLocalReadExecutor.executeData(cmd, cfs, controller);
            return (TrieReadResponse.TrieDataResponse) execute(cmd, cfs, controller, use);
        }
    }

    private static TrieReadResponse execute(ReadCommand cmd, ColumnFamilyStore cfs, ReadExecutionController controller, ResponseUse use)
    {
        return TrieLocalReadExecutor.execute(cmd, cfs, controller, use, TrieReadMergeResolver.tableSchemaVersion(cmd.metadata()));
    }

    private static HashValue128 projectedDigest(ReadCommand cmd, ColumnFamilyStore cfs)
    {
        ReadCommand digestCmd = cmd.copyAsDigestQuery(ReplicaUtils.full(FBUtilities.getBroadcastAddressAndPort()));
        try (ReadExecutionController controller = digestCmd.executionController(false))
        {
            TrieReadResponse response = execute(digestCmd, cfs, controller, ResponseUse.COMPARED);
            assertTrue(response.isDigestResponse());
            return response.digest();
        }
    }

    @Test
    public void testWhatProjectedResponsesTellApart() throws Throwable
    {
        for (int packedSize : new int[]{ 16384, 0 })
        {
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.TRIE_SSTABLE_MAX_PACKED_CELLS_SIZE, packedSize))
            {
                createTable("CREATE TABLE %s (pk int, ck int, m map<int, int>, o map<int, int>, s map<int, int> static, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
                disableCompaction();
                checkWhatProjectedResponsesTellApart();
            }
        }
    }

    private void checkWhatProjectedResponsesTellApart() throws Throwable
    {
        TableMetadata meta = getCurrentColumnFamilyStore().metadata();
        ColumnFilter element = elementFilter(meta);
        String live = "INSERT INTO %s (pk, ck) VALUES (?, 0) USING TIMESTAMP 10";
        String expiring = "INSERT INTO %s (pk, ck) VALUES (?, 0) USING TIMESTAMP 10 AND TTL 10000";
        String queried = "UPDATE %s USING TIMESTAMP 10 SET m[1] = 1 WHERE pk = ? AND ck = 0";
        String other = "UPDATE %s USING TIMESTAMP 12 SET o[1] = 1 WHERE pk = ? AND ck = 0";
        String another = "UPDATE %s USING TIMESTAMP 12 SET o[2] = 1 WHERE pk = ? AND ck = 0";
        String sameCollection = "UPDATE %s USING TIMESTAMP 12 SET m[2] = 1 WHERE pk = ? AND ck = 0";
        String deleteRow = "DELETE FROM %s USING TIMESTAMP 11 WHERE pk = ? AND ck = 0";
        String deleteOther = "DELETE o[1] FROM %s USING TIMESTAMP 13 WHERE pk = ? AND ck = 0";
        String deleteOtherCollection = "DELETE o FROM %s USING TIMESTAMP 13 WHERE pk = ? AND ck = 0";

        // Rows with a liveness, in replicas that differ in what is not queried
        checkProjectedDigests(true, List.of(live, queried, other, sameCollection), List.of(live, queried));
        checkProjectedDigests(true, List.of(live, queried, other, deleteOther), List.of(live, queried));
        checkProjectedDigests(true, List.of(live, deleteOtherCollection), List.of(live));
        checkProjectedDigests(true, List.of(expiring, other), List.of(expiring));

        // or in what is
        checkProjectedDigests(false, List.of(live, queried), List.of(live));
        checkProjectedDigests(false, List.of(live, "DELETE m[1] FROM %s USING TIMESTAMP 9 WHERE pk = ? AND ck = 0"), List.of(live));
        checkProjectedDigests(false, List.of(live, "DELETE m FROM %s USING TIMESTAMP 9 WHERE pk = ? AND ck = 0"), List.of(live));
        checkProjectedDigests(false, List.of(live, "DELETE FROM %s USING TIMESTAMP 9 WHERE pk = ? AND ck = 0"), List.of(live));
        checkProjectedDigests(false, List.of(live, "DELETE FROM %s USING TIMESTAMP 9 WHERE pk = ? AND ck >= 0"), List.of(live));
        checkProjectedDigests(false, List.of(live, "DELETE FROM %s USING TIMESTAMP 9 WHERE pk = ?"), List.of(live));
        checkProjectedDigests(false, List.of(live), List.of(expiring));

        // Only one replica has the deletion of the row, or both have it and only one has a newer cell.
        checkProjectedDigests(false, List.of(live, other), List.of(live, deleteRow));
        checkProjectedDigests(false, List.of(live, deleteRow, other), List.of(live, deleteRow));
        checkProjectedDigests(false, List.of(live, deleteRow, other), List.of(live, other));
        checkProjectedDigests(false, List.of("INSERT INTO %s (pk, ck) VALUES (?, 0) USING TIMESTAMP 11 AND TTL 10000", deleteRow, other),
                              List.of("INSERT INTO %s (pk, ck) VALUES (?, 0) USING TIMESTAMP 11 AND TTL 10000", deleteRow));

        // Rows without a liveness are there for their first live cell.
        checkProjectedDigests(false, List.of(other), List.of(another));
        checkProjectedDigests(false, List.of(other), List.of());
        checkProjectedDigests(true, List.of(other, another), List.of(other));
        checkProjectedDigests(true, List.of(deleteOther, another), List.of(another));
        checkProjectedDigests(true, List.of(deleteOther, sameCollection), List.of(sameCollection));

        // Read repair does not send the deletions of what is not queried.
        checkProjectedDigests(true, List.of(deleteOther), List.of());
        checkProjectedDigests(true, List.of(deleteOtherCollection), List.of());
        checkProjectedDigests(false, List.of("DELETE m[1] FROM %s USING TIMESTAMP 9 WHERE pk = ? AND ck = 0"), List.of());
        checkProjectedDigests(false, List.of(deleteRow), List.of());

        // The static row
        String otherStatic = "UPDATE %s USING TIMESTAMP 10 SET s[1] = 1 WHERE pk = ?";
        checkProjectedDigests(true, List.of(otherStatic, "UPDATE %s USING TIMESTAMP 10 SET s[2] = 1 WHERE pk = ?"), List.of(otherStatic));
        checkProjectedDigests(false, List.of(otherStatic), List.of("UPDATE %s USING TIMESTAMP 10 SET s[2] = 1 WHERE pk = ?"));
        checkProjectedDigests(false, List.of("DELETE s[3] FROM %s USING TIMESTAMP 10 WHERE pk = ?"), List.of());

        // Once the liveness has expired
        checkProjectedDigests(element, 20000, false, List.of(expiring, other), List.of(expiring));
        checkProjectedDigests(element, 20000, true, List.of(expiring, other, another), List.of(expiring, other));
        checkProjectedDigests(element, 20000, false, List.of(expiring, other), List.of(other));

        // One replica has all that is queried since after a deletion. The other has something older that is not queried.
        ColumnFilter column = ColumnFilter.selection(meta, RegularAndStaticColumns.of(meta.getColumn(ByteBufferUtil.bytes("v"))), false);
        String newer = "INSERT INTO %s (pk, ck, v) VALUES (?, 0, 1) USING TIMESTAMP 12";
        String older = "UPDATE %s USING TIMESTAMP 10 SET o[1] = 1 WHERE pk = ? AND ck = 0";
        for (String deletion : List.of(deleteRow,
                                       "DELETE FROM %s USING TIMESTAMP 11 WHERE pk = ? AND ck >= 0 AND ck < 5",
                                       "DELETE FROM %s USING TIMESTAMP 11 WHERE pk = ?"))
        {
            checkProjectedDigests(column, 0, false, List.of(newer, deletion), List.of(newer, older));
            checkProjectedDigests(column, 0, true, List.of(newer, deletion, older), List.of(newer, deletion));
        }
    }

    /// The next partition that no check has written to.
    private int nextPartition;

    private void checkProjectedDigests(boolean areEqual, List<String> writesOfOne, List<String> writesOfOther) throws Throwable
    {
        checkProjectedDigests(elementFilter(getCurrentColumnFamilyStore().metadata()), 0, areEqual, writesOfOne, writesOfOther);
    }

    /// Selects `m[1]` and `s[3]`.
    private static ColumnFilter elementFilter(TableMetadata meta)
    {
        ColumnMetadata m = meta.getColumn(ByteBufferUtil.bytes("m"));
        ColumnMetadata s = meta.getColumn(ByteBufferUtil.bytes("s"));
        return ColumnFilter.allRegularColumnsBuilder(meta, true).select(m, elementPath(1)).select(s, elementPath(3)).build();
    }

    /// Whether reads with the given filter have the same projected digest in partitions with the given writes.
    private void checkProjectedDigests(ColumnFilter columns, int secondsLater, boolean areEqual, List<String> writesOfOne, List<String> writesOfOther) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        long nowInSec = FBUtilities.nowInSeconds();
        int first = nextPartition;
        nextPartition += 2;
        for (String write : writesOfOne)
            QueryProcessor.executeInternalWithNowInSec(formatQuery(write), nowInSec, first);
        for (String write : writesOfOther)
            QueryProcessor.executeInternalWithNowInSec(formatQuery(write), nowInSec, first + 1);
        NavigableSet<Clustering<?>> row = FBUtilities.singleton(Clustering.make(ByteBufferUtil.bytes(0)), meta.comparator);
        for (boolean isFlushed : new boolean[]{ false, true })
        {
            if (isFlushed)
                flush();
            for (ClusteringIndexFilter filter : List.of(new ClusteringIndexNamesFilter(row, false),
                                                        new ClusteringIndexSliceFilter(Slices.ALL, false),
                                                        new ClusteringIndexSliceFilter(Slices.ALL, true)))
            {
                HashValue128[] digests = new HashValue128[2];
                for (int pk = 0; pk < 2; pk++)
                    digests[pk] = projectedDigest(SinglePartitionReadCommand.create(meta, nowInSec + secondsLater, columns, RowFilter.none(), DataLimits.NONE,
                                                                                    meta.partitioner.decorateKey(ByteBufferUtil.bytes(first + pk)), filter), cfs);
                assertEquals(writesOfOne + " and " + writesOfOther + " with " + filter.toString(meta), areEqual, digests[0].equals(digests[1]));
            }
        }
    }

    @Test
    public void testEqualProjectedResponsesHaveWhatMergedReplicasHave() throws Throwable
    {
        checkEqualProjectedResponsesHaveWhatMergedReplicasHave();
    }

    @Test
    public void testEqualProjectedResponsesWithSummarizedDeletionsHaveWhatMergedReplicasHave() throws Throwable
    {
        int budget = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
        DatabaseDescriptor.setTrieReadExactTombstoneBudget(1);
        try
        {
            checkEqualProjectedResponsesHaveWhatMergedReplicasHave();
        }
        finally
        {
            DatabaseDescriptor.setTrieReadExactTombstoneBudget(budget);
        }
    }

    private void checkEqualProjectedResponsesHaveWhatMergedReplicasHave() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, s map<int, int> static, a int, c set<int>, m map<int, int>, z int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        ColumnMetadata m = meta.getColumn(ByteBufferUtil.bytes("m"));
        ColumnFilter[] columnFilters = { ColumnFilter.allRegularColumnsBuilder(meta, false).select(m, elementPath(1)).build(),
                                         ColumnFilter.allRegularColumnsBuilder(meta, false).slice(m, elementPath(1), CellPath.TOP).select(meta.getColumn(ByteBufferUtil.bytes("s")), elementPath(1)).build(),
                                         ColumnFilter.allRegularColumnsBuilder(meta, true).add(meta.getColumn(ByteBufferUtil.bytes("a"))).build() };
        ClusteringIndexFilter[] filters = { rowsFilter(meta, false, CLUSTERINGS[0]), rowsFilter(meta, false, CLUSTERINGS),
                                            new ClusteringIndexSliceFilter(Slices.ALL, false), new ClusteringIndexSliceFilter(Slices.ALL, true) };
        long now = FBUtilities.nowInSeconds();
        Random random = new Random(20261224);
        int equal = 0;
        int equalOnlyIfProjected = 0;
        int different = 0;
        for (int round = 0; round < 50; round++)
        {
            // Partitions 0 and 1 are those of two replicas, and 2 has all that they have.
            for (int write = 1 + random.nextInt(4); write > 0; write--)
            {
                boolean[] isWritten = { random.nextInt(5) > 0, random.nextInt(5) > 0, true };
                if (!isWritten[0] && !isWritten[1])
                    continue;
                long seed = random.nextLong();
                long timestamp = 10 + random.nextInt(6);
                for (int pk = 0; pk < 3; pk++)
                {
                    if (isWritten[pk])
                        writeMoreColumnsAtRandom(new Random(seed), 3 * round + pk, timestamp);
                }
                if (random.nextInt(50) == 0)
                    flush();
            }

            for (long nowInSec : new long[]{ now, now + 20000 })
                for (ColumnFilter columns : columnFilters)
                    for (ClusteringIndexFilter filter : filters)
                        for (DataLimits limits : new DataLimits[]{ DataLimits.NONE, DataLimits.cqlLimits(1) })
                        {
                            List<ReadCommand> commands = new ArrayList<>();
                            for (int pk = 0; pk < 3; pk++)
                                commands.add(SinglePartitionReadCommand.create(meta, nowInSec, columns, RowFilter.none(), limits,
                                                                               meta.partitioner.decorateKey(ByteBufferUtil.bytes(3 * round + pk)), filter));
                            if (!projectedDigest(commands.get(0), cfs).equals(projectedDigest(commands.get(1), cfs)))
                            {
                                different++;
                                continue;
                            }
                            equal++;
                            if (!read(commands.get(0), cfs, ResponseUse.MERGED).digest().equals(read(commands.get(1), cfs, ResponseUse.MERGED).digest()))
                                equalOnlyIfProjected++;
                            List<List<String>> projected = readQueriedData(commands.subList(0, 2), cfs, ResponseUse.COMPARED);
                            List<List<String>> merged = readQueriedData(commands.subList(2, 3), cfs, ResponseUse.MERGED);
                            for (int pk = 0; pk < 2; pk++)
                                assertEquals("round " + round + " with " + filter.toString(meta), merged.get(0), projected.get(pk));
                        }
        }
        assertTrue(equal + " " + equalOnlyIfProjected + " " + different, equal > 100 && equalOnlyIfProjected > 100 && different > 100);
    }

    private static String queriedCells(Row row, ColumnFilter columnFilter)
    {
        Row queried = row.withOnlyQueriedData(columnFilter);
        return queried == null ? "[]" : cells(queried);
    }

    private void writeMoreColumnsAtRandom(Random random, long timestamp) throws Throwable
    {
        writeMoreColumnsAtRandom(random, random.nextInt(3), timestamp);
    }

    private void writeMoreColumnsAtRandom(Random random, int pk, long timestamp) throws Throwable
    {
        String ck = CLUSTERINGS[random.nextInt(4)];
        int key = random.nextInt(3);
        switch (random.nextInt(12))
        {
            case 0:
                execute("UPDATE %s USING TIMESTAMP ? SET c = c + ?, z = ? WHERE pk = ? AND ck = ?", timestamp, set(key, 7), key, pk, ck);
                break;
            case 1:
                execute("DELETE c[?], z FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", key, timestamp, pk, ck);
                break;
            case 2:
                execute("UPDATE %s USING TIMESTAMP ? AND TTL 10000 SET c = ?, m[5] = 5 WHERE pk = ? AND ck = ?", timestamp, set(key), pk, ck);
                break;
            default:
                writeCollectionsAtRandom(random, pk, timestamp);
        }
    }

    private void writeCollectionsAtRandom(Random random, long timestamp) throws Throwable
    {
        writeCollectionsAtRandom(random, random.nextInt(3), timestamp);
    }

    private void writeCollectionsAtRandom(Random random, int pk, long timestamp) throws Throwable
    {
        String ck = CLUSTERINGS[random.nextInt(4)];
        int key = random.nextInt(3);
        int value = (int) timestamp;
        switch (random.nextInt(14))
        {
            case 0:
            case 1:
            case 2:
                execute("INSERT INTO %s (pk, ck, a, m) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, ck, value, map(key, value, 7, value), timestamp);
                break;
            case 3:
                execute("INSERT INTO %s (pk, ck, a, m) VALUES (?, ?, ?, ?) USING TIMESTAMP ? AND TTL 10000", pk, ck, value, map(key, value), timestamp);
                break;
            case 4:
                execute("INSERT INTO %s (pk, ck, s, a, m) VALUES (?, ?, ?, ?, null) USING TIMESTAMP ?", pk, ck, map(key, value), value, timestamp);
                break;
            case 5:
                execute("INSERT INTO %s (pk, ck, a) VALUES (?, ?, ?) USING TIMESTAMP ?", pk, ck, value, timestamp);
                break;
            case 6:
                execute("UPDATE %s USING TIMESTAMP ? SET m = ? WHERE pk = ? AND ck = ?", timestamp, map(key, value), pk, ck);
                break;
            case 7:
                execute("UPDATE %s USING TIMESTAMP ? SET m = m + ? WHERE pk = ? AND ck = ?", timestamp, map(key, value), pk, ck);
                break;
            case 8:
                execute("DELETE m[?] FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", key, timestamp, pk, ck);
                break;
            case 9:
                execute("DELETE m FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", timestamp, pk, ck);
                break;
            case 10:
                execute("UPDATE %s USING TIMESTAMP ? SET s[?] = ? WHERE pk = ?", timestamp, key, value, pk);
                break;
            case 11:
                execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", timestamp, pk, ck);
                break;
            case 12:
                execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck >= ? AND ck <= ?", timestamp, pk, ck, CLUSTERINGS[random.nextInt(4)]);
                break;
            case 13:
                if (random.nextInt(3) == 0)
                    execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ?", timestamp, pk);
                break;
        }
    }

    private void writeSimpleColumnsAtRandom(Random random, long timestamp) throws Throwable
    {
        int pk = random.nextInt(3);
        String ck = CLUSTERINGS[random.nextInt(4)];
        int value = (int) timestamp;
        switch (random.nextInt(13))
        {
            case 0:
            case 1:
            case 2:
                execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?) USING TIMESTAMP ?", pk, ck, value, value, timestamp);
                break;
            case 3:
                execute("INSERT INTO %s (pk, ck, a, b) VALUES (?, ?, ?, ?) USING TIMESTAMP ? AND TTL 10000", pk, ck, value, value, timestamp);
                break;
            case 4:
                execute("INSERT INTO %s (pk, ck, a) VALUES (?, ?, ?) USING TIMESTAMP ? AND TTL 10000", pk, ck, value, timestamp);
                break;
            case 5:
                execute("UPDATE %s USING TIMESTAMP ? SET a = ?, b = ? WHERE pk = ? AND ck = ?", timestamp, value, value, pk, ck);
                break;
            case 6:
                execute("UPDATE %s USING TIMESTAMP ? SET b = ? WHERE pk = ? AND ck = ?", timestamp, value, pk, ck);
                break;
            case 7:
                execute("UPDATE %s USING TIMESTAMP ? SET s = ? WHERE pk = ?", timestamp, value, pk);
                break;
            case 8:
                execute("INSERT INTO %s (pk, ck, s, a, b) VALUES (?, ?, ?, ?, null) USING TIMESTAMP ?", pk, ck, value, value, timestamp);
                break;
            case 9:
                execute("DELETE a FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", timestamp, pk, ck);
                break;
            case 10:
                execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", timestamp, pk, ck);
                break;
            case 11:
                execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck >= ? AND ck <= ?", timestamp, pk, ck, CLUSTERINGS[random.nextInt(4)]);
                break;
            case 12:
                if (random.nextInt(3) == 0)
                    execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ?", timestamp, pk);
                break;
        }
    }

    @Test
    public void testOlderSstablesAreNotReadForNewerData() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, a text, b int) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        for (int pk = 0; pk < 5; pk++)
            execute("INSERT INTO %s (pk, a, b) VALUES (?, 'old', 0) USING TIMESTAMP 10", pk);
        flush();
        overwriteData((TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables()));
        assertThrows(RuntimeException.class, () -> countRows(0));

        execute("INSERT INTO %s (pk, a, b) VALUES (0, 'new', 1) USING TIMESTAMP 20");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 1");
        execute("INSERT INTO %s (pk, a, b) VALUES (2, 'new', null) USING TIMESTAMP 20");
        // These rows can depend on what the older sstable has.
        execute("UPDATE %s USING TIMESTAMP 20 SET a = 'new', b = 1 WHERE pk = 3");
        execute("INSERT INTO %s (pk, a) VALUES (4, 'new') USING TIMESTAMP 20");
        for (int i = 0; i < 2; i++)
        {
            assertEquals(1, countRows(0));
            assertEquals(0, countRows(1));
            assertEquals(1, countRows(2));
            assertThrows(RuntimeException.class, () -> countRows(3));
            assertThrows(RuntimeException.class, () -> countRows(4));
            flush();
        }
    }

    @Test
    public void testOlderColumnsOfRowBeforeLongerClustering() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck1 text, ck2 int, s int static, a int, b int, PRIMARY KEY (pk, ck1, ck2)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        Clustering<?> row = meta.comparator.make("a", 1);
        ReadCommand cmd = SinglePartitionReadCommand.create(meta, FBUtilities.nowInSeconds(), ColumnFilter.all(meta), RowFilter.none(), DataLimits.NONE,
                                                            meta.partitioner.decorateKey(Int32Type.instance.decompose(0)),
                                                            new ClusteringIndexNamesFilter(FBUtilities.singleton(row, meta.comparator), false));
        execute("INSERT INTO %s (pk, ck1, ck2, s, a, b) VALUES (0, 'a', 1, 1, 1, 1) USING TIMESTAMP 10");
        flush();
        execute("INSERT INTO %s (pk, ck1, ck2, s, a) VALUES (0, 'a', 1, 2, 2) USING TIMESTAMP 20");
        execute("INSERT INTO %s (pk, ck1, ck2, a, b) VALUES (0, 'abc', 1, 2, 2) USING TIMESTAMP 20");
        List<List<String>> expected = readAll(Collections.singletonList(cmd), cfs);
        flush();
        assertEquals(expected, readAll(Collections.singletonList(cmd), cfs));
        compact();
        assertEquals(expected, readAll(Collections.singletonList(cmd), cfs));
    }

    @Test
    public void testSingleResponseHasNoColumnsThatAreNotQueried() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, b int, c int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        execute("INSERT INTO %s (pk, ck, a, b, c, m) VALUES (0, 0, 1, 1, 1, {1: 1}) USING TIMESTAMP 10");
        // A column that is not queried tells that the row exists.
        execute("UPDATE %s USING TIMESTAMP 10 SET c = 1, m[1] = 1 WHERE pk = 0 AND ck = 1");
        ReadCommand command = SinglePartitionReadCommand.create(meta, FBUtilities.nowInSeconds(),
                                                                ColumnFilter.selection(meta, RegularAndStaticColumns.of(meta.getColumn(ByteBufferUtil.bytes("b"))), true),
                                                                RowFilter.none(), DataLimits.NONE, meta.partitioner.decorateKey(Int32Type.instance.decompose(0)),
                                                                new ClusteringIndexSliceFilter(Slices.ALL, false));
        ColumnMetadata map = meta.getColumn(ByteBufferUtil.bytes("m"));
        ReadCommand elementCommand = SinglePartitionReadCommand.create(meta, FBUtilities.nowInSeconds(),
                                                                       ColumnFilter.allRegularColumnsBuilder(meta, false).select(map, elementPath(2)).build(),
                                                                       RowFilter.none(), DataLimits.NONE, meta.partitioner.decorateKey(Int32Type.instance.decompose(0)),
                                                                       new ClusteringIndexSliceFilter(Slices.ALL, false));
        List<String> expected = Arrays.asList("ck=0 [b=00000001@10/0]", "ck=1 [c=@10/0]");
        assertEquals(expected, readCells(command, cfs));
        assertEquals(Arrays.asList("ck=0 []", "ck=1 [c=@10/0]"), readCells(elementCommand, cfs));
        flush();
        assertEquals(expected, readCells(command, cfs));
        assertEquals(Arrays.asList("ck=0 []", "ck=1 [c=@10/0]"), readCells(elementCommand, cfs));

        execute("UPDATE %s USING TIMESTAMP 20 SET a = 2, b = 2, m = {2: 2} WHERE pk = 0 AND ck = 0");
        expected = Arrays.asList("ck=0 [b=00000002@20/0]", "ck=1 [c=@10/0]");
        assertEquals(expected, readCells(command, cfs));
        assertEquals(Arrays.asList("ck=0 [m[00000002]=00000002@20/0]", "ck=1 [c=@10/0]"), readCells(elementCommand, cfs));
        flush();
        assertEquals(expected, readCells(command, cfs));
        assertEquals(Arrays.asList("ck=0 [m[00000002]=00000002@20/0]", "ck=1 [c=@10/0]"), readCells(elementCommand, cfs));
    }

    @Test
    public void testSourceOfElementReadEndsBeforeTheElement() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, m map<int, int>) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        execute("UPDATE %s USING TIMESTAMP 10 SET m = m + {1: 1, 5: 5, 9: 9} WHERE pk = 0");
        flush();
        execute("UPDATE %s USING TIMESTAMP 20 SET m = m + {1: 10, 2: 20} WHERE pk = 0");
        flush();
        execute("UPDATE %s USING TIMESTAMP 30 SET m[3] = 30 WHERE pk = 0");
        for (int key = 0; key < 11; key++)
        {
            ColumnMetadata map = meta.getColumn(ByteBufferUtil.bytes("m"));
            ReadCommand command = SinglePartitionReadCommand.create(meta, FBUtilities.nowInSeconds(),
                                                                    ColumnFilter.allRegularColumnsBuilder(meta, false).select(map, elementPath(key)).build(),
                                                                    RowFilter.none(), DataLimits.NONE, meta.partitioner.decorateKey(Int32Type.instance.decompose(0)),
                                                                    new ClusteringIndexSliceFilter(Slices.ALL, false));
            Integer value = new Integer[]{ null, 10, 20, 30, null, 5, null, null, null, 9, null }[key];
            String expected = value == null ? "[]" : String.format("[m[%08x]=%08x@%d/0]", key, value, value == 5 || value == 9 ? 10 : value == 30 ? 30 : 20);
            List<List<String>> actual = readQueriedData(Collections.singletonList(command), cfs, ResponseUse.SINGLE);
            assertEquals(1, actual.get(0).size());
            assertTrue(key + ": " + actual, actual.get(0).get(0).endsWith("[] " + expected));
        }
    }

    /// The first rows of a response are those of a read with that limit.
    @Test
    public void testFirstRowsOfResponse() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, a text, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        for (int pk = 0; pk < 10; pk++)
        {
            if (pk % 3 != 1)
                execute("INSERT INTO %s (pk, s) VALUES (?, ?)", pk, pk);
            for (int ck = 0; ck < pk % 4; ck++)
                execute("INSERT INTO %s (pk, ck, a, m) VALUES (?, ?, 'a', {1: 1, 2: 2})", pk, ck);
        }
        for (int i = 0; i < 2; i++)
        {
            long nowInSec = FBUtilities.nowInSeconds();
            int count = rowsAndSize(meta, nowInSec, DataLimits.NONE, cfs)[0];
            for (int limit = 1; limit < count; limit++)
            {
                DataLimits limits = DataLimits.cqlLimits(limit);
                ReadCommand command = PartitionRangeReadCommand.allDataRead(meta, nowInSec).withUpdatedLimit(limits);
                try (TrieReadResult expectedResult = TrieReadResult.single(command, meta, readRange(meta, nowInSec, limits, cfs));
                     TrieReadResult actualResult = TrieReadResult.single(command, meta, firstRows(meta, nowInSec, limit, cfs)))
                {
                    TrieReadResponse.TrieDataResponse expected = expectedResult.segments().get(0);
                    TrieReadResponse.TrieDataResponse actual = actualResult.segments().get(0);
                    assertEquals(limit, actual.rowCount);
                    assertTrue(actual.hasMoreData());
                    assertEquals(expected.hasStaticRow(), actual.hasStaticRow());
                    assertEquals(expected.lastPartitionKey, actual.lastPartitionKey);
                    assertArrayEquals(expected.lastClusteringPath, actual.lastClusteringPath);
                    assertEquals(allCells(meta, expectedResult), allCells(meta, actualResult));
                }
            }
            flush();
        }
    }

    /// The size of the first rows of a response does not depend on that of the others.
    @Test
    public void testDataSizeOfFirstRowsOfResponse() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, a text, m map<text, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        for (int pk = 0; pk < 6; pk++)
        {
            execute("INSERT INTO %s (pk, s) VALUES (?, 'static')", pk);
            for (int ck = 0; ck < pk % 3; ck++)
                execute("INSERT INTO %s (pk, ck, a, m) VALUES (?, ?, 'small', {'k': 1, 'key': 2})", pk, ck);
        }
        execute("UPDATE %s USING TTL 100000 SET a = 'expiring' WHERE pk = 1 AND ck = 0");
        execute("INSERT INTO %s (pk, ck, a) VALUES (1, 1, 'expiring') USING TTL 100000");

        long nowInSec = FBUtilities.nowInSeconds();
        int count = rowsAndSize(meta, nowInSec, DataLimits.NONE, cfs)[0];
        int[] sizes = new int[count];
        for (int limit = 1; limit < count; limit++)
            sizes[limit] = rowsAndSize(meta, nowInSec, DataLimits.cqlLimits(limit), cfs)[1];
        List<DecoratedKey> keys = new ArrayList<>();
        for (int pk = 0; pk < 6; pk++)
            keys.add(meta.partitioner.decorateKey(Int32Type.instance.decompose(pk)));
        int last = Int32Type.instance.compose(Collections.max(keys).getKey());
        for (int ck = 10; ck < 13; ck++)
            execute("INSERT INTO %s (pk, ck, a) VALUES (?, ?, ?)", last, ck, "x".repeat(100_000));

        for (int i = 0; i < 2; i++)
        {
            assertTrue(rowsAndSize(meta, nowInSec, DataLimits.NONE, cfs)[1] > 300_000);
            for (int limit = 1; limit < count; limit++)
            {
                TrieReadResponse.TrieDataResponse first = firstRows(meta, nowInSec, limit, cfs);
                try
                {
                    assertEquals("limit " + limit, sizes[limit], first.logicalLiveDataSize);
                }
                finally
                {
                    first.release();
                }
            }
            flush();
        }
    }

    private static TrieReadResponse.TrieDataResponse firstRows(TableMetadata meta, long nowInSec, int limit, ColumnFamilyStore cfs)
    {
        TrieReadResponse.TrieDataResponse all = readRange(meta, nowInSec, DataLimits.NONE, cfs);
        try
        {
            return TrieRowWalk.firstRows(all, limit, true, meta.partitioner);
        }
        finally
        {
            all.release();
        }
    }

    /// The number of rows in the response to a read of all partitions, and their data size.
    private static int[] rowsAndSize(TableMetadata meta, long nowInSec, DataLimits limits, ColumnFamilyStore cfs)
    {
        TrieReadResponse.TrieDataResponse response = readRange(meta, nowInSec, limits, cfs);
        try
        {
            return new int[]{ response.rowCount, (int) response.logicalLiveDataSize };
        }
        finally
        {
            response.release();
        }
    }

    private static TrieReadResponse.TrieDataResponse readRange(TableMetadata meta, long nowInSec, DataLimits limits, ColumnFamilyStore cfs)
    {
        ReadCommand command = PartitionRangeReadCommand.allDataRead(meta, nowInSec).withUpdatedLimit(limits);
        try (ReadExecutionController controller = command.executionController(false))
        {
            return TrieLocalReadExecutor.executeData(command, cfs, controller);
        }
    }

    private static List<String> allCells(TableMetadata meta, TrieReadResult result)
    {
        List<String> rows = new ArrayList<>();
        try (PartitionIterator partitions = result.toPartitionIterator())
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    rows.add(partition.partitionKey() + " " + cells(partition.staticRow()));
                    while (partition.hasNext())
                    {
                        Row row = partition.next();
                        rows.add(row.clustering().toString(meta) + ' ' + cells(row));
                    }
                }
            }
        }
        return rows;
    }

    @Test
    public void testRowsOfTableWhoseOnlyColumnWasDropped() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, m map<int, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, m) VALUES (0, 0, {1: 1})");
        flush();
        execute("INSERT INTO %s (pk, ck, m) VALUES (0, 1, {1: 1, 2: 2})");
        alterTable("ALTER TABLE %s DROP m");
        execute("INSERT INTO %s (pk, ck) VALUES (0, 2)");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        ReadCommand command = SinglePartitionReadCommand.create(meta, FBUtilities.nowInSeconds(),
                                                                ColumnFilter.selection(meta, RegularAndStaticColumns.NONE, true),
                                                                RowFilter.none(), DataLimits.NONE, meta.partitioner.decorateKey(Int32Type.instance.decompose(0)),
                                                                new ClusteringIndexSliceFilter(Slices.ALL, false));
        List<String> expected = Arrays.asList("ck=0 []", "ck=1 []", "ck=2 []");
        assertEquals(expected, readCells(command, cfs));
        flush();
        assertEquals(expected, readCells(command, cfs));
    }

    @Test
    public void testCountHasNoData() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a text, b int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String value = String.join("", Collections.nCopies(100, "a"));
        for (int ck = 0; ck < 50; ck++)
            execute("INSERT INTO %s (pk, ck, a, b) VALUES (0, ?, ?, 1)", ck, value);
        assertCount(cfs, 50);
        flush();
        assertCount(cfs, 50);
        execute("DELETE FROM %s WHERE pk = 0 AND ck = 7");
        execute("UPDATE %s SET b = 2 WHERE pk = 0 AND ck IN (8, 60)");
        assertCount(cfs, 50);
        flush();
        assertCount(cfs, 50);
    }

    private static void assertCount(ColumnFamilyStore cfs, int rows)
    {
        TableMetadata meta = cfs.metadata();
        for (int bytesLimit : new int[]{ DataLimits.NO_LIMIT, 1024 })
        {
            DataLimits limits = bytesLimit == DataLimits.NO_LIMIT ? DataLimits.NONE : DataLimits.NONE.forPaging(PageSize.inBytes(bytesLimit));
            SinglePartitionReadCommand command = SinglePartitionReadCommand.create(meta, FBUtilities.nowInSeconds(), ColumnFilter.all(meta), RowFilter.none(), limits,
                                                                                   meta.partitioner.decorateKey(Int32Type.instance.decompose(0)),
                                                                                   new ClusteringIndexSliceFilter(Slices.ALL, false));
            try (ReadExecutionController controller = command.executionController(false))
            {
                TrieReadResponse.TrieDataResponse response = (TrieReadResponse.TrieDataResponse) execute(command, cfs, controller, ResponseUse.COUNT);
                assertEquals(0, response.liveTrieLength());
                if (response.hasMoreData())
                    assertTrue("" + response.rowCount, bytesLimit == 1024 && response.rowCount >= 5 && response.rowCount <= 10);
                else
                    assertEquals(rows, response.rowCount);
            }
        }
    }

    private static List<String> readCells(ReadCommand command, ColumnFamilyStore cfs)
    {
        TrieReadResponse.TrieDataResponse response;
        try (ReadExecutionController controller = command.executionController(false))
        {
            response = (TrieReadResponse.TrieDataResponse) execute(command, cfs, controller, ResponseUse.SINGLE);
        }
        List<String> rows = new ArrayList<>();
        try (PartitionIterator partitions = TrieReadResult.single(command, cfs.metadata(), response).toPartitionIterator();
             RowIterator partition = partitions.next())
        {
            while (partition.hasNext())
            {
                Row row = partition.next();
                rows.add(row.clustering().toString(cfs.metadata()) + ' ' + cells(row));
            }
        }
        return rows;
    }

    @Test
    public void testOlderSstablesAreNotReadForColumnsThatAreNotQueried() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, a int, b int) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        for (int pk = 0; pk < 3; pk++)
            execute("INSERT INTO %s (pk, a, b) VALUES (?, 0, 0) USING TIMESTAMP 10", pk);
        flush();
        overwriteData((TrieTableReader) Iterables.getOnlyElement(cfs.getLiveSSTables()));

        execute("INSERT INTO %s (pk, a) VALUES (0, 1) USING TIMESTAMP 20");
        // The other column can keep these rows alive.
        execute("INSERT INTO %s (pk, a) VALUES (1, 1) USING TIMESTAMP 20 AND TTL 100");
        execute("UPDATE %s USING TIMESTAMP 20 SET a = 1 WHERE pk = 2");

        ColumnFilter oneColumn = ColumnFilter.selection(meta, RegularAndStaticColumns.of(meta.getColumn(ByteBufferUtil.bytes("a"))), true);
        long now = FBUtilities.nowInSeconds();
        List<List<ReadCommand>> commands = new ArrayList<>();
        for (int pk = 0; pk < 3; pk++)
            commands.add(Collections.singletonList(SinglePartitionReadCommand.create(meta, now + 200, oneColumn, RowFilter.none(), DataLimits.NONE,
                                                                                     meta.partitioner.decorateKey(Int32Type.instance.decompose(pk)),
                                                                                     new ClusteringIndexNamesFilter(FBUtilities.singleton(Clustering.EMPTY, meta.comparator), false))));
        for (int i = 0; i < 2; i++)
        {
            assertEquals(1, readQueriedData(commands.get(0), cfs, ResponseUse.SINGLE).get(0).size());
            assertThrows(RuntimeException.class, () -> readQueriedData(commands.get(1), cfs, ResponseUse.SINGLE));
            assertThrows(RuntimeException.class, () -> readQueriedData(commands.get(2), cfs, ResponseUse.SINGLE));
            // Other replicas can lack the deletions that the older sstable has.
            assertThrows(RuntimeException.class, () -> readQueriedData(commands.get(0), cfs, ResponseUse.COMPARED));
            assertThrows(RuntimeException.class, () -> readQueriedData(commands.get(0), cfs, ResponseUse.MERGED));
            flush();
        }
    }

    @Test
    public void testOlderSstablesAreNotReadForReplacedCollections() throws Throwable
    {
        String udt = createType("CREATE TYPE %s (x int, y int)");
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, a int, m map<int, int>, u " + udt + ") WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        for (int pk = 0; pk < 4; pk++)
            execute("INSERT INTO %s (pk, a, m, u) VALUES (?, 0, {1: 0, 2: 0}, {x: 0, y: 0}) USING TIMESTAMP 10", pk);
        flush();
        overwriteData((TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables()));

        execute("INSERT INTO %s (pk, a, m, u) VALUES (0, 1, {1: 1}, {x: 1}) USING TIMESTAMP 20");
        execute("INSERT INTO %s (pk, a, m) VALUES (1, 1, null) USING TIMESTAMP 20");
        execute("DELETE u FROM %s USING TIMESTAMP 20 WHERE pk = 1");
        // The older sstable can have more elements of these.
        execute("INSERT INTO %s (pk, a, u) VALUES (2, 1, {x: 1}) USING TIMESTAMP 20");
        execute("UPDATE %s USING TIMESTAMP 20 SET m = m + {1: 1} WHERE pk = 2");
        execute("INSERT INTO %s (pk, a, m) VALUES (3, 1, {1: 1}) USING TIMESTAMP 20");
        execute("UPDATE %s USING TIMESTAMP 20 SET u.x = 1 WHERE pk = 3");
        for (int i = 0; i < 2; i++)
        {
            assertEquals(1, countRows(0));
            assertEquals(1, countRows(1));
            assertThrows(RuntimeException.class, () -> countRows(2));
            assertThrows(RuntimeException.class, () -> countRows(3));
            flush();
        }
    }

    @Test
    public void testOlderSstablesAreNotReadForSeveralNewerRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, a int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        for (int pk = 0; pk < 3; pk++)
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck, a) VALUES (?, ?, 0) USING TIMESTAMP 10", pk, "row" + ck);
        flush();
        overwriteData((TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables()));

        execute("INSERT INTO %s (pk, ck, a) VALUES (0, 'row0', 1) USING TIMESTAMP 20");
        execute("INSERT INTO %s (pk, ck, a) VALUES (0, 'row1', 1) USING TIMESTAMP 20");
        execute("INSERT INTO %s (pk, ck, a) VALUES (1, 'row0', 1) USING TIMESTAMP 20");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 1 AND ck >= 'row1'");
        execute("INSERT INTO %s (pk, ck, a) VALUES (2, 'row0', 1) USING TIMESTAMP 20");
        execute("UPDATE %s USING TIMESTAMP 20 SET a = 1 WHERE pk = 2 AND ck = 'row1'");
        for (int i = 0; i < 2; i++)
        {
            assertEquals(2, countRows(0, "row0", "row1"));
            assertThrows(RuntimeException.class, () -> countRows(0, "row0", "row1", "row2"));
            assertEquals(1, countRows(1, "row0", "row1", "row2"));
            assertThrows(RuntimeException.class, () -> countRows(2, "row0", "row1"));
            flush();
        }
    }

    @Test
    public void testSstablesOlderThanPartitionDeletionAreNotRead() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        for (int pk = 0; pk < 2; pk++)
            execute("INSERT INTO %s (pk, ck, a) VALUES (?, 1, 'old') USING TIMESTAMP 10", pk);
        flush();
        overwriteData((TrieTableReader) Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables()));

        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 0");
        execute("INSERT INTO %s (pk, ck, a) VALUES (0, 2, 'new') USING TIMESTAMP 30");
        execute("INSERT INTO %s (pk, ck, a) VALUES (1, 2, 'new') USING TIMESTAMP 30");
        for (int i = 0; i < 2; i++)
        {
            assertEquals(1, countRows(0));
            assertThrows(RuntimeException.class, () -> countRows(1));
            flush();
        }
    }

    /// Makes every read of the partitions of the sstable fail.
    private static void overwriteData(TrieTableReader sstable) throws IOException
    {
        overwriteData(sstable, 0, sstable.uncompressedLength());
    }

    private static void overwriteData(TrieTableReader sstable, long start, long end) throws IOException
    {
        try (FileChannel channel = FileChannel.open(sstable.descriptor.fileFor(SSTableFormat.Components.DATA).toPath(), StandardOpenOption.WRITE))
        {
            byte[] data = new byte[(int) (end - start)];
            Arrays.fill(data, (byte) 0xFF);
            channel.write(ByteBuffer.wrap(data), start);
        }
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(sstable.descriptor.fileFor(SSTableFormat.Components.DATA));
    }

    private static ClusteringIndexFilter rowsFilter(TableMetadata meta, boolean isReversed, String... cks)
    {
        NavigableSet<Clustering<?>> clusterings = new TreeSet<>(meta.comparator);
        for (String ck : cks)
            clusterings.add(clustering(ck));
        return new ClusteringIndexNamesFilter(clusterings, isReversed);
    }

    /// The number of rows of a partition with the given clusterings, or of all if there are none.
    private int countRows(int pk, String... cks)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        ClusteringIndexFilter filter = meta.comparator.size() == 0
                                       ? new ClusteringIndexNamesFilter(FBUtilities.singleton(Clustering.EMPTY, meta.comparator), false)
                                       : cks.length > 0 ? rowsFilter(meta, false, cks) : new ClusteringIndexSliceFilter(Slices.ALL, false);
        ReadCommand cmd = SinglePartitionReadCommand.create(meta, FBUtilities.nowInSeconds(), ColumnFilter.all(meta), RowFilter.none(), DataLimits.NONE,
                                                            meta.partitioner.decorateKey(Int32Type.instance.decompose(pk)), filter);
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            return TrieLocalReadExecutor.executeData(cmd, cfs, controller).rowCount;
        }
    }

    @Test
    public void testReadsAreRecorded() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        for (int i = 0; i < 2; i++)
        {
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, 1)", i);
            flush();
        }
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 2, 1)");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetrics metric = cfs.metric;
        LatencyMetrics readLatency = metric.readLatency.tableOrKeyspaceMetric();
        LatencyMetrics rangeLatency = metric.rangeLatency.tableOrKeyspaceMetric();
        long reads = readLatency.latency.getCount();
        long ranges = rangeLatency.latency.getCount();
        long readRequests = metric.readRequests.getCount();
        long rangeRequests = metric.rangeRequests.getCount();
        long truePositives = cfs.getBloomFilterTruePositiveCount();
        ((ClearableHistogram) metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram()).clear();
        ((ClearableHistogram) metric.sstablesPerRangeReadHistogram.tableOrKeyspaceHistogram()).clear();

        assertEquals(3, countRows(0));
        assertEquals(reads + 1, readLatency.latency.getCount());
        assertEquals(readRequests + 1, metric.readRequests.getCount());
        assertEquals(2, metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram().getSnapshot().getMax());
        assertEquals(truePositives + 2, cfs.getBloomFilterTruePositiveCount());
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertEquals(1, sstable.getReadMeter().count());

        readAll(Collections.singletonList(PartitionRangeReadCommand.allDataRead(cfs.metadata(), FBUtilities.nowInSeconds())), cfs);
        assertEquals(ranges + 1, rangeLatency.latency.getCount());
        assertEquals(rangeRequests + 1, metric.rangeRequests.getCount());
        assertEquals(2, metric.sstablesPerRangeReadHistogram.tableOrKeyspaceHistogram().getSnapshot().getMax());
        assertEquals(reads + 1, readLatency.latency.getCount());
    }

    @Test
    public void testDeletionsAreExactUpToBudget() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck text, a text, m map<text, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = 1");
        for (int i = 0; i < 300; i++)
            execute("INSERT INTO %s (pk, ck, a) VALUES (1, ?, 'a') USING TIMESTAMP 10", "row" + i);
        flush();
        for (int i = 0; i < 200; i++)
            execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = 1 AND ck = ?", 20L + i, "row" + i);
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 1000 WHERE pk = 1 AND ck > 'row290' AND ck < 'row295'");
        execute("DELETE a FROM %s USING TIMESTAMP 1001 WHERE pk = 1 AND ck = 'row280'");

        List<ReadCommand> commands = new ArrayList<>();
        for (DataLimits limits : new DataLimits[]{ DataLimits.NONE, DataLimits.cqlLimits(10) })
            for (ClusteringIndexFilter filter : new ClusteringIndexFilter[]{ new ClusteringIndexSliceFilter(Slices.ALL, false),
                                                                             new ClusteringIndexSliceFilter(slices(meta, "row1", "row15", "row29", "row3"), false),
                                                                             new ClusteringIndexSliceFilter(Slices.ALL, true) })
                addCommands(commands, meta, FBUtilities.nowInSeconds(), ColumnFilter.all(meta), limits, filter);
        int previousBudget = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
        try
        {
            DatabaseDescriptor.setTrieReadExactTombstoneBudget(1000);
            TrieReadResponse.TrieDataResponse response;
            try (ReadExecutionController controller = commands.get(0).executionController(false))
            {
                response = TrieLocalReadExecutor.executeData(commands.get(0), cfs, controller);
            }
            assertEquals(TrieSummaryMode.EXACT, response.summaryMode());
            // The partition, the rows and the range.
            assertEquals(202, response.deletionSummary.exactDeletions.size());
            assertEquals(1, response.deletionSummary.exactOmittedEntries.size());

            List<List<String>> expected = readAll(commands, cfs);
            flush();
            assertEquals(expected, readAll(commands, cfs));
            compact();
            assertEquals(1, cfs.getLiveSSTables().size());
            assertEquals(expected, readAll(commands, cfs));
        }
        finally
        {
            DatabaseDescriptor.setTrieReadExactTombstoneBudget(previousBudget);
        }
    }

    @Test
    public void testUnrepairedDeletionsAreNotPurged() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND gc_grace_seconds = 0 " +
                    "AND compaction = {'class': 'SizeTieredCompactionStrategy', 'only_purge_repaired_tombstones': 'true'}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 1)");
        execute("DELETE FROM %s WHERE pk = 1 AND ck = 2");

        ReadCommand command = SinglePartitionReadCommand.fullPartitionRead(meta, FBUtilities.nowInSeconds() + 10,
                                                                           meta.partitioner.decorateKey(Int32Type.instance.decompose(1)));
        for (int i = 0; i < 2; i++)
        {
            try (ReadExecutionController controller = command.executionController(false))
            {
                assertEquals(1, TrieLocalReadExecutor.executeData(command, cfs, controller).deletionSummary.exactDeletions.size());
            }
            flush();
        }
    }

    private void writeAtRandom(Random random, long timestamp) throws Throwable
    {
        int pk = 1 + random.nextInt(6);
        String ck = "row" + random.nextInt(10);
        String key = "k" + random.nextInt(5);
        switch (random.nextInt(16))
        {
            case 0:
                execute("INSERT INTO %s (pk, ck, a, b, m) VALUES (?, ?, ?, 1, {'k1': 1, 'k2': 2, 'k3': 3}) USING TIMESTAMP ?", pk, ck, "a" + timestamp, timestamp);
                break;
            case 1:
                execute("INSERT INTO %s (pk, ck, s, a) VALUES (?, ?, ?, 'a') USING TIMESTAMP ? AND TTL 10000", pk, ck, "s" + timestamp, timestamp);
                break;
            case 2:
                execute("UPDATE %s USING TIMESTAMP ? SET b = ? WHERE pk = ? AND ck = ?", timestamp, (int) timestamp, pk, ck);
                break;
            case 3:
            case 4:
                execute("UPDATE %s USING TIMESTAMP ? SET m[?] = ? WHERE pk = ? AND ck = ?", timestamp, key, (int) timestamp, pk, ck);
                break;
            case 5:
                execute("UPDATE %s USING TIMESTAMP ? SET sm[?] = ? WHERE pk = ?", timestamp, key, (int) timestamp, pk);
                break;
            case 6:
                execute("UPDATE %s USING TIMESTAMP ? SET l = [1, 2] WHERE pk = ? AND ck = ?", timestamp, pk, ck);
                break;
            case 7:
                execute("DELETE a FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", timestamp, pk, ck);
                break;
            case 8:
                execute("DELETE m[?] FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", key, timestamp, pk, ck);
                break;
            case 9:
                execute("DELETE m FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", timestamp, pk, ck);
                break;
            case 10:
                execute("DELETE sm FROM %s USING TIMESTAMP ? WHERE pk = ?", timestamp, pk);
                break;
            case 11:
                execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck = ?", timestamp, pk, ck);
                break;
            case 12:
                execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ? AND ck > ? AND ck <= ?", timestamp, pk, ck, "row" + random.nextInt(10));
                break;
            case 13:
                if (random.nextInt(4) == 0)
                    execute("DELETE FROM %s USING TIMESTAMP ? WHERE pk = ?", timestamp, pk);
                break;
            case 14:
                execute("DELETE s FROM %s USING TIMESTAMP ? WHERE pk = ?", timestamp, pk);
                break;
            case 15:
                execute("DELETE sm[?] FROM %s USING TIMESTAMP ? WHERE pk = ?", key, timestamp, pk);
                break;
        }
    }

    private static void addCommands(List<ReadCommand> commands, TableMetadata meta, long nowInSec, ColumnFilter columns, DataLimits limits, ClusteringIndexFilter filter)
    {
        for (int pk = 1; pk <= 6; pk++)
            commands.add(SinglePartitionReadCommand.create(meta, nowInSec, columns, RowFilter.none(), limits,
                                                           meta.partitioner.decorateKey(Int32Type.instance.decompose(pk)), filter));
        List<PartitionPosition> keys = new ArrayList<>();
        for (int pk = 1; pk <= 6; pk++)
            keys.add(meta.partitioner.decorateKey(Int32Type.instance.decompose(pk)));
        Collections.sort(keys);
        List<AbstractBounds<PartitionPosition>> ranges = Arrays.asList(DataRange.allData(meta.partitioner).keyRange(),
                                                                       new Bounds<>(keys.get(0), keys.get(3)),
                                                                       new IncludingExcludingBounds<>(keys.get(2), keys.get(5)));
        for (AbstractBounds<PartitionPosition> range : ranges)
            commands.add(PartitionRangeReadCommand.create(meta, nowInSec, columns, RowFilter.none(), limits, new DataRange(range, filter)));
    }

    private static Clustering<?> clustering(String ck)
    {
        return Clustering.make(UTF8Type.instance.decompose(ck));
    }

    /// Slices from each even one of `bounds` to the one after it, both included.
    private static Slices slices(TableMetadata meta, String... bounds)
    {
        Slices.Builder builder = new Slices.Builder(meta.comparator);
        for (int i = 0; i < bounds.length; i += 2)
            builder.add(ClusteringBound.inclusiveStartOf(clustering(bounds[i])), ClusteringBound.inclusiveEndOf(clustering(bounds[i + 1])));
        return builder.build();
    }

    private static List<List<String>> readAll(List<ReadCommand> commands, ColumnFamilyStore cfs)
    {
        return readAll(commands, cfs, ResponseUse.MERGED);
    }

    private static List<List<String>> readAll(List<ReadCommand> commands, ColumnFamilyStore cfs, ResponseUse use)
    {
        List<List<String>> results = new ArrayList<>();
        for (ReadCommand cmd : commands)
        {
            TrieReadResponse.TrieDataResponse rsp = read(cmd, cfs, use);
            if (use == ResponseUse.COMPARED)
                assertEquals(rsp.digest(), projectedDigest(cmd, cfs));
            List<String> rows = new ArrayList<>();
            byte[] lastClustering = rsp.lastClusteringPath != null
                                    ? rsp.lastClusteringPath
                                    : rsp.readLastClusteringPath(cfs.getPartitioner());
            rows.add("rows=" + rsp.rowCount + " more=" + rsp.hasMoreData() + " digest=" + rsp.digest()
                     + " last=" + Arrays.toString(lastClustering));
            try (PartitionIterator pi = TrieReadResult.single(cmd, cfs.metadata(), rsp).toPartitionIterator())
            {
                while (pi.hasNext())
                {
                    try (RowIterator ri = pi.next())
                    {
                        rows.add("partition " + Int32Type.instance.compose(ri.partitionKey().getKey()) + " static " + cells(ri.staticRow()));
                        while (ri.hasNext())
                        {
                            Row row = ri.next();
                            rows.add(row.clustering().toString(cfs.metadata()) + ' ' + row.primaryKeyLivenessInfo() + ' ' + cells(row));
                        }
                    }
                }
            }
            results.add(rows);
        }
        return results;
    }

    @Test
    public void testReadOfDamagedPartitionFails() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND compression = {'enabled': false}");
        disableCompaction();
        for (int pk = 0; pk < 2; pk++)
            for (int ck = 0; ck < 10; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, "some value".repeat(100)); // over several chunks
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TrieTableReader sstable = (TrieTableReader) Iterables.getOnlyElement(cfs.getLiveSSTables());
        TableMetadata meta = cfs.metadata();
        DecoratedKey damaged = sstable.getLast();
        DecoratedKey intact = sstable.getFirst();
        // One byte of a value in the last partition.
        try (FileChannel channel = FileChannel.open(sstable.descriptor.fileFor(SSTableFormat.Components.DATA).toPath(),
                                                    StandardOpenOption.READ, StandardOpenOption.WRITE))
        {
            ByteBuffer data = ByteBuffer.allocate((int) channel.size());
            channel.read(data, 0);
            int position = new String(data.array(), StandardCharsets.ISO_8859_1).lastIndexOf("some value");
            channel.write(ByteBufferUtil.bytes("S"), position);
        }
        if (ChunkCache.instance != null)
            ChunkCache.instance.invalidateFileNow(sstable.descriptor.fileFor(SSTableFormat.Components.DATA));

        for (DecoratedKey key : new DecoratedKey[]{ intact, damaged })
        {
            ReadCommand cmd = SinglePartitionReadCommand.create(meta, FBUtilities.nowInSeconds(), ColumnFilter.all(meta), RowFilter.none(),
                                                                DataLimits.NONE, key, new ClusteringIndexSliceFilter(Slices.ALL, false));
            try (ReadExecutionController controller = cmd.executionController(false))
            {
                if (key == intact)
                    assertEquals(10, TrieLocalReadExecutor.executeData(cmd, cfs, controller).rowCount);
                else
                    assertThrows(CorruptSSTableException.class, () -> TrieLocalReadExecutor.executeData(cmd, cfs, controller));
            }
        }
    }

    @Test
    public void testReadReportsWhichSSTableIsDamaged() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, n int, PRIMARY KEY (pk, ck)) WITH memtable = 'trie' AND compression = {'enabled': false}");
        createIndex("CREATE CUSTOM INDEX ON %s (n) USING 'StorageAttachedIndex'");
        disableCompaction();
        for (int i = 0; i < 2; i++)
        {
            for (int ck = 0; ck < 20; ck++)
                execute("INSERT INTO %s (pk, ck, v, n) VALUES (1, ?, 'some value', ?) USING TIMESTAMP ?", ck, ck, 10L + i);
            flush();
        }
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
        sstables.sort(SSTableReader.maxTimestampDescending);
        TrieTableReader damaged = (TrieTableReader) sstables.get(0);
        TrieTableReader intact = (TrieTableReader) sstables.get(1);
        try (TrieTablePartitions partitions = damaged.partitions(null, false))
        {
            assertTrue(partitions.advance());
            // The rows at the end of the partition, which come first, but not its root with the key.
            long start = damaged.frameStart(partitions.root());
            overwriteData(damaged, start, (start + partitions.root()) / 2);
        }

        for (String query : new String[]{ "SELECT * FROM %s WHERE pk = 1",
                                          "SELECT * FROM %s WHERE pk = 1 AND ck = 17",
                                          "SELECT * FROM %s WHERE pk = 1 AND ck IN (3, 17)",
                                          "SELECT * FROM %s WHERE pk = 1 ORDER BY ck DESC",
                                          "SELECT * FROM %s",
                                          "SELECT * FROM %s WHERE n > 1",
                                          "SELECT * FROM %s ORDER BY n DESC LIMIT 5" })
        {
            ReadCommand cmd = parseReadCommand(query);
            try (ReadExecutionController controller = cmd.executionController(false))
            {
                CorruptSSTableException e = assertThrows(query, CorruptSSTableException.class, () -> TrieLocalReadExecutor.executeData(cmd, cfs, controller));
                assertEquals(query, damaged.getDataFile(), e.file);
            }
            assertTrue(query, damaged.isMarkedSuspect());
            assertFalse(query, intact.isMarkedSuspect());
            damaged.unmarkSuspect();
        }
    }

    /// Rows whose cells have the times of the row, of each other, or their own.
    @Test
    public void testReadsOfRowsWithTimesInCommon() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s1 text static, s2 int static, a text, b int, c text, m map<int, text>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, a, b, c, m) VALUES (1, 1, 'a', 1, 'c', {1: 'x', 2: 'y'}) USING TIMESTAMP 1000");
        execute("INSERT INTO %s (pk, ck, a, b, c, m) VALUES (1, 2, 'a', 2, 'c', {1: 'x', 2: 'y'}) USING TIMESTAMP 200000 AND TTL 100000");
        execute("INSERT INTO %s (pk, ck, a, b, c) VALUES (1, 3, 'a', null, 'c') USING TIMESTAMP 300000");
        execute("INSERT INTO %s (pk, ck, a, b, c) VALUES (1, 4, 'a', null, 'c') USING TIMESTAMP 400000 AND TTL 200000");
        execute("UPDATE %s USING TIMESTAMP 500000 SET a = 'a', b = 5, m[3] = 'z' WHERE pk = 1 AND ck = 5");
        execute("UPDATE %s USING TIMESTAMP 600000 AND TTL 100000 SET a = 'a', b = 6, m[3] = 'z' WHERE pk = 1 AND ck = 6");
        execute("UPDATE %s USING TIMESTAMP 700000 SET a = null, b = 7, c = 'c' WHERE pk = 1 AND ck = 7");
        execute("UPDATE %s USING TIMESTAMP 800000 AND TTL 300000 SET a = 'a', c = 'c' WHERE pk = 1 AND ck = 1");
        execute("UPDATE %s USING TIMESTAMP 900000 SET b = 8 WHERE pk = 1 AND ck = 8");
        execute("UPDATE %s USING TIMESTAMP 1000 SET a = 'a' WHERE pk = 1 AND ck = 8");
        execute("UPDATE %s USING TIMESTAMP 950000 SET s1 = 's', s2 = 9 WHERE pk = 1");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String[] queries = { "SELECT * FROM %s WHERE pk = 1",
                             "SELECT * FROM %s WHERE pk = 1 AND ck > 1 AND ck < 7",
                             "SELECT * FROM %s WHERE pk = 1 AND ck IN (4, 5, 7)",
                             "SELECT b, m FROM %s WHERE pk = 1",
                             "SELECT s2, c FROM %s WHERE pk = 1 AND ck = 7",
                             "SELECT * FROM %s WHERE pk = 1 ORDER BY ck DESC",
                             "SELECT s1, b FROM %s WHERE pk = 1 ORDER BY ck DESC LIMIT 3",
                             "SELECT * FROM %s" };
        ReadCommand[] commands = new ReadCommand[queries.length];
        HashValue128[] digests = new HashValue128[queries.length];
        List<List<String>> rows = new ArrayList<>();
        for (int i = 0; i < queries.length; i++)
        {
            commands[i] = parseReadCommand(queries[i]);
            digests[i] = checkedDigest(commands[i], cfs);
            rows.add(readRows(commands[i], cfs));
        }
        flush();
        for (boolean isCompacted : new boolean[]{ false, true })
        {
            if (isCompacted)
                compact();
            assertDigests(commands, cfs, digests);
            for (int i = 0; i < queries.length; i++)
                assertEquals(queries[i], rows.get(i), readRows(commands[i], cfs));
        }
    }

    private static void assertDigests(ReadCommand[] commands, ColumnFamilyStore cfs, HashValue128[] expected)
    {
        for (int i = 0; i < commands.length; i++)
            assertEquals("Digest of command " + i, expected[i], checkedDigest(commands[i], cfs));
    }

    /// Returns the digest of the data response to `cmd`, checking that a digest query gets the same.
    private static HashValue128 checkedDigest(ReadCommand cmd, ColumnFamilyStore cfs)
    {
        TrieReadResponse.TrieDataResponse data;
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            data = TrieLocalReadExecutor.executeData(cmd, cfs, controller);
        }
        ReadCommand digestCmd = cmd.copyAsDigestQuery(ReplicaUtils.full(FBUtilities.getBroadcastAddressAndPort()));
        TrieReadResponse digest;
        try (ReadExecutionController controller = digestCmd.executionController(false))
        {
            digest = TrieLocalReadExecutor.execute(digestCmd, cfs, controller);
        }
        assertTrue(digest.isDigestResponse());
        assertEquals(data.hasMoreData(), digest.hasMoreData());
        assertEquals(data.summaryMode(), digest.summaryMode());
        assertEquals(data.digest(), digest.digest());
        return data.digest();
    }

    /// Without the chunk cache, a read has buffers for the chunks that its cursors share, also after it has claimed the cursor
    /// that a partition was opened with.
    @Test
    public void testUncachedReadsGiveBuffersBack() throws Throwable
    {
        boolean isCacheEnabled = ChunkCache.instance != null && ChunkCache.instance.isEnabled();
        if (ChunkCache.instance != null)
            ChunkCache.instance.enable(false);
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, w text, PRIMARY KEY (pk, ck)) " +
                        "WITH memtable = 'trie' AND compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': 4}");
            disableCompaction();
            for (int ck = 0; ck < 100; ck++)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (1, ?, ?, 'w')", ck, "v".repeat(100) + ck);
            flush();

            // a single live sstable: copied whole, and read as it is encoded
            assertReadGivesBuffersBack(DataLimits.NONE, 100);
            assertReadGivesBuffersBack(DataLimits.cqlLimits(70), 70);

            // a merge
            for (int ck = 50; ck < 120; ck++)
                execute("INSERT INTO %s (pk, ck, v, w) VALUES (1, ?, ?, 'x')", ck, "x".repeat(100) + ck);
            execute("DELETE FROM %s WHERE pk = 1 AND ck = 3");
            flush();
            assertReadGivesBuffersBack(DataLimits.NONE, 119);
            assertReadGivesBuffersBack(DataLimits.cqlLimits(70), 70);

            // sstables whose columns are remapped
            execute("ALTER TABLE %s DROP v");
            assertReadGivesBuffersBack(DataLimits.NONE, 119);
        }
        finally
        {
            if (ChunkCache.instance != null)
                ChunkCache.instance.enable(isCacheEnabled);
        }
    }

    private void assertReadGivesBuffersBack(DataLimits limits, int expectedRows)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        ReadCommand command = SinglePartitionReadCommand.create(meta, FBUtilities.nowInSeconds(), ColumnFilter.all(meta), RowFilter.none(), limits,
                                                                cfs.decorateKey(Int32Type.instance.decompose(1)),
                                                                new ClusteringIndexSliceFilter(Slices.ALL, false));
        long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
        // with the static row
        assertEquals(expectedRows + 1, readRows(command, cfs).size());
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
    }

    private static List<String> readRows(ReadCommand cmd, ColumnFamilyStore cfs)
    {
        TrieReadResponse.TrieDataResponse rsp;
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            rsp = TrieLocalReadExecutor.executeData(cmd, cfs, controller);
        }
        return rows(cmd, cfs.metadata(), rsp);
    }

    /// The rows of `rsp` for partition key 1 as text, the static row first, with their liveness and cells.
    private static List<String> rows(ReadCommand cmd, TableMetadata meta, TrieReadResponse.TrieDataResponse rsp)
    {
        List<String> rows = new ArrayList<>();
        try (PartitionIterator pi = TrieReadResult.single(cmd, meta, rsp).toPartitionIterator())
        {
            while (pi.hasNext())
            {
                try (RowIterator ri = pi.next())
                {
                    if (Int32Type.instance.compose(ri.partitionKey().getKey()) != 1)
                        continue;
                    rows.add("static: " + cells(ri.staticRow()));
                    while (ri.hasNext())
                    {
                        Row row = ri.next();
                        rows.add(row.clustering().toString(meta) + ": ts=" + row.primaryKeyLivenessInfo().timestamp()
                                 + " ttl=" + row.primaryKeyLivenessInfo().ttl() + ' ' + cells(row));
                    }
                }
            }
        }
        return rows;
    }

    private static String cells(Row row)
    {
        List<String> cells = new ArrayList<>();
        for (Cell<?> cell : row.cells())
            cells.add(cell.column().name + (cell.path() == null ? "" : "[" + ByteBufferUtil.bytesToHex(cell.path().get(0)) + ']')
                      + '=' + ByteBufferUtil.bytesToHex(cell.buffer()) + '@' + cell.timestamp() + '/' + cell.ttl());
        return cells.toString();
    }

    private static byte[] clusteringBytes(TableMetadata meta, int ck)
    {
        Clustering<?> clustering = Clustering.make(Int32Type.instance.decompose(ck));
        return TrieReadMergeResolver.toOss50Bytes(meta.comparator.asByteComparable(clustering));
    }

    @Test
    public void testPooledOffHeapReadZeroLeakAndXxh3DigestBufferParity() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        byte[] payload = new byte[512];
        for (int i = 0; i < payload.length; i++)
            payload[i] = (byte) (i * 31 + 7);
        for (int ck = 0; ck < 40; ck++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, ?, ?)", ck, ByteBuffer.wrap(payload));
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                            FBUtilities.nowInSeconds(),
                                                            ColumnFilter.all(meta),
                                                            RowFilter.none(),
                                                            DataLimits.NONE,
                                                            dk,
                                                            new ClusteringIndexSliceFilter(Slices.ALL, false));

        long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
        HashValue128 firstDigest = null;
        for (int i = 0; i < 20; i++)
        {
            TrieReadResponse.TrieDataResponse rsp;
            try (ReadExecutionController controller = cmd.executionController(false))
            {
                rsp = (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(cmd, cfs, controller);
            }
            try
            {
                assertTrue(rsp.liveTrieBuffer().isDirect());
                assertEquals(40, rsp.rowCount);
                HashValue128 d = rsp.digest();
                if (firstDigest == null)
                    firstDigest = d;
                else
                    assertEquals(firstDigest, d);
            }
            finally
            {
                rsp.release();
            }
            try
            {
                rsp.liveTrieBuffer();
                throw new AssertionError("Expected IllegalStateException after release");
            }
            catch (IllegalStateException expected)
            {
                // expected
            }
        }
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());

        // Verify XXH3-128 ByteBuffer hashing matches across byte[], big-endian/little-endian heap, and direct buffers.
        ByteBuffer heapBe = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
        ByteBuffer heapLe = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);
        ByteBuffer directBe = ByteBuffer.allocateDirect(payload.length).order(ByteOrder.BIG_ENDIAN);
        directBe.put(payload).flip();
        ByteBuffer directLe = ByteBuffer.allocateDirect(payload.length).order(ByteOrder.LITTLE_ENDIAN);
        directLe.put(payload).flip();

        HashStream128 hArr = Hashing.xxh3_128().hashStream();
        hArr.putInt(payload.length).putBytes(payload);
        HashStream128 hHeapBe = Hashing.xxh3_128().hashStream();
        TrieReadResponse.LiveDigestAccumulator.putBufferWithLength(hHeapBe, heapBe);
        HashStream128 hHeapLe = Hashing.xxh3_128().hashStream();
        TrieReadResponse.LiveDigestAccumulator.putBufferWithLength(hHeapLe, heapLe);
        HashStream128 hDirectBe = Hashing.xxh3_128().hashStream();
        TrieReadResponse.LiveDigestAccumulator.putBufferWithLength(hDirectBe, directBe);
        HashStream128 hDirectLe = Hashing.xxh3_128().hashStream();
        TrieReadResponse.LiveDigestAccumulator.putBufferWithLength(hDirectLe, directLe);

        assertEquals(hArr.get(), hHeapBe.get());
        assertEquals(hArr.get(), hHeapLe.get());
        assertEquals(hArr.get(), hDirectBe.get());
        assertEquals(hArr.get(), hDirectLe.get());
    }

    @Test
    public void testDeflateStaticRowAcrossChunkBoundaryNoCorruption() throws Throwable
    {
        // Force table DeflateCompressor on flush (bypassing LZ4 fast flush) and disable ChunkCache so the SSTable
        // reads through an on-heap BufferManagingRebufferer, verifying static cells spanning 4 KiB chunks stay intact.
        Config.FlushCompression prevFlushComp = DatabaseDescriptor.getFlushCompression();
        boolean prevCacheEnabled = ChunkCache.instance != null && ChunkCache.instance.isEnabled();
        DatabaseDescriptor.setFlushCompression(Config.FlushCompression.table);
        if (ChunkCache.instance != null)
            ChunkCache.instance.enable(false);
        try
        {
            createTable("CREATE TABLE %s (pk int, ck int, s1 blob static, s2 blob static, s3 blob static, s4 blob static, v blob, PRIMARY KEY (pk, ck)) "
                        + "WITH memtable = 'trie' AND compression = {'class': 'DeflateCompressor', 'chunk_length_in_kb': 4}");

            byte[][] statics = new byte[4][3072];
            for (int s = 0; s < statics.length; s++)
            {
                for (int i = 0; i < statics[s].length; i++)
                    statics[s][i] = (byte) ((s + 1) * 53 + (i * 17));
            }
            byte[] reg = new byte[5120];
            for (int i = 0; i < reg.length; i++)
                reg[i] = (byte) (i * 29 + 11);

            execute("INSERT INTO %s (pk, ck, s1, s2, s3, s4, v) VALUES (1, 1, ?, ?, ?, ?, ?)",
                    ByteBuffer.wrap(statics[0]),
                    ByteBuffer.wrap(statics[1]),
                    ByteBuffer.wrap(statics[2]),
                    ByteBuffer.wrap(statics[3]),
                    ByteBuffer.wrap(reg));
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, ?)", ByteBuffer.wrap(reg));
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            TrieTableReader sstable = (TrieTableReader) cfs.getLiveSSTables().iterator().next();
            assertTrue("Expected DeflateCompressor on flushed SSTable",
                       sstable.getCompressionMetadata().compressor() instanceof DeflateCompressor);

            TableMetadata meta = cfs.metadata();
            DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
            ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                                FBUtilities.nowInSeconds(),
                                                                ColumnFilter.all(meta),
                                                                RowFilter.none(),
                                                                DataLimits.NONE,
                                                                dk,
                                                                new ClusteringIndexSliceFilter(Slices.ALL, false));

            long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
            TrieReadResponse.TrieDataResponse rsp;
            try (ReadExecutionController controller = cmd.executionController(false))
            {
                rsp = (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(cmd, cfs, controller);
            }
            TrieReadResult result = TrieReadResult.single(cmd, meta, rsp);
            try (PartitionIterator pi = result.toPartitionIterator())
            {
                assertTrue(pi.hasNext());
                try (RowIterator ri = pi.next())
                {
                    Row staticRow = ri.staticRow();
                    for (int s = 0; s < statics.length; s++)
                    {
                        ColumnMetadata col = meta.getColumn(ByteBufferUtil.bytes("s" + (s + 1)));
                        assertEquals(ByteBuffer.wrap(statics[s]), staticRow.getCell(col).buffer());
                    }
                    int count = 0;
                    ColumnMetadata colV = meta.getColumn(ByteBufferUtil.bytes("v"));
                    while (ri.hasNext())
                    {
                        Row r = ri.next();
                        assertEquals(ByteBuffer.wrap(reg), r.getCell(colV).buffer());
                        count++;
                    }
                    assertEquals(2, count);
                }
            }
            assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
            try
            {
                result.toPartitionIterator();
                throw new AssertionError("Expected IllegalStateException on second toPartitionIterator()");
            }
            catch (IllegalStateException expected)
            {
                // expected
            }
        }
        finally
        {
            DatabaseDescriptor.setFlushCompression(prevFlushComp);
            if (ChunkCache.instance != null)
                ChunkCache.instance.enable(prevCacheEnabled);
        }
    }

    @Test
    public void testPartiallyIteratedResultReleasesBuffersOnClose() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        for (int pk = 0; pk < 3; pk++)
        {
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", pk, ck, "v" + ck);
        }

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        ReadCommand cmd = PartitionRangeReadCommand.allDataRead(meta, FBUtilities.nowInSeconds());
        long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
        long activeBefore = RefCountedTrieBuffer.activePooledCount();
        TrieReadResponse.TrieDataResponse rsp;
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            rsp = (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(cmd, cfs, controller);
        }
        try (PartitionIterator pi = TrieReadResult.single(cmd, meta, rsp).toPartitionIterator())
        {
            assertTrue(pi.hasNext());
            RowIterator ri = pi.next();
            assertTrue(ri.hasNext());
            assertNotNull(ri.next());
        }
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
    }

    @Test
    public void testInlineForwardStaticRowParityWithComplexTombstonesAndLimits() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s1 text static, sm map<text, int> static, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        // Partition 1: static simple + static complex + deleted static map key + regular rows.
        execute("INSERT INTO %s (pk, ck, s1, sm, v) VALUES (1, 1, 'sv1', {'a': 1, 'b': 2, 'c': 3}, 'r1')");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 'r2')");
        execute("DELETE sm['b'] FROM %s WHERE pk = 1");
        // Partition 2: static-only partition (no regular rows).
        execute("INSERT INTO %s (pk, s1, sm) VALUES (2, 'only_static', {'x': 9})");
        // Partition 3: static tombstone only + live regular row.
        execute("INSERT INTO %s (pk, ck, s1, v) VALUES (3, 1, 'dead_static', 'alive')");
        execute("DELETE s1 FROM %s WHERE pk = 3");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        ColumnMetadata colS1 = meta.getColumn(ByteBufferUtil.bytes("s1"));
        ColumnMetadata colSm = meta.getColumn(ByteBufferUtil.bytes("sm"));
        ColumnMetadata colV = meta.getColumn(ByteBufferUtil.bytes("v"));

        // Sub-select static map element + regular column across all 3 partitions, forward with Slices.ALL.
        ColumnFilter subFilter = ColumnFilter.selectionBuilder()
                                             .add(colS1)
                                             .select(colSm, CellPath.create(ByteBufferUtil.bytes("a")))
                                             .select(colSm, CellPath.create(ByteBufferUtil.bytes("c")))
                                             .add(colV)
                                             .build();
        for (int pk : new int[]{ 1, 2, 3 })
        {
            DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(pk));
            ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                                FBUtilities.nowInSeconds(),
                                                                subFilter,
                                                                RowFilter.none(),
                                                                DataLimits.cqlLimits(1),
                                                                dk,
                                                                new ClusteringIndexSliceFilter(Slices.ALL, false));
            long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
            TrieReadResponse.TrieDataResponse rsp;
            try (ReadExecutionController controller = cmd.executionController(false))
            {
                rsp = (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(cmd, cfs, controller);
            }
            TrieReadResult result = TrieReadResult.single(cmd, meta, rsp);
            try (PartitionIterator pi = result.toPartitionIterator())
            {
                assertTrue("Expected partition " + pk, pi.hasNext());
                try (RowIterator ri = pi.next())
                {
                    Row staticRow = ri.staticRow();
                    if (pk == 1)
                    {
                        assertEquals(ByteBufferUtil.bytes("sv1"), staticRow.getCell(colS1).buffer());
                        assertNotNull(staticRow.getCell(colSm, CellPath.create(ByteBufferUtil.bytes("a"))));
                        assertNull(staticRow.getCell(colSm, CellPath.create(ByteBufferUtil.bytes("b"))));
                        assertNotNull(staticRow.getCell(colSm, CellPath.create(ByteBufferUtil.bytes("c"))));
                        assertTrue(ri.hasNext());
                        assertEquals(ByteBufferUtil.bytes("r1"), ri.next().getCell(colV).buffer());
                        assertFalse(ri.hasNext());
                    }
                    else if (pk == 2)
                    {
                        assertEquals(ByteBufferUtil.bytes("only_static"), staticRow.getCell(colS1).buffer());
                        assertFalse(ri.hasNext());
                    }
                    else
                    {
                        assertNull(staticRow.getCell(colS1));
                        assertTrue(ri.hasNext());
                        assertEquals(ByteBufferUtil.bytes("alive"), ri.next().getCell(colV).buffer());
                        assertFalse(ri.hasNext());
                    }
                }
            }
            assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
        }
    }

    @Test
    public void testSingleSstableRawPassThroughAndReverseStreamingParity() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s1 text static, sm map<text, int> static, v text, m map<text, int>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (pk, ck, s1, sm, v, m) VALUES (1, 1, 'st', {'sa': 1, 'sb': 2}, 'v1', {'a': 10, 'b': 20})");
        execute("UPDATE %s SET v = 'v2_upd', m = {'x': 99} WHERE pk = 1 AND ck = 2");
        execute("INSERT INTO %s (pk, ck, v, m) VALUES (1, 3, 'v3', {'c': 30})");
        execute("INSERT INTO %s (pk, s1, sm) VALUES (2, 'only_s', {'z': 7})");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        ColumnMetadata colS1 = meta.getColumn(ByteBufferUtil.bytes("s1"));
        ColumnMetadata colSm = meta.getColumn(ByteBufferUtil.bytes("sm"));
        ColumnMetadata colV = meta.getColumn(ByteBufferUtil.bytes("v"));
        ColumnMetadata colM = meta.getColumn(ByteBufferUtil.bytes("m"));

        for (boolean reversed : new boolean[]{ false, true })
        {
            for (int pk : new int[]{ 1, 2 })
            {
                DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(pk));
                ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                                    FBUtilities.nowInSeconds(),
                                                                    ColumnFilter.all(meta),
                                                                    RowFilter.none(),
                                                                    DataLimits.NONE,
                                                                    dk,
                                                                    new ClusteringIndexSliceFilter(Slices.ALL, reversed));
                long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
                TrieReadResponse.TrieDataResponse rsp;
                try (ReadExecutionController controller = cmd.executionController(false))
                {
                    rsp = (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(cmd, cfs, controller);
                }
                assertEquals(pk == 1 ? 3 : 1, rsp.rowCount);
                TrieReadResult result = TrieReadResult.single(cmd, meta, rsp);
                try (PartitionIterator pi = result.toPartitionIterator())
                {
                    assertTrue(pi.hasNext());
                    try (RowIterator ri = pi.next())
                    {
                        Row sr = ri.staticRow();
                        if (pk == 1)
                        {
                            assertEquals(ByteBufferUtil.bytes("st"), sr.getCell(colS1).buffer());
                            assertNotNull(sr.getCell(colSm, CellPath.create(ByteBufferUtil.bytes("sa"))));
                            assertNotNull(sr.getCell(colSm, CellPath.create(ByteBufferUtil.bytes("sb"))));
                            int[] expectedCks = reversed ? new int[]{ 3, 2, 1 } : new int[]{ 1, 2, 3 };
                            String[] expectedVs = reversed ? new String[]{ "v3", "v2_upd", "v1" } : new String[]{ "v1", "v2_upd", "v3" };
                            for (int i = 0; i < expectedCks.length; i++)
                            {
                                assertTrue(ri.hasNext());
                                Row r = ri.next();
                                assertEquals(Int32Type.instance.decompose(expectedCks[i]), r.clustering().bufferAt(0));
                                assertEquals(ByteBufferUtil.bytes(expectedVs[i]), r.getCell(colV).buffer());
                                assertNotNull(r.getComplexColumnData(colM));
                            }
                            assertFalse(ri.hasNext());
                        }
                        else
                        {
                            assertEquals(ByteBufferUtil.bytes("only_s"), sr.getCell(colS1).buffer());
                            assertNotNull(sr.getCell(colSm, CellPath.create(ByteBufferUtil.bytes("z"))));
                            assertFalse(ri.hasNext());
                        }
                    }
                }
                assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
            }
        }
    }

    @Test
    public void testRawPassThroughRefusesValueLongerThanMaxValueSize() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        int maxValueSize = 1 << 20;
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, ?)", ByteBuffer.allocate(maxValueSize));
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, ?)", ByteBuffer.allocate(maxValueSize + 1));
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        int savedMaxValueSize = DatabaseDescriptor.getMaxValueSize();
        DatabaseDescriptor.setMaxValueSize(maxValueSize);
        try
        {
            TrieReadResponse.TrieDataResponse rsp = readPartition(cfs, meta, 1);
            assertEquals(1, rsp.rowCount);
            assertThrows(UncheckedIOException.class, () -> readPartition(cfs, meta, 2));
        }
        finally
        {
            DatabaseDescriptor.setMaxValueSize(savedMaxValueSize);
        }
    }

    private static TrieReadResponse.TrieDataResponse readPartition(ColumnFamilyStore cfs, TableMetadata meta, int pk)
    {
        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(pk));
        ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                            FBUtilities.nowInSeconds(),
                                                            ColumnFilter.all(meta),
                                                            RowFilter.none(),
                                                            DataLimits.NONE,
                                                            dk,
                                                            new ClusteringIndexSliceFilter(Slices.ALL, false));
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            return (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(cmd, cfs, controller);
        }
    }

    @Test
    public void testReversedReadOfRowWithLowerTTL() throws Throwable
    {
        for (String write : new String[]{ "INSERT INTO %s (pk, ck, a, b, c) VALUES (1, 2, 'a', 'b', 'c') USING TIMESTAMP 2000",
                                          "UPDATE %s USING TIMESTAMP 2000 SET a = 'a', b = 'b', c = 'c' WHERE pk = 1 AND ck = 2" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, a text, b text, c text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
            disableCompaction();
            execute("INSERT INTO %s (pk, ck, a) VALUES (1, 1, 'sstable') USING TIMESTAMP 1000 AND TTL 360000");
            flush();
            // The lower TTL is not known when the read starts. In descending order it comes after the other cells of its row.
            execute(write);
            execute("UPDATE %s USING TIMESTAMP 3000 AND TTL 60000 SET a = 'memtable' WHERE pk = 1 AND ck = 2");
            execute("UPDATE %s USING TIMESTAMP 4000 SET b = 'b', c = 'c' WHERE pk = 1 AND ck = 3");

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            List<String> forward = readRows(parseReadCommand("SELECT * FROM %s WHERE pk = 1"), cfs);
            List<String> reversed = readRows(parseReadCommand("SELECT * FROM %s WHERE pk = 1 ORDER BY ck DESC"), cfs);
            // The static row comes first in both.
            assertEquals(4, forward.size());
            Collections.reverse(reversed.subList(1, reversed.size()));
            assertEquals(write, forward, reversed);
        }
    }

    @Test
    public void testMemtableTTLBelowSSTableMinTTL() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 'sstable_row') USING TTL 3600");
        flush();
        // Memtables do not have a minimum TTL, so this one is below what the response is encoded against.
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 'memtable_row') USING TTL 60");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
        ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                            FBUtilities.nowInSeconds(),
                                                            ColumnFilter.all(meta),
                                                            RowFilter.none(),
                                                            DataLimits.NONE,
                                                            dk,
                                                            new ClusteringIndexSliceFilter(Slices.ALL, false));
        long usedBefore = BufferPools.forNetworking().usedSizeInBytes();
        TrieReadResponse.TrieDataResponse rsp;
        try (ReadExecutionController controller = cmd.executionController(false))
        {
            rsp = (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(cmd, cfs, controller);
        }
        assertEquals(2, rsp.rowCount);
        ColumnMetadata colV = meta.getColumn(ByteBufferUtil.bytes("v"));
        try (PartitionIterator pi = TrieReadResult.single(cmd, meta, rsp).toPartitionIterator())
        {
            assertTrue(pi.hasNext());
            try (RowIterator ri = pi.next())
            {
                Row r1 = ri.next();
                assertEquals(ByteBufferUtil.bytes("sstable_row"), r1.getCell(colV).buffer());
                assertEquals(3600, r1.getCell(colV).ttl());
                Row r2 = ri.next();
                assertEquals(ByteBufferUtil.bytes("memtable_row"), r2.getCell(colV).buffer());
                assertEquals(60, r2.getCell(colV).ttl());
                assertFalse(ri.hasNext());
            }
        }
        assertEquals(usedBefore, BufferPools.forNetworking().usedSizeInBytes());
    }

    @Test
    public void testReadsInBothDirectionsLeaveOutDeletedRowsAndPreserveExclusiveBoundaries() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, a int, m map<int, text>, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        disableCompaction();
        for (int ck = 0; ck < 6; ck++)
            execute("INSERT INTO %s (pk, ck, s, a, m) VALUES (1, ?, 's0', ?, ?) USING TIMESTAMP 10",
                    ck, ck, Collections.singletonMap(ck, "v" + ck));
        flush();

        // Cross-SSTable/memtable row deletion.
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE pk = 1 AND ck = 2");
        assertLocalClusterings(false, 0, 1, 3, 4, 5);
        assertLocalClusterings(true, 5, 4, 3, 1, 0);

        // Inclusive range deletion [3, 4] and newer live row in a second SSTable.
        execute("DELETE FROM %s USING TIMESTAMP 25 WHERE pk = 1 AND ck >= 3 AND ck <= 4");
        execute("INSERT INTO %s (pk, ck, a) VALUES (1, 5, 55) USING TIMESTAMP 30");
        flush();
        assertLocalClusterings(false, 0, 1, 5);
        assertLocalClusterings(true, 5, 1, 0);

        // Exclusive range deletions (> 1 deletes 5 while keeping 1; < 1 deletes 0 while keeping 1).
        execute("DELETE FROM %s USING TIMESTAMP 35 WHERE pk = 1 AND ck > 1");
        assertLocalClusterings(false, 0, 1);
        assertLocalClusterings(true, 1, 0);

        execute("DELETE FROM %s USING TIMESTAMP 40 WHERE pk = 1 AND ck < 1");
        assertLocalClusterings(false, 1);
        assertLocalClusterings(true, 1);
    }

    private void assertLocalClusterings(boolean reversed, Integer... expected)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        ReadCommand cmd = SinglePartitionReadCommand.create(meta,
                                                            FBUtilities.nowInSeconds(),
                                                            ColumnFilter.all(meta),
                                                            RowFilter.none(),
                                                            DataLimits.NONE,
                                                            cfs.decorateKey(Int32Type.instance.decompose(1)),
                                                            new ClusteringIndexSliceFilter(Slices.ALL, reversed));
        List<Integer> clusterings = new ArrayList<>();
        try (ReadExecutionController controller = cmd.executionController(false);
             PartitionIterator partitions = TrieReadResult.single(cmd, meta, (TrieReadResponse.TrieDataResponse) TrieLocalReadExecutor.execute(cmd, cfs, controller)).toPartitionIterator())
        {
            while (partitions.hasNext())
            {
                try (RowIterator rows = partitions.next())
                {
                    while (rows.hasNext())
                        clusterings.add(Int32Type.instance.compose(rows.next().clustering().bufferAt(0)));
                }
            }
        }
        assertEquals("reversed=" + reversed, Arrays.asList(expected), clusterings);
    }

    @Test
    public void testStep2DeletionCheckWithConcurrentLiveAndDeletionWrites() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        int origBudget = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
        DatabaseDescriptor.setTrieReadExactTombstoneBudget(8);
        try
        {
            long now = FBUtilities.nowInSeconds();
            long nowLater = now + 3600L;

            // Populate enough deletions to force SUMMARIZED mode, plus targeted cell/liveness/static tombstones.
            for (int ck = 100; ck < 130; ck++)
                execute("DELETE FROM %s USING TIMESTAMP 500 WHERE pk = 1 AND ck = ?", ck);
            execute("UPDATE %s USING TIMESTAMP 400 SET v = NULL WHERE pk = 1 AND ck = 10");
            execute("UPDATE %s USING TTL 10 AND TIMESTAMP 400 SET v = 'exp' WHERE pk = 1 AND ck = 20");
            execute("INSERT INTO %s (pk, ck) VALUES (1, 30) USING TTL 10 AND TIMESTAMP 400");
            execute("UPDATE %s USING TIMESTAMP 400 SET s = NULL WHERE pk = 1");
            execute("UPDATE %s USING TIMESTAMP 200 SET v = NULL WHERE pk = 1 AND ck = 40");

            DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
            ReadCommand spCmd = SinglePartitionReadCommand.create(meta,
                                                                  nowLater,
                                                                  ColumnFilter.all(meta),
                                                                  RowFilter.none(),
                                                                  DataLimits.NONE,
                                                                  dk,
                                                                  new ClusteringIndexSliceFilter(Slices.ALL, false));
            TrieReadResponse.TrieDataResponse spStep1;
            try (ReadExecutionController controller = spCmd.executionController(false))
            {
                spStep1 = TrieLocalReadExecutor.executeData(spCmd, cfs, controller);
            }
            assertEquals(TrieSummaryMode.SUMMARIZED, spStep1.summaryMode());

            ReadCommand rangeCmd = PartitionRangeReadCommand.allDataRead(meta, nowLater);
            TrieReadResponse.TrieDataResponse rangeStep1;
            try (ReadExecutionController controller = rangeCmd.executionController(false))
            {
                rangeStep1 = TrieLocalReadExecutor.executeData(rangeCmd, cfs, controller);
            }
            assertEquals(TrieSummaryMode.SUMMARIZED, rangeStep1.summaryMode());

            ByteBuffer pkBuf = Int32Type.instance.decompose(1);
            byte[] pkPrefix = TrieReadMergeResolver.toOss50Bytes(dk);
            ColumnMetadata vCol = meta.getColumn(ByteBufferUtil.bytes("v"));
            ColumnMetadata sCol = meta.getColumn(ByteBufferUtil.bytes("s"));
            int vIdx = TrieBackedRow.columnIdsMap(meta.regularAndStaticColumns().regulars).getValue(vCol.name);
            int sIdx = TrieBackedRow.columnIdsMap(meta.regularAndStaticColumns().statics).getValue(sCol.name);

            byte[] ck10v = cellBytes(meta, 10, "v");
            byte[] ck20v = cellBytes(meta, 20, "v");
            byte[] ck30 = clusteringBytes(meta, 30);
            byte[] ck40v = cellBytes(meta, 40, "v");
            byte[] staticS = TrieReadMergeResolver.concat(
                TrieReadMergeResolver.toOss50Bytes(TrieBackedPartition.STATIC_CLUSTERING_PATH),
                TrieReadMergeResolver.toOss50Bytes(TrieBackedRow.encodeUnsignedInt(sIdx)));

            // 1. Pure live insert on an unrelated row keeps the view token stable and Step 2 still finds all deletions.
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, 999, 'live_unrelated') USING TIMESTAMP 600");
            TrieDeletionCheckRequest req = new TrieDeletionCheckRequest(
                meta.id,
                spStep1.tableSchemaVersion(),
                spStep1.viewGeneration,
                spStep1.truncateGeneration,
                nowLater,
                5000,
                TrieDeletionCheckRequest.FLAG_SINGLE_PARTITION,
                pkBuf,
                new ByteBuffer[]{ sCol.name.bytes },
                new int[]{ sIdx },
                new ByteBuffer[]{ vCol.name.bytes },
                new int[]{ vIdx },
                Arrays.asList(new TrieDeletionCheckRequest.Candidate(staticS, TrieDeletionCheckRequest.ENTRY_KIND_CELL, 100L),
                              new TrieDeletionCheckRequest.Candidate(ck10v, TrieDeletionCheckRequest.ENTRY_KIND_CELL, 100L),
                              new TrieDeletionCheckRequest.Candidate(ck20v, TrieDeletionCheckRequest.ENTRY_KIND_CELL, 100L),
                              new TrieDeletionCheckRequest.Candidate(ck30, TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS, 100L),
                              new TrieDeletionCheckRequest.Candidate(ck40v, TrieDeletionCheckRequest.ENTRY_KIND_CELL, 300L)));
            TrieDeletionCheckResponse rsp = TrieDeletionCheckExecutor.execute(req, cfs);
            assertEquals(TrieDeletionCheckResponse.Status.OK, rsp.status);
            assertEquals(4, rsp.results.size());
            assertEquals(TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE, rsp.results.get(0).resultKind);
            assertEquals(TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE, rsp.results.get(1).resultKind);
            assertEquals(TrieDeletionCheckResponse.KIND_EXPIRED_CELL, rsp.results.get(2).resultKind);
            assertEquals(TrieDeletionCheckResponse.KIND_EXPIRED_LIVENESS, rsp.results.get(3).resultKind);

            // 2. Pure live writes at equal timestamp cannot overwrite a tombstone or expired entry; Step 2 stays OK.
            execute("UPDATE %s USING TIMESTAMP 400 SET v = 'equal_ts' WHERE pk = 1 AND ck = 10");
            execute("UPDATE %s USING TIMESTAMP 400 SET v = 'equal_ts' WHERE pk = 1 AND ck = 20");
            execute("INSERT INTO %s (pk, ck) VALUES (1, 30) USING TIMESTAMP 400");
            execute("UPDATE %s USING TIMESTAMP 400 SET s = 'equal_ts' WHERE pk = 1");
            // Live write overwriting an older tombstone (ts=200) at ts=250 < minTs=300 still returns OK with no deletion.
            execute("UPDATE %s USING TIMESTAMP 250 SET v = 'below_min_ts' WHERE pk = 1 AND ck = 40");
            rsp = TrieDeletionCheckExecutor.execute(req, cfs);
            assertEquals(TrieDeletionCheckResponse.Status.OK, rsp.status);
            assertEquals(4, rsp.results.size());

            // 3. Pure live write overwriting a tombstone at ts >= minTs triggers VIEW_OR_CONCURRENT_WRITE_RETRY
            // on both single-partition and range Step-2 checks.
            execute("UPDATE %s USING TIMESTAMP 500 SET v = 'overwrote_tombstone' WHERE pk = 1 AND ck = 10");
            assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                         TrieDeletionCheckExecutor.execute(req, cfs).status);

            TrieDeletionCheckRequest rangeReq = new TrieDeletionCheckRequest(
                meta.id,
                rangeStep1.tableSchemaVersion(),
                rangeStep1.viewGeneration,
                rangeStep1.truncateGeneration,
                nowLater,
                5000,
                0,
                null,
                new ByteBuffer[0],
                new int[0],
                new ByteBuffer[]{ vCol.name.bytes },
                new int[]{ vIdx },
                Collections.singletonList(new TrieDeletionCheckRequest.Candidate(
                    TrieReadMergeResolver.concat(pkPrefix, ck10v), TrieDeletionCheckRequest.ENTRY_KIND_CELL, 100L)));
            assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                         TrieDeletionCheckExecutor.execute(rangeReq, cfs).status);

            // 4. Unrelated candidate (ck=20.v) still succeeds until a deletion or TTL write advances writeEpoch.
            TrieDeletionCheckRequest ck20RangeReq = new TrieDeletionCheckRequest(
                meta.id,
                rangeStep1.tableSchemaVersion(),
                rangeStep1.viewGeneration,
                rangeStep1.truncateGeneration,
                nowLater,
                5000,
                0,
                null,
                new ByteBuffer[0],
                new int[0],
                new ByteBuffer[]{ vCol.name.bytes },
                new int[]{ vIdx },
                Collections.singletonList(new TrieDeletionCheckRequest.Candidate(
                    TrieReadMergeResolver.concat(pkPrefix, ck20v), TrieDeletionCheckRequest.ENTRY_KIND_CELL, 100L)));
            TrieDeletionCheckResponse ck20Rsp = TrieDeletionCheckExecutor.execute(ck20RangeReq, cfs);
            assertEquals(TrieDeletionCheckResponse.Status.OK, ck20Rsp.status);
            assertEquals(1, ck20Rsp.results.size());
            assertEquals(TrieDeletionCheckResponse.KIND_EXPIRED_CELL, ck20Rsp.results.get(0).resultKind);

            // A concurrent TTL write anywhere in the partition bumps shard and partition write epochs -> retry.
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, 888, 'ttl') USING TTL 60 AND TIMESTAMP 700");
            assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                         TrieDeletionCheckExecutor.execute(ck20RangeReq, cfs).status);
        }
        finally
        {
            DatabaseDescriptor.setTrieReadExactTombstoneBudget(origBudget);
        }
    }

    @Test
    public void testStep2DeletionCheckForPartitionAbsentFromMemtableAtStep1() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableMetadata meta = cfs.metadata();
        int origBudget = DatabaseDescriptor.getTrieReadExactTombstoneBudget();
        DatabaseDescriptor.setTrieReadExactTombstoneBudget(8);
        try
        {
            long now = FBUtilities.nowInSeconds();

            for (int ck = 100; ck < 130; ck++)
                execute("DELETE FROM %s USING TIMESTAMP 500 WHERE pk = 1 AND ck = ?", ck);
            execute("UPDATE %s USING TIMESTAMP 400 SET v = NULL WHERE pk = 1 AND ck = 10");
            execute("UPDATE %s USING TIMESTAMP 400 SET v = NULL WHERE pk = 1 AND ck = 20");
            flush();

            DecoratedKey dk = meta.partitioner.decorateKey(Int32Type.instance.decompose(1));
            TrieMemtable mt = (TrieMemtable) cfs.getTracker().getView().getCurrentMemtable();
            assertEquals(0L, mt.partitionWriteEpoch(dk));

            ReadCommand spCmd = SinglePartitionReadCommand.create(meta,
                                                                  now,
                                                                  ColumnFilter.all(meta),
                                                                  RowFilter.none(),
                                                                  DataLimits.NONE,
                                                                  dk,
                                                                  new ClusteringIndexSliceFilter(Slices.ALL, false));
            TrieReadResponse.TrieDataResponse spStep1;
            try (ReadExecutionController controller = spCmd.executionController(false))
            {
                spStep1 = TrieLocalReadExecutor.executeData(spCmd, cfs, controller);
            }
            assertEquals(TrieSummaryMode.SUMMARIZED, spStep1.summaryMode());

            ReadCommand rangeCmd = PartitionRangeReadCommand.allDataRead(meta, now);
            TrieReadResponse.TrieDataResponse rangeStep1;
            try (ReadExecutionController controller = rangeCmd.executionController(false))
            {
                rangeStep1 = TrieLocalReadExecutor.executeData(rangeCmd, cfs, controller);
            }
            assertEquals(TrieSummaryMode.SUMMARIZED, rangeStep1.summaryMode());

            ByteBuffer pkBuf = Int32Type.instance.decompose(1);
            byte[] pkPrefix = TrieReadMergeResolver.toOss50Bytes(dk);
            ColumnMetadata vCol = meta.getColumn(ByteBufferUtil.bytes("v"));
            int vIdx = TrieBackedRow.columnIdsMap(meta.regularAndStaticColumns().regulars).getValue(vCol.name);
            byte[] ck10v = cellBytes(meta, 10, "v");
            byte[] ck20v = cellBytes(meta, 20, "v");

            // (a) Unrelated pure-live insert creates the partition in the memtable with writeEpoch == 0;
            // Step 2 still succeeds and returns the SSTable tombstones.
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, 999, 'live_new_part') USING TIMESTAMP 600");
            assertEquals(0L, mt.partitionWriteEpoch(dk));

            TrieDeletionCheckRequest spCk10Req = new TrieDeletionCheckRequest(
                meta.id,
                spStep1.tableSchemaVersion(),
                spStep1.viewGeneration,
                spStep1.truncateGeneration,
                now,
                5000,
                TrieDeletionCheckRequest.FLAG_SINGLE_PARTITION,
                pkBuf,
                new ByteBuffer[0],
                new int[0],
                new ByteBuffer[]{ vCol.name.bytes },
                new int[]{ vIdx },
                Collections.singletonList(new TrieDeletionCheckRequest.Candidate(ck10v, TrieDeletionCheckRequest.ENTRY_KIND_CELL, 100L)));
            TrieDeletionCheckResponse spCk10Rsp = TrieDeletionCheckExecutor.execute(spCk10Req, cfs);
            assertEquals(TrieDeletionCheckResponse.Status.OK, spCk10Rsp.status);
            assertEquals(1, spCk10Rsp.results.size());
            assertEquals(TrieDeletionCheckResponse.KIND_CELL_TOMBSTONE, spCk10Rsp.results.get(0).resultKind);
            assertEquals(400L, spCk10Rsp.results.get(0).timestamp);

            TrieDeletionCheckRequest rangeCk10Req = new TrieDeletionCheckRequest(
                meta.id,
                rangeStep1.tableSchemaVersion(),
                rangeStep1.viewGeneration,
                rangeStep1.truncateGeneration,
                now,
                5000,
                0,
                null,
                new ByteBuffer[0],
                new int[0],
                new ByteBuffer[]{ vCol.name.bytes },
                new int[]{ vIdx },
                Collections.singletonList(new TrieDeletionCheckRequest.Candidate(
                    TrieReadMergeResolver.concat(pkPrefix, ck10v), TrieDeletionCheckRequest.ENTRY_KIND_CELL, 100L)));
            TrieDeletionCheckResponse rangeCk10Rsp = TrieDeletionCheckExecutor.execute(rangeCk10Req, cfs);
            assertEquals(TrieDeletionCheckResponse.Status.OK, rangeCk10Rsp.status);
            assertEquals(1, rangeCk10Rsp.results.size());
            assertEquals(400L, rangeCk10Rsp.results.get(0).timestamp);

            // (b) Newer pure-live write to candidate ck=10 triggers VIEW_OR_CONCURRENT_WRITE_RETRY.
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, 10, 'overwrote_sstable_tombstone') USING TIMESTAMP 500");
            assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                         TrieDeletionCheckExecutor.execute(spCk10Req, cfs).status);
            assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                         TrieDeletionCheckExecutor.execute(rangeCk10Req, cfs).status);

            // (c) Unrelated candidate ck=20 still returns OK until a deletion advances writeEpoch -> retry.
            TrieDeletionCheckRequest spCk20Req = new TrieDeletionCheckRequest(
                meta.id,
                spStep1.tableSchemaVersion(),
                spStep1.viewGeneration,
                spStep1.truncateGeneration,
                now,
                5000,
                TrieDeletionCheckRequest.FLAG_SINGLE_PARTITION,
                pkBuf,
                new ByteBuffer[0],
                new int[0],
                new ByteBuffer[]{ vCol.name.bytes },
                new int[]{ vIdx },
                Collections.singletonList(new TrieDeletionCheckRequest.Candidate(ck20v, TrieDeletionCheckRequest.ENTRY_KIND_CELL, 100L)));
            TrieDeletionCheckRequest rangeCk20Req = new TrieDeletionCheckRequest(
                meta.id,
                rangeStep1.tableSchemaVersion(),
                rangeStep1.viewGeneration,
                rangeStep1.truncateGeneration,
                now,
                5000,
                0,
                null,
                new ByteBuffer[0],
                new int[0],
                new ByteBuffer[]{ vCol.name.bytes },
                new int[]{ vIdx },
                Collections.singletonList(new TrieDeletionCheckRequest.Candidate(
                    TrieReadMergeResolver.concat(pkPrefix, ck20v), TrieDeletionCheckRequest.ENTRY_KIND_CELL, 100L)));
            assertEquals(TrieDeletionCheckResponse.Status.OK, TrieDeletionCheckExecutor.execute(spCk20Req, cfs).status);
            assertEquals(TrieDeletionCheckResponse.Status.OK, TrieDeletionCheckExecutor.execute(rangeCk20Req, cfs).status);

            execute("DELETE FROM %s USING TIMESTAMP 700 WHERE pk = 1 AND ck = 888");
            assertTrue(mt.partitionWriteEpoch(dk) > 0L);
            assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                         TrieDeletionCheckExecutor.execute(spCk20Req, cfs).status);
            assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                         TrieDeletionCheckExecutor.execute(rangeCk20Req, cfs).status);
        }
        finally
        {
            DatabaseDescriptor.setTrieReadExactTombstoneBudget(origBudget);
        }
    }

    private static byte[] cellBytes(TableMetadata meta, int ck, String colName)
    {
        byte[] rowPrefix = clusteringBytes(meta, ck);
        ColumnMetadata col = meta.getColumn(ByteBuffer.wrap(colName.getBytes()));
        int colIdx = TrieBackedRow.columnIdsMap(meta.regularAndStaticColumns().regulars).getValue(col.name);
        byte[] colBytes = TrieReadMergeResolver.toOss50Bytes(TrieBackedRow.encodeUnsignedInt(colIdx));
        return TrieReadMergeResolver.concat(rowPrefix, colBytes);
    }
}
