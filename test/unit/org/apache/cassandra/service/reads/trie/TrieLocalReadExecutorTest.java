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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class TrieLocalReadExecutorTest extends CQLTester
{
    private static final String SAVED_STORAGE_COMPAT_MODE = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getString();
    private static SSTableFormat<?, ?> savedFormat;

    @BeforeClass
    public static void configureTrieTable()
    {
        CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(StorageCompatibilityMode.NONE.name());
        DatabaseDescriptor.daemonInitialization();
        savedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(DatabaseDescriptor.getSSTableFormats().get(TrieTableFormat.NAME));
    }

    @AfterClass
    public static void restoreFormat()
    {
        if (savedFormat != null)
            DatabaseDescriptor.setSelectedSSTableFormat(savedFormat);
        if (SAVED_STORAGE_COMPAT_MODE != null)
            CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(SAVED_STORAGE_COMPAT_MODE);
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
            assertTrue(exactRsp.deletionSummary.exactDeletionTrieBytes.length > 0);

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
        UUID schemaVer = step1Rsp.tableSchemaVersion;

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
            rsp.tableSchemaVersion,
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
    public void testDroppedAndReAddedColumnAndMixedSstableFormats() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a text, b text, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        execute("INSERT INTO %s (pk, ck, a, b) VALUES (1, 1, 'old-a', 'b1') USING TIMESTAMP 100");
        flush();

        alterTable("ALTER TABLE %s DROP a");
        alterTable("ALTER TABLE %s ADD a text");
        execute("INSERT INTO %s (pk, ck, a, b) VALUES (1, 2, 'new-a', 'b2') USING TIMESTAMP 200");

        TableMetadata meta = cfs.metadata();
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
        assertEquals(2, rsp.rowCount);
        assertEquals(TrieSummaryMode.EXACT, rsp.summaryMode());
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

    private static byte[] clusteringBytes(TableMetadata meta, int ck)
    {
        Clustering<?> clustering = Clustering.make(Int32Type.instance.decompose(ck));
        return TrieReadMergeResolver.toOss50Bytes(meta.comparator.asByteComparable(clustering));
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

    private static byte[] cellBytes(TableMetadata meta, int ck, String colName)
    {
        byte[] rowPrefix = clusteringBytes(meta, ck);
        ColumnMetadata col = meta.getColumn(ByteBuffer.wrap(colName.getBytes()));
        int colIdx = TrieBackedRow.columnIdsMap(meta.regularAndStaticColumns().regulars).getValue(col.name);
        byte[] colBytes = TrieReadMergeResolver.toOss50Bytes(TrieBackedRow.encodeUnsignedInt(colIdx));
        return TrieReadMergeResolver.concat(rowPrefix, colBytes);
    }
}
