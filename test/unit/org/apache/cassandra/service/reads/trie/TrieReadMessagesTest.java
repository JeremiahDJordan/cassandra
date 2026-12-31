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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Random;
import java.util.UUID;

import com.dynatrace.hash4j.hashing.HashValue128;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.BufferCellData;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class TrieReadMessagesTest
{
    private static final String KEYSPACE = "trie_read_messages";
    private static final String TABLE = "t";

    /// A live trie holding only a partition marker at its root.
    private static byte[] LIVE_TRIE;

    @BeforeClass
    public static void setupDD()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        LIVE_TRIE = partitionMarkerTrie();
    }

    private static List<TrieReadResponse.ExactDeletion> exactDeletions(long localDeletionTime)
    {
        List<TrieReadResponse.ExactDeletion> deletions = new ArrayList<>();
        for (TrieTombstoneMarker.Kind kind : EnumSet.complementOf(EnumSet.of(TrieTombstoneMarker.Kind.CELL)))
            deletions.add(new TrieReadResponse.ExactDeletion(TrieTombstoneMarker.covering(700L + kind.ordinal(), localDeletionTime, kind),
                                                             kind == TrieTombstoneMarker.Kind.PARTITION ? new byte[0] : new byte[]{ 0x40, (byte) kind.ordinal() },
                                                             kind == TrieTombstoneMarker.Kind.RANGE ? new byte[]{ 0x41 } : null));
        return deletions;
    }

    @Test
    public void testTrieReadResponseExactAndSummarizedAndDigestRoundTrip() throws Exception
    {
        int ver = MessagingService.VERSION_DS_23;
        UUID schemaVer = UUID.randomUUID();
        EncodingStats liveStats = new EncodingStats(1000L, 2000L, 60);
        {
            // The local deletion time of a deletion is not part of the digest.
            List<TrieReadResponse.ExactDeletion> deletions1 = exactDeletions(1600L);
            List<TrieReadResponse.ExactDeletion> deletions2 = exactDeletions(1700L);
            List<TrieReadResponse.OmittedLiveEntry> omitted = Collections.singletonList(
                new TrieReadResponse.OmittedLiveEntry(new byte[]{ 0x40, 0x02, 0x00 },
                                                      TrieReadResponse.OMITTED_EXPIRED_CELL,
                                                      800L,
                                                      1800L,
                                                      30,
                                                      ByteBufferUtil.bytes("val")));

            TrieReadResponse.TrieDataResponse rsp1 = TrieReadResponse.TrieDataResponse.builder()
                .flags(TrieReadResponse.FLAG_SINGLE_PARTITION | TrieReadResponse.FLAG_SUMMARY_IS_EXACT)
                .tableSchemaVersion(schemaVer)
                .generations(11L, 2L)
                .rowCount(1)
                .logicalLiveDataSize(42L)
                .singlePartitionKey(ByteBufferUtil.bytes("pk1"))
                .lastRow(null, new byte[]{ 0x40, 0x01 })
                .liveEncodingStats(liveStats)
                .regularColumns(new ByteBuffer[]{ ByteBufferUtil.bytes("v") }, new int[]{ 0 })
                .liveTrie(LIVE_TRIE, LIVE_TRIE.length)
                .deletionSummary(TrieReadResponse.DeletionSummary.exact(deletions1, omitted))
                .build();

            TrieReadResponse.TrieDataResponse rsp2 = TrieReadResponse.TrieDataResponse.builder()
                .flags(TrieReadResponse.FLAG_SINGLE_PARTITION | TrieReadResponse.FLAG_SUMMARY_IS_EXACT)
                .tableSchemaVersion(schemaVer)
                .generations(12L, 2L)
                .rowCount(1)
                .logicalLiveDataSize(42L)
                .singlePartitionKey(ByteBufferUtil.bytes("pk1"))
                .lastRow(null, new byte[]{ 0x40, 0x01 })
                .liveEncodingStats(liveStats)
                .regularColumns(new ByteBuffer[]{ ByteBufferUtil.bytes("v") }, new int[]{ 0 })
                .liveTrie(LIVE_TRIE, LIVE_TRIE.length)
                .deletionSummary(TrieReadResponse.DeletionSummary.exact(deletions2, omitted))
                .build();

            assertEquals("Canonical digests must match across differing tombstone localDeletionTime",
                         rsp1.digest(), rsp2.digest());

            // Differing tableSchemaVersion must force a digest mismatch so coordinator reconciles under its schema.
            TrieReadResponse.TrieDataResponse rspDiffSchema = TrieReadResponse.TrieDataResponse.builder()
                .flags(TrieReadResponse.FLAG_SINGLE_PARTITION | TrieReadResponse.FLAG_SUMMARY_IS_EXACT)
                .tableSchemaVersion(UUID.randomUUID())
                .generations(11L, 2L)
                .rowCount(1)
                .logicalLiveDataSize(42L)
                .singlePartitionKey(ByteBufferUtil.bytes("pk1"))
                .lastRow(null, new byte[]{ 0x40, 0x01 })
                .liveEncodingStats(liveStats)
                .regularColumns(new ByteBuffer[]{ ByteBufferUtil.bytes("v") }, new int[]{ 0 })
                .liveTrie(LIVE_TRIE, LIVE_TRIE.length)
                .deletionSummary(TrieReadResponse.DeletionSummary.exact(deletions1, omitted))
                .build();
            assertNotEquals("Differing schema version must change canonical digest", rsp1.digest(), rspDiffSchema.digest());

            // Round-trip EXACT response and verify serializedSize matches exact bytes written.
            long activeBefore = RefCountedTrieBuffer.activePooledCount();
            TrieReadResponse.TrieDataResponse decoded = (TrieReadResponse.TrieDataResponse) roundTrip(rsp1, ver);
            try
            {
                assertTrue(decoded.liveTrieBuffer().isDirect());
                assertEquals(TrieSummaryMode.EXACT, decoded.summaryMode());
                assertEquals(rsp1.digest(), decoded.digest());
                assertEquals(11L, decoded.viewGeneration);
                assertEquals(2L, decoded.truncateGeneration);
                assertArrayEquals(new byte[]{ 0x40, 0x01 }, decoded.lastClusteringPath);
                assertEquals(deletions1.size(), decoded.deletionSummary.exactDeletions.size());
                for (int i = 0; i < deletions1.size(); i++)
                {
                    TrieReadResponse.ExactDeletion expected = deletions1.get(i);
                    TrieReadResponse.ExactDeletion actual = decoded.deletionSummary.exactDeletions.get(i);
                    assertEquals(expected.deletion, actual.deletion);
                    assertEquals(expected.deletion.deletionKind(), actual.deletion.deletionKind());
                    assertArrayEquals(expected.path, actual.path);
                    assertArrayEquals(expected.rangeEnd, actual.rangeEnd);
                }
                assertEquals(1, decoded.deletionSummary.exactOmittedEntries.size());
                assertEquals(1800L, decoded.deletionSummary.exactOmittedEntries.get(0).localDeletionTime);
            }
            finally
            {
                decoded.release();
            }

            // Round-trip TrieDigestResponse.
            TrieReadResponse.TrieDigestResponse digestRsp = rsp1.toDigestResponse();
            TrieReadResponse.TrieDigestResponse decodedDigest = (TrieReadResponse.TrieDigestResponse) roundTrip(digestRsp, ver);
            assertTrue(decodedDigest.isDigestResponse());
            assertEquals(TrieSummaryMode.EXACT, decodedDigest.summaryMode());
            assertEquals(rsp1.digest(), decodedDigest.digest());

            // Round-trip SUMMARIZED response with truncated partitions and potentially deleted spans.
            TrieReadResponse.TrieDataResponse sumRsp = TrieReadResponse.TrieDataResponse.builder()
                .flags(TrieReadResponse.FLAG_HAS_MORE_DATA)
                .tableSchemaVersion(schemaVer)
                .generations(15L, 3L)
                .rowCount(2)
                .logicalLiveDataSize(120L)
                .lastRow(ByteBufferUtil.bytes("pk2"), new byte[]{ 0x40, 0x05 })
                .truncatedPartitions(Collections.singletonList(new TrieReadResponse.TruncatedPartition(ByteBufferUtil.bytes("pk1"), new byte[]{ 0x40, 0x03 })))
                .liveEncodingStats(liveStats)
                .staticColumns(new ByteBuffer[]{ ByteBufferUtil.bytes("s") }, new int[]{ 0 })
                .regularColumns(new ByteBuffer[]{ ByteBufferUtil.bytes("v") }, new int[]{ 0 })
                .liveTrie(LIVE_TRIE, LIVE_TRIE.length)
                .deletionSummary(TrieReadResponse.DeletionSummary.summarized(Collections.singletonList(
                    new TrieReadResponse.PotentiallyDeletedSpan(new byte[]{ 0x10 },
                                                                new byte[]{ 0x20 },
                                                                999L,
                                                                (byte) (TrieReadResponse.SPAN_FLAG_STATIC_OR_PARTITION | TrieReadResponse.SPAN_FLAG_HAS_CELL_OR_EXPIRING)))))
                .build();
            TrieReadResponse.TrieDataResponse decodedSum = (TrieReadResponse.TrieDataResponse) roundTrip(sumRsp, ver);
            try
            {
                assertEquals(TrieSummaryMode.SUMMARIZED, decodedSum.summaryMode());
                assertTrue(decodedSum.hasMoreData());
                assertEquals(1, decodedSum.truncatedPartitions.size());
                assertEquals(1, decodedSum.deletionSummary.spans.size());
                assertEquals(999L, decodedSum.deletionSummary.spans.get(0).maxDeletionOrExpiringTs);
                assertNotEquals(rsp1.digest(), decodedSum.digest());
            }
            finally
            {
                decodedSum.release();
            }
            assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());
        }
    }

    @Test
    public void testLastClusteringPathRoundTrip() throws Exception
    {
        for (byte[] path : new byte[][]{ null, {}, { 0x40 }, new byte[200] })
        {
            TrieReadResponse.TrieDataResponse decoded = (TrieReadResponse.TrieDataResponse) roundTrip(
                TrieReadResponse.TrieDataResponse.builder()
                                                 .tableSchemaVersion(UUID.randomUUID())
                                                 .rowCount(1)
                                                 .lastRow(ByteBufferUtil.bytes("pk"), path)
                                                 .liveTrie(LIVE_TRIE, LIVE_TRIE.length)
                                                 .deletionSummary(TrieReadResponse.DeletionSummary.summarized(Collections.emptyList()))
                                                 .build(),
                MessagingService.VERSION_DS_23);
            try
            {
                assertArrayEquals(path, decoded.lastClusteringPath);
            }
            finally
            {
                decoded.release();
            }
        }
    }

    @Test
    public void testDeletionCheckRequestAndResponseRoundTrip() throws IOException
    {
        int ver = MessagingService.VERSION_DS_23;
        TrieDeletionCheckRequest req = new TrieDeletionCheckRequest(
            TableId.generate(),
            UUID.randomUUID(),
            42L,
            7L,
            1700000000L,
            4500,
            TrieDeletionCheckRequest.FLAG_SINGLE_PARTITION | TrieDeletionCheckRequest.FLAG_INCLUDE_REPAIR_DATA,
            ByteBufferUtil.bytes("pk1"),
            new ByteBuffer[]{ ByteBufferUtil.bytes("s") },
            new int[]{ 0 },
            new ByteBuffer[]{ ByteBufferUtil.bytes("a"), ByteBufferUtil.bytes("b") },
            new int[]{ 0, 1 },
            Arrays.asList(new TrieDeletionCheckRequest.Candidate(new byte[]{ 0x40, 0x01 }, TrieDeletionCheckRequest.ENTRY_KIND_LIVENESS, 100L),
                          new TrieDeletionCheckRequest.Candidate(new byte[]{ 0x40, 0x01, 0x00 }, TrieDeletionCheckRequest.ENTRY_KIND_CELL, 150L)));

        byte[] reqBytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TrieDeletionCheckRequest.serializer.serialize(req, out, ver);
            reqBytes = out.toByteArray();
        }
        assertEquals(reqBytes.length, TrieDeletionCheckRequest.serializer.serializedSize(req, ver));
        TrieDeletionCheckRequest decodedReq;
        try (DataInputBuffer in = new DataInputBuffer(reqBytes))
        {
            decodedReq = TrieDeletionCheckRequest.serializer.deserialize(in, ver);
        }
        assertEquals(req.tableId, decodedReq.tableId);
        assertEquals(42L, decodedReq.expectedViewGeneration);
        assertEquals(4500, decodedReq.remainingTimeoutMs);
        assertEquals(2, decodedReq.candidates.size());
        assertEquals(150L, decodedReq.candidates.get(1).minTimestampOfInterest);

        TrieDeletionCheckResponse rsp = TrieDeletionCheckResponse.ok(Arrays.asList(
            new TrieDeletionCheckResponse.Result(0, TrieDeletionCheckResponse.KIND_RANGE_DELETION, 200L, 1700000000L, 0, null, new byte[]{ 0x38 }, new byte[]{ 0x48 }),
            new TrieDeletionCheckResponse.Result(1, TrieDeletionCheckResponse.KIND_EXPIRED_CELL, 250L, 1700000001L, 60, ByteBufferUtil.bytes("old"), null, null)));

        byte[] rspBytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TrieDeletionCheckResponse.serializer.serialize(rsp, out, ver);
            rspBytes = out.toByteArray();
        }
        assertEquals(rspBytes.length, TrieDeletionCheckResponse.serializer.serializedSize(rsp, ver));
        TrieDeletionCheckResponse decodedRsp;
        try (DataInputBuffer in = new DataInputBuffer(rspBytes))
        {
            decodedRsp = TrieDeletionCheckResponse.serializer.deserialize(in, ver);
        }
        assertEquals(TrieDeletionCheckResponse.Status.OK, decodedRsp.status);
        assertEquals(2, decodedRsp.results.size());
        assertArrayEquals(new byte[]{ 0x38 }, decodedRsp.results.get(0).rangeStartBound);
        assertEquals(ByteBufferUtil.bytes("old"), decodedRsp.results.get(1).valueBytes);

        // Retry status round-trip.
        TrieDeletionCheckResponse retry = TrieDeletionCheckResponse.retry(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY);
        byte[] retryBytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TrieDeletionCheckResponse.serializer.serialize(retry, out, ver);
            retryBytes = out.toByteArray();
        }
        assertEquals(retryBytes.length, TrieDeletionCheckResponse.serializer.serializedSize(retry, ver));
        try (DataInputBuffer in = new DataInputBuffer(retryBytes))
        {
            assertEquals(TrieDeletionCheckResponse.Status.VIEW_OR_CONCURRENT_WRITE_RETRY,
                         TrieDeletionCheckResponse.serializer.deserialize(in, ver).status);
        }
    }

    @Test
    public void testRefCountedTrieBufferLifecycle() throws IOException
    {
        long activeBefore = RefCountedTrieBuffer.activePooledCount();
        byte[] payload = new byte[]{ 10, 20, 30, 40, 50 };
        RefCountedTrieBuffer buf;
        try (DataInputBuffer in = new DataInputBuffer(payload))
        {
            buf = RefCountedTrieBuffer.readPooled(in, payload.length);
        }
        assertTrue(buf.isPooled());
        assertTrue(buf.buffer().isDirect());
        assertEquals(activeBefore + 1, RefCountedTrieBuffer.activePooledCount());
        assertArrayEquals(payload, buf.copyToByteArray());

        buf.retain();
        assertEquals(2, buf.refCount());
        buf.release();
        assertEquals(1, buf.refCount());
        assertEquals(activeBefore + 1, RefCountedTrieBuffer.activePooledCount());
        buf.release();
        assertEquals(activeBefore, RefCountedTrieBuffer.activePooledCount());

        try
        {
            buf.buffer();
            throw new AssertionError("Expected IllegalStateException after final release");
        }
        catch (IllegalStateException expected)
        {
            // expected
        }
        try
        {
            buf.release();
            throw new AssertionError("Expected IllegalStateException on double release");
        }
        catch (IllegalStateException expected)
        {
            // expected
        }
    }

    @Test
    public void testTrieReadCommandRoundTripAndUnknownFlags() throws IOException
    {
        int version = MessagingService.VERSION_DS_23;
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
        ReadCommand read = SinglePartitionReadCommand.fullPartitionRead(table, 1000, table.partitioner.decorateKey(ByteBufferUtil.bytes("key")));
        UUID schemaVersion = TrieReadMergeResolver.tableSchemaVersion(table);
        for (TrieReadCommand.ResponseUse use : TrieReadCommand.ResponseUse.values())
        {
            TrieReadCommand command = new TrieReadCommand(read, use, schemaVersion);
            byte[] bytes;
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                TrieReadCommand.serializer.serialize(command, out, version);
                bytes = out.toByteArray();
            }
            assertEquals(bytes.length, TrieReadCommand.serializer.serializedSize(command, version));
            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                TrieReadCommand decoded = TrieReadCommand.serializer.deserialize(in, version);
                assertEquals(use, decoded.responseUse);
                assertEquals(schemaVersion, decoded.schemaVersion);
                assertEquals(read.toCQLString(Redaction.NONE), decoded.command.toCQLString(Redaction.NONE));
            }

            bytes[0] |= 0x40;
            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                assertThrows(IOException.class, () -> TrieReadCommand.serializer.deserialize(in, version));
            }
        }
    }

    @Test
    public void testResponseWithoutColumnsRoundTrip() throws Exception
    {
        TableMetadata table = TableMetadata.builder("ks", "t")
                                           .addPartitionKeyColumn("pk", Int32Type.instance)
                                           .addClusteringColumn("ck", Int32Type.instance)
                                           .addStaticColumn("s", Int32Type.instance)
                                           .addRegularColumn("a", Int32Type.instance)
                                           .addRegularColumn("b", Int32Type.instance)
                                           .build();
        TrieReadResponse.TrieDataResponse rsp = TrieReadResponse.TrieDataResponse.builder()
            .flags(TrieReadResponse.FLAG_SCHEMA_MATCHED | TrieReadResponse.FLAG_SUMMARY_IS_EXACT)
            .tableSchemaVersion(TrieReadMergeResolver.tableSchemaVersion(table))
            .rowCount(1)
            .lastRow(ByteBufferUtil.bytes("pk"), new byte[]{ 0x40 })
            .liveTrie(LIVE_TRIE, LIVE_TRIE.length)
            .build();
        TrieReadResponse.TrieDataResponse decoded = (TrieReadResponse.TrieDataResponse) roundTrip(rsp, MessagingService.VERSION_DS_23);
        try
        {
            decoded.withMetadata(table);
            assertTrue(decoded.hasSchemaOf(table));
            assertEquals(rsp.digest(), decoded.digest());
            assertEquals(0, decoded.columnIndex(table.getColumn(ByteBufferUtil.bytes("s"))));
            assertEquals(1, decoded.columnIndex(table.getColumn(ByteBufferUtil.bytes("b"))));
            assertEquals(-1, decoded.columnIndex(ColumnMetadata.regularColumn("ks", "t", "c", Int32Type.instance)));
        }
        finally
        {
            decoded.release();
        }
    }

    @Test
    public void testLiveDigestAccumulatorBufferParityAndReentrancy()
    {
        UUID schemaVersion = UUID.randomUUID();
        int[] sizes = new int[]{ 0, 1, 7, 8, 15, 16, 31, 32, 63, 64, 128, 255, 256, 257, 512, 1024 };
        Random random = new Random(0x5EED1234L);

        for (int size : sizes)
        {
            byte[] payload = new byte[size];
            random.nextBytes(payload);
            int padLeft = 13;
            int padRight = 11;

            ByteBuffer heapBe = ByteBuffer.wrap(payload).order(ByteOrder.BIG_ENDIAN);
            ByteBuffer heapLe = ByteBuffer.wrap(payload).order(ByteOrder.LITTLE_ENDIAN);

            byte[] paddedHeap = new byte[padLeft + size + padRight];
            random.nextBytes(paddedHeap);
            System.arraycopy(payload, 0, paddedHeap, padLeft, size);
            ByteBuffer slicedHeapBe = ByteBuffer.wrap(paddedHeap, padLeft, size).slice().order(ByteOrder.BIG_ENDIAN);
            ByteBuffer slicedHeapLe = ByteBuffer.wrap(paddedHeap, padLeft, size).slice().order(ByteOrder.LITTLE_ENDIAN);
            ByteBuffer offsetHeapRoBe = ByteBuffer.wrap(paddedHeap, padLeft, size).asReadOnlyBuffer().order(ByteOrder.BIG_ENDIAN);
            ByteBuffer offsetHeapRoLe = ByteBuffer.wrap(paddedHeap, padLeft, size).asReadOnlyBuffer().order(ByteOrder.LITTLE_ENDIAN);

            ByteBuffer directBe = ByteBuffer.allocateDirect(size).order(ByteOrder.BIG_ENDIAN);
            directBe.put(payload).flip();
            ByteBuffer directLe = directBe.duplicate().order(ByteOrder.LITTLE_ENDIAN);
            ByteBuffer directRoBe = directBe.asReadOnlyBuffer().order(ByteOrder.BIG_ENDIAN);
            ByteBuffer directRoLe = directBe.asReadOnlyBuffer().order(ByteOrder.LITTLE_ENDIAN);

            ByteBuffer paddedDirect = ByteBuffer.allocateDirect(padLeft + size + padRight);
            paddedDirect.put(paddedHeap).flip();
            paddedDirect.position(padLeft).limit(padLeft + size);
            ByteBuffer slicedDirectBe = paddedDirect.slice().order(ByteOrder.BIG_ENDIAN);
            ByteBuffer slicedDirectLe = paddedDirect.slice().order(ByteOrder.LITTLE_ENDIAN);
            ByteBuffer slicedDirectRoBe = paddedDirect.slice().asReadOnlyBuffer().order(ByteOrder.BIG_ENDIAN);
            ByteBuffer slicedDirectRoLe = paddedDirect.slice().asReadOnlyBuffer().order(ByteOrder.LITTLE_ENDIAN);

            HashValue128 expected = digestSingleCell(schemaVersion, heapBe);
            ByteBuffer[] variants = new ByteBuffer[]{
                heapLe, slicedHeapBe, slicedHeapLe, offsetHeapRoBe, offsetHeapRoLe,
                directBe, directLe, directRoBe, directRoLe,
                slicedDirectBe, slicedDirectLe, slicedDirectRoBe, slicedDirectRoLe
            };
            for (int v = 0; v < variants.length; v++)
            {
                assertEquals("Digest mismatch for size=" + size + " variant=" + v,
                             expected,
                             digestSingleCell(schemaVersion, variants[v]));
            }
        }

        // Reentrant nested accumulators on the same thread must produce independent, exact digests.
        byte[] outerVal1 = new byte[73];
        byte[] outerVal2 = new byte[129];
        byte[] innerVal = new byte[300];
        random.nextBytes(outerVal1);
        random.nextBytes(outerVal2);
        random.nextBytes(innerVal);

        TrieReadResponse.LiveDigestAccumulator expectedOuterAcc = new TrieReadResponse.LiveDigestAccumulator();
        addRowAndCells(expectedOuterAcc, new byte[]{ 0x40, 0x01 }, outerVal1, outerVal2);
        HashValue128 expectedOuter = expectedOuterAcc.finish(schemaVersion, false, 1, TrieReadResponse.DeletionSummary.NONE);

        HashValue128 expectedInner = digestSingleCell(schemaVersion, ByteBuffer.wrap(innerVal));

        TrieReadResponse.LiveDigestAccumulator outer = new TrieReadResponse.LiveDigestAccumulator();
        outer.add(null, new byte[0], 0, TrieBackedPartition.PARTITION_MARKER);
        outer.add(null, new byte[]{ 0x40, 0x01 }, 2, LivenessInfo.create(100L, 1000L));
        outer.add(null, new byte[]{ 0x40, 0x01, 0x00 }, 3, liveCell(100L, ByteBuffer.wrap(outerVal1)));

        TrieReadResponse.LiveDigestAccumulator inner = new TrieReadResponse.LiveDigestAccumulator();
        inner.add(null, new byte[0], 0, TrieBackedPartition.PARTITION_MARKER);
        inner.add(null, new byte[]{ 0x40, 0x02 }, 2, LivenessInfo.create(200L, 2000L));
        inner.add(null, new byte[]{ 0x40, 0x02, 0x00 }, 3, liveCell(200L, ByteBuffer.wrap(innerVal)));
        HashValue128 actualInner = inner.finish(schemaVersion, false, 1, TrieReadResponse.DeletionSummary.NONE);

        outer.add(null, new byte[]{ 0x40, 0x01, 0x01 }, 3, liveCell(101L, ByteBuffer.wrap(outerVal2)));
        HashValue128 actualOuter = outer.finish(schemaVersion, false, 1, TrieReadResponse.DeletionSummary.NONE);

        assertEquals(expectedInner, actualInner);
        assertEquals(expectedOuter, actualOuter);

        // Abandoning an accumulator before finish() must not pollute subsequent accumulators on this thread.
        TrieReadResponse.LiveDigestAccumulator abandoned = new TrieReadResponse.LiveDigestAccumulator();
        abandoned.add(null, new byte[0], 0, TrieBackedPartition.PARTITION_MARKER);
        abandoned.add(null, new byte[]{ 0x40, 0x09 }, 2, LivenessInfo.create(999L, 999L));
        assertEquals(expectedInner, digestSingleCell(schemaVersion, ByteBuffer.wrap(innerVal)));
    }

    private static BufferCellData liveCell(long timestamp, ByteBuffer value)
    {
        return new BufferCellData(value, timestamp, CellData.NO_DELETION_TIME, CellData.NO_TTL, false);
    }

    private static HashValue128 digestSingleCell(UUID schemaVersion, ByteBuffer value)
    {
        TrieReadResponse.LiveDigestAccumulator acc = new TrieReadResponse.LiveDigestAccumulator();
        acc.add(null, new byte[0], 0, TrieBackedPartition.PARTITION_MARKER);
        acc.add(null, new byte[]{ 0x40, 0x02 }, 2, LivenessInfo.create(200L, 2000L));
        acc.add(null, new byte[]{ 0x40, 0x02, 0x00 }, 3, liveCell(200L, value));
        return acc.finish(schemaVersion, false, 1, TrieReadResponse.DeletionSummary.NONE);
    }

    private static void addRowAndCells(TrieReadResponse.LiveDigestAccumulator acc, byte[] rowKey, byte[] v1, byte[] v2)
    {
        acc.add(null, new byte[0], 0, TrieBackedPartition.PARTITION_MARKER);
        acc.add(null, rowKey, rowKey.length, LivenessInfo.create(100L, 1000L));
        byte[] c1 = Arrays.copyOf(rowKey, rowKey.length + 1);
        c1[rowKey.length] = 0x00;
        byte[] c2 = Arrays.copyOf(rowKey, rowKey.length + 1);
        c2[rowKey.length] = 0x01;
        acc.add(null, c1, c1.length, liveCell(100L, ByteBuffer.wrap(v1)));
        acc.add(null, c2, c2.length, liveCell(101L, ByteBuffer.wrap(v2)));
    }

    private static TrieReadResponse roundTrip(TrieReadResponse rsp, int version) throws IOException
    {
        byte[] bytes;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            TrieReadResponse.serializer.serialize(rsp, out, version);
            bytes = out.toByteArray();
        }
        assertEquals(bytes.length, TrieReadResponse.serializer.serializedSize(rsp, version));
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            return TrieReadResponse.serializer.deserialize(in, version);
        }
    }

    private static byte[] partitionMarkerTrie()
    {
        try (DataOutputBuffer out = new DataOutputBuffer();
             ForwardOnDiskTrieWriter<Object> writer = new ForwardOnDiskTrieWriter<>(out, (o, v) -> o.writeByte(TrieTableSerDe.TYPE_PARTITION_MARKER)))
        {
            writer.add(new byte[0], 0, TrieBackedPartition.PARTITION_MARKER);
            writer.finish();
            return out.toByteArray();
        }
        catch (IOException e)
        {
            throw new AssertionError(e);
        }
    }
}
