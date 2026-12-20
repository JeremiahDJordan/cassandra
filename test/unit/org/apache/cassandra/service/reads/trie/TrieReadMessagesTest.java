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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.io.sstable.format.trie.TrieTableSerDe;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class TrieReadMessagesTest
{
    /// A live trie holding only a partition marker at its root.
    private static byte[] LIVE_TRIE;

    @BeforeClass
    public static void setupDD()
    {
        DatabaseDescriptor.daemonInitialization();
        LIVE_TRIE = partitionMarkerTrie();
    }

    @Test
    public void testTrieReadResponseExactAndSummarizedAndDigestRoundTrip() throws Exception
    {
        int ver = MessagingService.VERSION_DS_23;
        UUID schemaVer = UUID.randomUUID();
        EncodingStats liveStats = new EncodingStats(1000L, 2000L, 60);
        EncodingStats delStats = new EncodingStats(500L, 1500L, 10);

        byte[] delTrieBytes1;
        long delRoot1;
        byte[] delTrieBytes2;
        long delRoot2;
        {
            // Build two exact deletion tries with identical timestamps (ts=700) but different localDeletionTimes (1600 vs 1700)
            // and different EncodingStats bases (500 vs 600); their canonical digests must match!
            InMemoryRangeTrie<TrieTombstoneMarker> t1 = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            t1.mutator(TrieBackedPartition.mergeTombstoneRanges(), x -> false)
              .apply(RangeTrie.branch(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, new byte[]{ 0x40, 0x01 }),
                                      TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                      TrieTombstoneMarker.covering(700L, 1600L, TrieTombstoneMarker.Kind.ROW)));
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                delRoot1 = OnDiskTrieWriter.write(t1,
                                                  new TrieTableSerDe.MarkerSerDe(delStats),
                                                  out);
                delTrieBytes1 = out.toByteArray();
            }

            EncodingStats delStats2 = new EncodingStats(600L, 1650L, 10);
            InMemoryRangeTrie<TrieTombstoneMarker> t2 = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            t2.mutator(TrieBackedPartition.mergeTombstoneRanges(), x -> false)
              .apply(RangeTrie.branch(ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, new byte[]{ 0x40, 0x01 }),
                                      TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                      TrieTombstoneMarker.covering(700L, 1700L, TrieTombstoneMarker.Kind.ROW)));
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                delRoot2 = OnDiskTrieWriter.write(t2,
                                                  new TrieTableSerDe.MarkerSerDe(delStats2),
                                                  out);
                delTrieBytes2 = out.toByteArray();
            }

            List<TrieReadResponse.OmittedLiveEntry> omitted = Collections.singletonList(
                new TrieReadResponse.OmittedLiveEntry(new byte[]{ 0x40, 0x02, 0x00 },
                                                      TrieReadResponse.OMITTED_EXPIRED_CELL,
                                                      800L,
                                                      1800L,
                                                      30,
                                                      ByteBufferUtil.bytes("val")));
            byte[] omittedBytes1 = TrieReadResponse.OmittedLiveEntry.encodeAll(omitted, delStats);
            byte[] omittedBytes2 = TrieReadResponse.OmittedLiveEntry.encodeAll(omitted, delStats2);

            TrieReadResponse.TrieDataResponse rsp1 = new TrieReadResponse.TrieDataResponse(
                TrieReadResponse.FLAG_SINGLE_PARTITION | TrieReadResponse.FLAG_SUMMARY_IS_EXACT,
                schemaVer,
                11L,
                2L,
                1,
                42L,
                ByteBufferUtil.bytes("pk1"),
                null,
                new byte[]{ 0x40, 0x01 },
                Collections.emptyList(),
                liveStats,
                new ByteBuffer[0],
                new int[0],
                new ByteBuffer[]{ ByteBufferUtil.bytes("v") },
                new int[]{ 0 },
                LIVE_TRIE,
                LIVE_TRIE.length,
                TrieReadResponse.DeletionSummary.exact(delStats, delTrieBytes1, delRoot1, omittedBytes1));

            TrieReadResponse.TrieDataResponse rsp2 = new TrieReadResponse.TrieDataResponse(
                TrieReadResponse.FLAG_SINGLE_PARTITION | TrieReadResponse.FLAG_SUMMARY_IS_EXACT,
                schemaVer,
                12L,
                2L,
                1,
                42L,
                ByteBufferUtil.bytes("pk1"),
                null,
                new byte[]{ 0x40, 0x01 },
                Collections.emptyList(),
                liveStats,
                new ByteBuffer[0],
                new int[0],
                new ByteBuffer[]{ ByteBufferUtil.bytes("v") },
                new int[]{ 0 },
                LIVE_TRIE,
                LIVE_TRIE.length,
                TrieReadResponse.DeletionSummary.exact(delStats2, delTrieBytes2, delRoot2, omittedBytes2));

            assertEquals("Canonical digests must match across differing tombstone localDeletionTime and deletion EncodingStats",
                         rsp1.digest(), rsp2.digest());

            // Differing tableSchemaVersion must force a digest mismatch so coordinator reconciles under its schema.
            TrieReadResponse.TrieDataResponse rspDiffSchema = new TrieReadResponse.TrieDataResponse(
                TrieReadResponse.FLAG_SINGLE_PARTITION | TrieReadResponse.FLAG_SUMMARY_IS_EXACT,
                UUID.randomUUID(),
                11L,
                2L,
                1,
                42L,
                ByteBufferUtil.bytes("pk1"),
                null,
                new byte[]{ 0x40, 0x01 },
                Collections.emptyList(),
                liveStats,
                new ByteBuffer[0],
                new int[0],
                new ByteBuffer[]{ ByteBufferUtil.bytes("v") },
                new int[]{ 0 },
                LIVE_TRIE,
                LIVE_TRIE.length,
                TrieReadResponse.DeletionSummary.exact(delStats, delTrieBytes1, delRoot1, omittedBytes1));
            assertNotEquals("Differing schema version must change canonical digest", rsp1.digest(), rspDiffSchema.digest());

            // Round-trip EXACT response and verify serializedSize matches exact bytes written.
            TrieReadResponse.TrieDataResponse decoded = (TrieReadResponse.TrieDataResponse) roundTrip(rsp1, ver);
            assertEquals(TrieSummaryMode.EXACT, decoded.summaryMode());
            assertEquals(rsp1.digest(), decoded.digest());
            assertEquals(11L, decoded.viewGeneration);
            assertEquals(2L, decoded.truncateGeneration);
            assertArrayEquals(new byte[]{ 0x40, 0x01 }, decoded.lastClusteringPath);

            // Round-trip TrieDigestResponse.
            TrieReadResponse.TrieDigestResponse digestRsp = rsp1.toDigestResponse();
            TrieReadResponse.TrieDigestResponse decodedDigest = (TrieReadResponse.TrieDigestResponse) roundTrip(digestRsp, ver);
            assertTrue(decodedDigest.isDigestResponse());
            assertEquals(TrieSummaryMode.EXACT, decodedDigest.summaryMode());
            assertEquals(rsp1.digest(), decodedDigest.digest());

            // Round-trip SUMMARIZED response with truncated partitions and potentially deleted spans.
            TrieReadResponse.TrieDataResponse sumRsp = new TrieReadResponse.TrieDataResponse(
                TrieReadResponse.FLAG_HAS_MORE_DATA,
                schemaVer,
                15L,
                3L,
                2,
                120L,
                null,
                ByteBufferUtil.bytes("pk2"),
                new byte[]{ 0x40, 0x05 },
                Collections.singletonList(new TrieReadResponse.TruncatedPartition(ByteBufferUtil.bytes("pk1"), new byte[]{ 0x40, 0x03 })),
                liveStats,
                new ByteBuffer[]{ ByteBufferUtil.bytes("s") },
                new int[]{ 0 },
                new ByteBuffer[]{ ByteBufferUtil.bytes("v") },
                new int[]{ 0 },
                LIVE_TRIE,
                LIVE_TRIE.length,
                TrieReadResponse.DeletionSummary.summarized(Collections.singletonList(
                    new TrieReadResponse.PotentiallyDeletedSpan(new byte[]{ 0x10 },
                                                                new byte[]{ 0x20 },
                                                                999L,
                                                                (byte) (TrieReadResponse.SPAN_FLAG_STATIC_OR_PARTITION | TrieReadResponse.SPAN_FLAG_HAS_CELL_OR_EXPIRING)))));
            TrieReadResponse.TrieDataResponse decodedSum = (TrieReadResponse.TrieDataResponse) roundTrip(sumRsp, ver);
            assertEquals(TrieSummaryMode.SUMMARIZED, decodedSum.summaryMode());
            assertTrue(decodedSum.hasMoreData());
            assertEquals(1, decodedSum.truncatedPartitions.size());
            assertEquals(1, decodedSum.deletionSummary.spans.size());
            assertEquals(999L, decodedSum.deletionSummary.spans.get(0).maxDeletionOrExpiringTs);
            assertNotEquals(rsp1.digest(), decodedSum.digest());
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
