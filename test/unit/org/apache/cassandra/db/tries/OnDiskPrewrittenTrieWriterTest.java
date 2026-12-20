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

package org.apache.cassandra.db.tries;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.db.tries.TrieUtil.VERSION;
import static org.apache.cassandra.db.tries.TrieUtil.assertTriesEqual;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class OnDiskPrewrittenTrieWriterTest
{
    /// Serializes only the timestamp (not the relative DataPoint path), so a prewritten partition subtree written at
    /// relative path `""` compares equal to a full-tree entry at `<pk>` when both are deserialized through this SerDe.
    private static final class TimestampOnlyLiveSerDe implements OnDiskTrieWriter.DataSerializer<LivePoint>, OnDiskCursor.DataDeserializer<LivePoint>
    {
        @Override
        public void serialize(DataOutputPlus out, LivePoint value) throws IOException
        {
            out.writeInt(value.timestamp);
        }

        @Override
        public LivePoint deserialize(DataInputPlus rdr, int length) throws IOException
        {
            return new LivePoint(ByteComparable.EMPTY, rdr.readInt());
        }
    }

    private static final class TimestampOnlyMarkerSerDe implements OnDiskTrieWriter.DataSerializer<DeletionMarker>, OnDiskCursor.DataDeserializer<DeletionMarker>
    {
        @Override
        public void serialize(DataOutputPlus out, DeletionMarker value) throws IOException
        {
            out.writeInt(value.leftSide);
            out.writeInt(value.rightSide);
        }

        @Override
        public DeletionMarker deserialize(DataInputPlus rdr, int length) throws IOException
        {
            return new DeletionMarker(ByteComparable.EMPTY, rdr.readInt(), rdr.readInt());
        }
    }

    private static final TimestampOnlyLiveSerDe LIVE = new TimestampOnlyLiveSerDe();
    private static final TimestampOnlyMarkerSerDe MARKER = new TimestampOnlyMarkerSerDe();

    @BeforeClass
    public static void setUp()
    {
        CassandraRelevantProperties.TRIE_DEBUG.setBoolean(true);
        DatabaseDescriptor.toolInitialization();
    }

    private static byte[] prefixBytes(String s)
    {
        // Terminate with 0x00 so all partition keys are strictly prefix-free.
        byte[] raw = s.getBytes(StandardCharsets.UTF_8);
        byte[] out = new byte[raw.length + 1];
        System.arraycopy(raw, 0, out, 0, raw.length);
        return out;
    }

    private static ByteComparable preencoded(byte[] bytes)
    {
        return ByteComparable.preencoded(VERSION, bytes);
    }

    private static ByteComparable concat(byte[] prefix, byte[] suffix)
    {
        byte[] combined = new byte[prefix.length + suffix.length];
        System.arraycopy(prefix, 0, combined, 0, prefix.length);
        System.arraycopy(suffix, 0, combined, prefix.length, suffix.length);
        return ByteComparable.preencoded(VERSION, combined);
    }

    private static OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> roundTripExpected(List<DataPoint> expectedPoints) throws IOException
    {
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> expectedMem = DataPoint.fromList(expectedPoints, false, false);
        try (DataOutputBuffer out = TrieUtil.pageAware(4096).newOutput())
        {
            long root = OnDiskDeletionAwareTrieWriter.write(expectedMem, LIVE, MARKER, out, OnDiskNodeWriter.Type.PAGE_AWARE);
            return OnDiskDeletionAwareTrie.open(out.asNewBuffer(), LIVE, MARKER, VERSION, root);
        }
    }

    @Test
    public void testSinglePrewrittenPartition() throws Exception
    {
        verifyRoundTrip(List.of("only-partition"), 42L, false, 4096);
        verifyRoundTrip(List.of("only-partition"), 42L, false, 64);
        verifyRoundTrip(List.of("only-partition"), 42L, true, 4096);
    }

    @Test
    public void testSharedPrefixesAndDivergence() throws Exception
    {
        List<String> prefixes = List.of("a", "aa", "ab", "abc", "abd", "b", "ba", "baa", "z", "zz");
        verifyRoundTrip(prefixes, 123L, false, 4096);
        verifyRoundTrip(prefixes, 123L, false, 64);
        verifyRoundTrip(prefixes, 123L, true, 4096);
    }

    @Test
    public void testManyPartitionsAcrossPagesWithFileRebufferer() throws Exception
    {
        List<String> prefixes = new ArrayList<>();
        for (int i = 0; i < 400; i++)
            prefixes.add(String.format("partition-%04d-shared-prefix-extra-bytes", i));

        verifyRoundTrip(prefixes, 999L, true, 4096);
    }

    @Test
    public void testWriteFromTrieHelper() throws Exception
    {
        File file = new File(Files.createTempFile("prewritten-trie-helper-", ".db"));
        try
        {
            List<DataPoint> expectedPoints = new ArrayList<>();
            InMemoryTrie<Long> rootMap = InMemoryTrie.shortLived(VERSION);

            List<String> keys = List.of("k01", "k02", "k03", "k10", "k11", "m00", "z99");
            long combinedRoot;
            try (SequentialWriter out = new SequentialWriter(file, SequentialWriterOption.newBuilder().bufferSize(4096).build()))
            {
                OnDiskDeletionAwareTrieWriter<LivePoint, DeletionMarker> subWriter =
                    OnDiskDeletionAwareTrieWriter.create(LIVE, MARKER, out, OnDiskNodeWriter.Type.PAGE_AWARE, null);

                int ts = 10;
                for (String key : keys)
                {
                    byte[] pBytes = prefixBytes(key);
                    byte[] rowBytes = ("row-" + key).getBytes(StandardCharsets.UTF_8);

                    List<DataPoint> partPoints = new ArrayList<>();
                    partPoints.add(new LivePoint(ByteComparable.EMPTY, ts));
                    partPoints.add(new LivePoint(preencoded(rowBytes), ts + 1));
                    expectedPoints.add(new LivePoint(preencoded(pBytes), ts));
                    expectedPoints.add(new LivePoint(concat(pBytes, rowBytes), ts + 1));
                    ts += 2;

                    InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> sub = DataPoint.fromList(partPoints, false, true);
                    long subRoot = subWriter.writeFrom(sub);
                    assertTrue(subRoot > 0);
                    rootMap.putSingleton(preencoded(pBytes), subRoot, (a, b) -> b);
                }

                combinedRoot = OnDiskPrewrittenTrieWriter.write(rootMap, out);
                out.finish();
            }

            OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> expected = roundTripExpected(expectedPoints);
            try (FileHandle fh = new FileHandle.Builder(file).complete())
            {
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> actual =
                    OnDiskDeletionAwareTrie.open(fh.rebuffererFactory(), LIVE, MARKER, VERSION, combinedRoot);
                assertTriesEqual(expected, actual);
                assertTriesEqual(expected.subtrie(preencoded(prefixBytes("k02")), preencoded(prefixBytes("m00"))),
                                 actual.subtrie(preencoded(prefixBytes("k02")), preencoded(prefixBytes("m00"))));
            }
        }
        finally
        {
            file.deleteIfExists();
        }
    }

    @Test
    public void testCompletionHookReplacesContentBeforeSerialization() throws Exception
    {
        List<DataPoint> pts = new ArrayList<>();
        pts.add(new LivePoint(preencoded(prefixBytes("p1")), 1));
        pts.add(new LivePoint(concat(prefixBytes("p1"), "c1".getBytes(StandardCharsets.UTF_8)), 2));
        pts.add(new LivePoint(preencoded(prefixBytes("p2")), 3));
        InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> trie = DataPoint.fromList(pts, false, false);

        AtomicInteger hookCalls = new AtomicInteger();
        try (DataOutputBuffer out = TrieUtil.pageAware(4096).newOutput())
        {
            long root = OnDiskDeletionAwareTrieWriter.write(trie,
                                                            LIVE,
                                                            MARKER,
                                                            out,
                                                            OnDiskNodeWriter.Type.PAGE_AWARE,
                                                            (content, path, len) -> {
                                                                hookCalls.incrementAndGet();
                                                                if (content != null && content.timestamp == 1)
                                                                    return new LivePoint(content.position, 100);
                                                                return content;
                                                            });
            assertTrue(hookCalls.get() >= 3);

            ByteBuffer buf = out.asNewBuffer();
            OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> loaded =
                OnDiskDeletionAwareTrie.open(buf, LIVE, MARKER, VERSION, root);

            assertEquals(100, loaded.get(preencoded(prefixBytes("p1"))).timestamp);
            assertEquals(2, loaded.get(concat(prefixBytes("p1"), "c1".getBytes(StandardCharsets.UTF_8))).timestamp);
            assertEquals(3, loaded.get(preencoded(prefixBytes("p2"))).timestamp);
        }
    }

    @Test
    public void testValidationErrors() throws Exception
    {
        try (DataOutputBuffer out = TrieUtil.pageAware(4096).newOutput())
        {
            OnDiskPrewrittenTrieWriter empty = new OnDiskPrewrittenTrieWriter(out);
            assertEquals(0L, empty.finish());

            OnDiskPrewrittenTrieWriter w = new OnDiskPrewrittenTrieWriter(out);
            assertThrows(IllegalArgumentException.class, () -> w.addReverse(new byte[0], 0, 0, 10));
            assertThrows(IllegalArgumentException.class, () -> w.addReverse(new byte[]{ 1 }, 0, 1, 0));

            w.addReverse(new byte[]{ 0x20, 0x00 }, 0, 2, 10);
            // Ascending order rejected
            assertThrows(IllegalArgumentException.class, () -> w.addReverse(new byte[]{ 0x30, 0x00 }, 0, 2, 20));
            // Duplicate key rejected
            assertThrows(IllegalArgumentException.class, () -> w.addReverse(new byte[]{ 0x20, 0x00 }, 0, 2, 20));
            // Prefix of previous key rejected
            assertThrows(IllegalArgumentException.class, () -> w.addReverse(new byte[]{ 0x20 }, 0, 1, 20));
        }
    }

    private void verifyRoundTrip(List<String> keys, long seed, boolean useFile, int pageSize) throws Exception
    {
        Random rnd = new Random(seed);
        TreeMap<ByteComparable.Preencoded, byte[]> sorted = new TreeMap<>((a, b) -> ByteComparable.compare(a, b, VERSION));
        for (String k : keys)
        {
            byte[] b = prefixBytes(k);
            sorted.put(ByteComparable.preencoded(VERSION, b), b);
        }

        List<DataPoint> expectedPoints = new ArrayList<>();
        List<Map.Entry<byte[], Long>> writtenRoots = new ArrayList<>(sorted.size());

        File tempFile = useFile ? new File(Files.createTempFile("prewritten-trie-", ".db")) : null;
        try
        {
            long combinedRoot;
            ByteBuffer inMemBuf = null;
            if (useFile)
            {
                try (SequentialWriter out = new SequentialWriter(tempFile, SequentialWriterOption.newBuilder().bufferSize(pageSize).build()))
                {
                    combinedRoot = writeAllPartitionsForward(sorted, expectedPoints, writtenRoots, out, rnd);
                    out.finish();
                }
            }
            else
            {
                try (DataOutputBuffer out = TrieUtil.pageAware(pageSize).newOutput())
                {
                    combinedRoot = writeAllPartitionsForward(sorted, expectedPoints, writtenRoots, out, rnd);
                    inMemBuf = out.asNewBuffer();
                }
            }

            OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> expected = roundTripExpected(expectedPoints);

            if (useFile)
            {
                try (FileHandle fh = new FileHandle.Builder(tempFile).complete())
                {
                    OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> actual =
                        OnDiskDeletionAwareTrie.open(fh.rebuffererFactory(), LIVE, MARKER, VERSION, combinedRoot);
                    assertTriesEqual(expected, actual);
                    for (Map.Entry<byte[], Long> e : writtenRoots)
                    {
                        ByteComparable key = preencoded(e.getKey());
                        assertEquals(expected.get(key), actual.get(key));
                    }
                }
            }
            else
            {
                OnDiskDeletionAwareTrie<LivePoint, DeletionMarker> actual =
                    OnDiskDeletionAwareTrie.open(inMemBuf, LIVE, MARKER, VERSION, combinedRoot);
                assertTriesEqual(expected, actual);
                for (Map.Entry<byte[], Long> e : writtenRoots)
                {
                    ByteComparable key = preencoded(e.getKey());
                    assertEquals(expected.get(key), actual.get(key));
                }
            }
        }
        finally
        {
            if (tempFile != null)
                tempFile.deleteIfExists();
        }
    }

    private long writeAllPartitionsForward(TreeMap<ByteComparable.Preencoded, byte[]> sorted,
                                           List<DataPoint> expectedPoints,
                                           List<Map.Entry<byte[], Long>> writtenRoots,
                                           DataOutputPlus out,
                                           Random rnd) throws IOException
    {
        OnDiskDeletionAwareTrieWriter<LivePoint, DeletionMarker> partitionWriter =
            OnDiskDeletionAwareTrieWriter.create(LIVE, MARKER, out, OnDiskNodeWriter.Type.PAGE_AWARE, null);

        int idx = 0;
        for (byte[] pBytes : sorted.values())
        {
            List<DataPoint> partPoints = new ArrayList<>();
            int pTs = 1000 + idx++;
            partPoints.add(new LivePoint(ByteComparable.EMPTY, pTs));
            expectedPoints.add(new LivePoint(preencoded(pBytes), pTs));

            int rows = 1 + rnd.nextInt(5);
            for (int r = 0; r < rows; r++)
            {
                byte[] ck = String.format("r%02d-%s", r, "x".repeat(rnd.nextInt(25))).getBytes(StandardCharsets.UTF_8);
                int ts = pTs + r + 1;
                partPoints.add(new LivePoint(preencoded(ck), ts));
                expectedPoints.add(new LivePoint(concat(pBytes, ck), ts));
            }

            if (rnd.nextBoolean())
            {
                // Add a range deletion inside the partition's deletion branch.
                byte[] start = "r00".getBytes(StandardCharsets.UTF_8);
                byte[] end = "r02".getBytes(StandardCharsets.UTF_8);
                int delTs = pTs + 100;
                partPoints.add(new DeletionMarker(preencoded(start), -1, delTs));
                partPoints.add(new DeletionMarker(preencoded(end), delTs, -1));
                expectedPoints.add(new DeletionMarker(concat(pBytes, start), -1, delTs));
                expectedPoints.add(new DeletionMarker(concat(pBytes, end), delTs, -1));
            }

            InMemoryDeletionAwareTrie<LivePoint, DeletionMarker> part = DataPoint.fromList(partPoints, false, false);
            long partRoot = partitionWriter.writeFrom(part);
            assertTrue(partRoot > 0);
            writtenRoots.add(Map.entry(pBytes, partRoot));
        }

        OnDiskPrewrittenTrieWriter indexWriter = new OnDiskPrewrittenTrieWriter(out);
        for (int i = writtenRoots.size() - 1; i >= 0; i--)
        {
            Map.Entry<byte[], Long> entry = writtenRoots.get(i);
            byte[] k = entry.getKey();
            indexWriter.addReverse(k, 0, k.length, entry.getValue());
        }
        return indexWriter.finish();
    }
}
