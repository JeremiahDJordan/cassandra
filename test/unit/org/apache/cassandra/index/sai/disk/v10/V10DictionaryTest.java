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

package org.apache.cassandra.index.sai.disk.v10;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.TermsReader;
import org.apache.cassandra.index.sai.disk.v1.postings.LazyMergePostingList;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryWriter;
import org.apache.cassandra.index.sai.disk.v10.dict.V10IntRadixSort;
import org.apache.cassandra.index.sai.disk.v10.dict.V10NumericLeafBlock;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.index.sai.utils.SaiRandomizedTest;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.automaton.CompiledAutomaton;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class V10DictionaryTest extends SaiRandomizedTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @Test
    public void testRadixSortAndDeduplicate()
    {
        Random rng = new Random(99L);
        for (int n : new int[]{ 0, 1, 2, 17, 64, 65, 500, 10_000 })
        {
            int[] arr = new int[n];
            TreeSet<Integer> expected = new TreeSet<>();
            for (int i = 0; i < n; i++)
            {
                int v = rng.nextInt(n < 100 ? 30 : 200_000);
                arr[i] = v;
                expected.add(v);
            }
            int unique = V10IntRadixSort.sortAndDeduplicate(arr, n);
            assertEquals(expected.size(), unique);
            int idx = 0;
            for (int e : expected)
                assertEquals(e, arr[idx++]);
        }
    }

    @Test
    public void testStringDictionaryUncompressedLz4AndZstd() throws IOException
    {
        CompressionParams lz4 = CompressionParams.fromMap(Map.of("class", "LZ4Compressor", "chunk_length_in_kb", "4", "min_compress_ratio", "1.142857"));
        CompressionParams zstd = CompressionParams.fromMap(Map.of("class", "ZstdCompressor", "compression_level", "1", "chunk_length_in_kb", "4", "min_compress_ratio", "1.142857"));

        for (CompressionParams comp : new CompressionParams[]{ null, lz4, zstd })
            runStringDictionaryCheck(comp);
    }

    private void runStringDictionaryCheck(CompressionParams compression) throws IOException
    {
        IndexDescriptor descriptor = newIndexDescriptor();
        IndexContext context = SAITester.createIndexContext("str_dict", UTF8Type.instance);
        IndexComponents.ForWrite writeComponents = descriptor.newPerIndexComponentsForWrite(context);

        TreeMap<String, int[]> expectedRows = new TreeMap<>();
        TreeMap<String, int[]> expectedFreqs = new TreeMap<>();
        Random rng = new Random(77L);

        // Mix prefix-rich URLs, prefix-chains ("a", "ab", "abc"), and large external posting lists.
        expectedRows.put("", new int[]{ 1 });
        expectedFreqs.put("", new int[]{ 2 });
        expectedRows.put("a", new int[]{ 2, 10 });
        expectedFreqs.put("a", new int[]{ 1, 5 });
        expectedRows.put("ab", new int[]{ 3 });
        expectedFreqs.put("ab", new int[]{ 1 });
        expectedRows.put("abc", new int[]{ 4, 8, 12 });
        expectedFreqs.put("abc", new int[]{ 1, 1, 1 });

        for (int i = 0; i < 1500; i++)
        {
            String term = String.format("https://tenant-%02d.example.com/v1/proj-%02d/item-%04d", i / 150, (i / 15) % 10, i);
            int count;
            if (i % 50 == 0)
                count = 400; // external BP128/Bitset
            else if (i % 7 == 0)
                count = 5; // inline list
            else
                count = 1; // singleton

            int[] rows = new int[count];
            int[] freqs = new int[count];
            int r = rng.nextInt(50);
            for (int j = 0; j < count; j++)
            {
                r += 1 + rng.nextInt(count > 100 ? 4 : 100);
                rows[j] = r;
                freqs[j] = (j % 19 == 0) ? 300 : (1 + rng.nextInt(5));
            }
            expectedRows.put(term, rows);
            expectedFreqs.put(term, freqs);
        }

        SegmentMetadata.ComponentMetadataMap metas;
        try (V10DictionaryWriter writer = new V10DictionaryWriter(writeComponents, false, true, 0, compression, 64))
        {
            for (Map.Entry<String, int[]> e : expectedRows.entrySet())
            {
                byte[] bytes = e.getKey().getBytes(StandardCharsets.UTF_8);
                int[] rows = e.getValue();
                int[] freqs = expectedFreqs.get(e.getKey());
                writer.addRaw(bytes, bytes.length, rows, freqs, rows.length);
            }
            metas = writer.complete();
        }
        writeComponents.markComplete();

        SegmentMetadata.ComponentMetadata termsMeta = metas.get(IndexComponentType.TERMS_DATA);
        long footerStart = termsMeta.root;
        long footerPtr = Long.parseLong(termsMeta.attributes.get(SAICodecUtils.FOOTER_POINTER));

        try (V10DictionaryReader reader = new V10DictionaryReader(context,
                                                                  writeComponents.get(IndexComponentType.TERMS_DATA).createFileHandle(),
                                                                  writeComponents.get(IndexComponentType.POSTING_LISTS).createFileHandle(),
                                                                  footerStart,
                                                                  footerPtr,
                                                                  TypeUtil.BYTE_COMPARABLE_VERSION))
        {
            assertTrue("Expected multi-block dictionary", reader.footer().numBlocks > 1);

            // 1. Exact lookups + BM25 frequencies + misses
            for (Map.Entry<String, int[]> e : expectedRows.entrySet())
            {
                byte[] b = e.getKey().getBytes(StandardCharsets.UTF_8);
                try (PostingList pl = reader.exactMatch(b, 0, b.length, true, null))
                {
                    int[] expR = e.getValue();
                    int[] expF = expectedFreqs.get(e.getKey());
                    assertEquals(expR.length, pl.size());
                    for (int i = 0; i < expR.length; i++)
                    {
                        assertEquals(expR[i], pl.nextPosting());
                        assertEquals(expF[i], pl.frequency());
                    }
                    assertEquals(PostingList.END_OF_STREAM, pl.nextPosting());
                }
            }
            assertNull(reader.exactMatch("missing-term".getBytes(StandardCharsets.UTF_8), 0, 12, false, null));

            // 2. Range query spanning multiple blocks (hits Section-B-only zero-decompression path)
            String low = "https://tenant-02.example.com/";
            String high = "https://tenant-07.example.com/";
            TreeSet<Integer> expectedRange = new TreeSet<>();
            for (Map.Entry<String, int[]> e : expectedRows.subMap(low, true, high, false).entrySet())
                for (int r : e.getValue())
                    expectedRange.add(r);
            try (PostingList pl = reader.rangeMatch(low.getBytes(StandardCharsets.UTF_8), true,
                                                    high.getBytes(StandardCharsets.UTF_8), false,
                                                    null, new QueryContext(), null, null, null))
            {
                assertPostingListMatches(expectedRange, pl);
            }

            // 3. Automaton LIKE '%proj-03%' (hits shared-prefix DFA state stack)
            CompiledAutomaton dfa = LikePatterns.containsAutomaton("proj-03");
            TreeSet<Integer> expectedAuto = new TreeSet<>();
            for (Map.Entry<String, int[]> e : expectedRows.entrySet())
                if (e.getKey().contains("proj-03"))
                    for (int r : e.getValue())
                        expectedAuto.add(r);
            try (PostingList pl = reader.rangeMatch(null, true, null, true, dfa,
                                                    new QueryContext(), null, null, null))
            {
                assertPostingListMatches(expectedAuto, pl);
            }

            // 4. ORDER BY ASC & DESC terms iteration
            List<String> expectedOrder = new ArrayList<>(expectedRows.keySet());
            List<String> ascTerms = readAllTerms(reader.termsIterator(null, true, null, true, null, true, false));
            assertEquals(expectedOrder, ascTerms);

            Collections.reverse(expectedOrder);
            List<String> descTerms = readAllTerms(reader.termsIterator(null, true, null, true, null, false, false));
            assertEquals(expectedOrder, descTerms);

            // 4b. Calling hasNext() before postings() across every block boundary (ASC & DESC)
            for (boolean asc : new boolean[]{ true, false })
            {
                List<String> order = new ArrayList<>(expectedRows.keySet());
                if (!asc)
                    Collections.reverse(order);
                try (TermsIterator it = reader.termsIterator(null, true, null, true, null, asc, true))
                {
                    int seen = 0;
                    while (it.hasNext())
                    {
                        ByteComparable bc = it.next();
                        // Deliberately advance hasNext() BEFORE calling postings() so block boundaries prefetch.
                        boolean more = it.hasNext();
                        String term = new String(ByteSourceInverse.readBytes(bc.asComparableBytes(TypeUtil.BYTE_COMPARABLE_VERSION)), StandardCharsets.UTF_8);
                        assertEquals(order.get(seen), term);
                        assertEquals(seen + 1 < order.size(), more);

                        int[] expR = expectedRows.get(term);
                        int[] expF = expectedFreqs.get(term);
                        try (PostingList pl = it.postings())
                        {
                            assertEquals(expR.length, pl.size());
                            for (int i = 0; i < expR.length; i++)
                            {
                                assertEquals("row mismatch asc=" + asc + " term=" + term, expR[i], pl.nextPosting());
                                assertEquals("freq mismatch asc=" + asc + " term=" + term, expF[i], pl.frequency());
                            }
                            assertEquals(PostingList.END_OF_STREAM, pl.nextPosting());
                        }
                        seen++;
                    }
                    assertEquals(order.size(), seen);
                }
            }
        }

        // 5. Verify per-block CRC32C detects bitflip on compressed block reads, and footer CRC32C catches footer corruption.
        File termsFile = writeComponents.get(IndexComponentType.TERMS_DATA).file().toJavaIOFile();
        if (compression != null)
        {
            try (RandomAccessFile raf = new RandomAccessFile(termsFile, "rw"))
            {
                raf.seek(SAICodecUtils.headerSize() + 20);
                int b = raf.read();
                raf.seek(SAICodecUtils.headerSize() + 20);
                raf.write(b ^ 0xFF);
            }
            try (V10DictionaryReader reader = new V10DictionaryReader(context,
                                                                      writeComponents.get(IndexComponentType.TERMS_DATA).createFileHandle(),
                                                                      writeComponents.get(IndexComponentType.POSTING_LISTS).createFileHandle(),
                                                                      footerStart,
                                                                      footerPtr,
                                                                      TypeUtil.BYTE_COMPARABLE_VERSION))
            {
                reader.exactMatch("a".getBytes(StandardCharsets.UTF_8), 0, 1, false, null);
                fail("Expected CorruptIndexException on corrupted compressed leaf block");
            }
            catch (CorruptIndexException expected)
            {
                // expected
            }
        }

        // Corrupt a byte inside the footer (compression map bytes when compressed, header bytes otherwise).
        long corruptFooterPos = compression != null ? footerStart + 64 : footerStart + 48;
        try (RandomAccessFile raf = new RandomAccessFile(termsFile, "rw"))
        {
            raf.seek(corruptFooterPos);
            int b = raf.read();
            raf.seek(corruptFooterPos);
            raf.write(b ^ 0xFF);
        }
        try (V10DictionaryReader ignored = new V10DictionaryReader(context,
                                                                   writeComponents.get(IndexComponentType.TERMS_DATA).createFileHandle(),
                                                                   writeComponents.get(IndexComponentType.POSTING_LISTS).createFileHandle(),
                                                                   footerStart,
                                                                   footerPtr,
                                                                   TypeUtil.BYTE_COMPARABLE_VERSION))
        {
            fail("Expected CorruptIndexException on corrupted V10SegmentFooter");
        }
        catch (CorruptIndexException expected)
        {
            // expected
        }
    }

    @Test
    public void testNumericColumnarDictionaryAndAuxPyramid() throws IOException
    {
        testNumericType(Int32Type.instance, 4, 20_000);
        testNumericType(LongType.instance, 8, 20_000);
        testNumericType(DecimalType.instance, 24, 5_000);
    }

    private void testNumericType(AbstractType<?> type, int fixedLen, int numDistinct) throws IOException
    {
        IndexDescriptor descriptor = newIndexDescriptor();
        IndexContext context = SAITester.createIndexContext("num_" + fixedLen, type);
        IndexComponents.ForWrite writeComponents = descriptor.newPerIndexComponentsForWrite(context);

        List<byte[]> keys = new ArrayList<>(numDistinct);
        List<int[]> postings = new ArrayList<>(numDistinct);
        Random rng = new Random(1234L + fixedLen);

        for (int i = 0; i < numDistinct; i++)
        {
            byte[] k = new byte[fixedLen];
            if (fixedLen == 4)
            {
                int val = (i - numDistinct / 2) * 7;
                V10NumericLeafBlock.orderedIntToBytes(val, k, 0);
            }
            else if (fixedLen == 8)
            {
                long val = (long) (i - numDistinct / 2) * 100_003L;
                V10NumericLeafBlock.orderedLongToBytes(val, k, 0);
            }
            else
            {
                // Sorted 24B keys with shared prefix + varying suffix
                k[0] = 0x40;
                k[1] = 0x10;
                V10NumericLeafBlock.orderedIntToBytes(i * 13, k, 12);
                V10NumericLeafBlock.orderedIntToBytes(i, k, 20);
            }
            keys.add(k);

            int cnt = (i % 500 == 0) ? 260 : (i % 13 == 0 ? 4 : 1);
            int[] rows = new int[cnt];
            int baseRow = rng.nextInt(100);
            for (int j = 0; j < cnt; j++)
            {
                baseRow += 1 + rng.nextInt(cnt > 100 ? 3 : 500);
                rows[j] = baseRow;
            }
            postings.add(rows);
        }

        // Low auxMinBlocks threshold so the auxiliary postings pyramid activates for numeric blocks.
        SegmentMetadata.ComponentMetadataMap metas;
        try (V10DictionaryWriter writer = new V10DictionaryWriter(writeComponents, true, false, fixedLen, null, 16))
        {
            for (int i = 0; i < numDistinct; i++)
                writer.addRaw(keys.get(i), fixedLen, postings.get(i), null, postings.get(i).length);
            metas = writer.complete();
        }
        writeComponents.markComplete();

        SegmentMetadata.ComponentMetadata termsMeta = metas.get(IndexComponentType.TERMS_DATA);
        long footerStart = termsMeta.root;
        long footerPtr = Long.parseLong(termsMeta.attributes.get(SAICodecUtils.FOOTER_POINTER));

        try (FileHandle termsHandle = writeComponents.get(IndexComponentType.TERMS_DATA).createFileHandle();
             FileHandle postingsHandle = writeComponents.get(IndexComponentType.POSTING_LISTS).createFileHandle();
             V10DictionaryReader reader = new V10DictionaryReader(context, termsHandle.sharedCopy(), postingsHandle.sharedCopy(),
                                                                  footerStart, footerPtr, TypeUtil.BYTE_COMPARABLE_VERSION))
        {
            if (reader.footer().numBlocks >= 16)
                assertTrue("Expected aux pyramid for " + reader.footer().numBlocks + " numeric blocks", reader.footer().hasAuxPyramid());

            // Exact lookups across sample
            for (int i = 0; i < numDistinct; i += 37)
            {
                byte[] k = keys.get(i);
                try (PostingList pl = reader.exactMatch(k, 0, fixedLen, false, null))
                {
                    int[] exp = postings.get(i);
                    assertEquals(exp.length, pl.size());
                    for (int r : exp)
                        assertEquals(r, pl.nextPosting());
                    assertEquals(PostingList.END_OF_STREAM, pl.nextPosting());
                }
            }

            // Wide range hitting aux pyramid + both inclusive/exclusive boundary modes
            int loIdx = numDistinct / 10;
            int hiIdx = (numDistinct * 7) / 10;
            for (boolean loInc : new boolean[]{ true, false })
            {
                for (boolean hiInc : new boolean[]{ true, false })
                {
                    TreeSet<Integer> exp = new TreeSet<>();
                    int from = loInc ? loIdx : loIdx + 1;
                    int to = hiInc ? hiIdx : hiIdx - 1;
                    for (int i = from; i <= to; i++)
                        for (int r : postings.get(i))
                            exp.add(r);

                    try (PostingList pl = reader.rangeMatch(keys.get(loIdx), loInc, keys.get(hiIdx), hiInc,
                                                            null, new QueryContext(), null, null, null))
                    {
                        assertPostingListMatches(exp, pl);
                    }
                }
            }

            // Bounded ORDER BY ASC & DESC
            int sliceLo = 100;
            int sliceHi = 350;
            try (TermsIterator asc = reader.termsIterator(keys.get(sliceLo), true, keys.get(sliceHi), true, null, true, false))
            {
                int idx = sliceLo;
                while (asc.hasNext())
                {
                    byte[] got = ByteSourceInverse.readBytes(asc.next().asComparableBytes(TypeUtil.BYTE_COMPARABLE_VERSION));
                    assertArrayEquals(keys.get(idx++), got);
                }
                assertEquals(sliceHi + 1, idx);
            }
            try (TermsIterator desc = reader.termsIterator(keys.get(sliceLo), true, keys.get(sliceHi), true, null, false, false))
            {
                int idx = sliceHi;
                while (desc.hasNext())
                {
                    byte[] got = ByteSourceInverse.readBytes(desc.next().asComparableBytes(TypeUtil.BYTE_COMPARABLE_VERSION));
                    assertArrayEquals(keys.get(idx--), got);
                }
                assertEquals(sliceLo - 1, idx);
            }
        }
    }

    @Test
    public void testNumericAuxPyramidMultiLevelParity() throws IOException
    {
        IndexDescriptor descriptor = newIndexDescriptor();
        IndexContext context = SAITester.createIndexContext("num_aux_multilevel", LongType.instance);
        IndexComponents.ForWrite writeComponents = descriptor.newPerIndexComponentsForWrite(context);

        // 32,000 distinct 8B values with auxMinBlocks = 8 (baseGroup=8, fanout=8 -> span*F = 64 blocks)
        // produces > 80 blocks so level 1 is built via mid-write POSTING_LISTS readback.
        int numDistinct = 32_000;
        List<byte[]> keys = new ArrayList<>(numDistinct);
        List<int[]> postings = new ArrayList<>(numDistinct);
        Random rng = new Random(555L);
        for (int i = 0; i < numDistinct; i++)
        {
            byte[] k = new byte[8];
            V10NumericLeafBlock.orderedLongToBytes((long) i * 1_000_003L - 5_000_000_000L, k, 0);
            keys.add(k);
            // Repeat row IDs across adjacent and distant terms so deduplication across pyramid levels is exercised.
            int cnt = (i % 9 == 0) ? 3 : 1;
            int[] rows = new int[cnt];
            int base = (i * 17) % 15_000;
            rows[0] = base;
            for (int j = 1; j < cnt; j++)
                rows[j] = rows[j - 1] + 1 + rng.nextInt(5);
            postings.add(rows);
        }

        SegmentMetadata.ComponentMetadataMap metas;
        try (V10DictionaryWriter writer = new V10DictionaryWriter(writeComponents, true, false, 8, null, 8))
        {
            for (int i = 0; i < numDistinct; i++)
                writer.addRaw(keys.get(i), 8, postings.get(i), null, postings.get(i).length);
            metas = writer.complete();
        }
        writeComponents.markComplete();

        SegmentMetadata.ComponentMetadata termsMeta = metas.get(IndexComponentType.TERMS_DATA);
        long footerStart = termsMeta.root;
        long footerPtr = Long.parseLong(termsMeta.attributes.get(SAICodecUtils.FOOTER_POINTER));

        try (FileHandle termsHandle = writeComponents.get(IndexComponentType.TERMS_DATA).createFileHandle();
             FileHandle postingsHandle = writeComponents.get(IndexComponentType.POSTING_LISTS).createFileHandle();
             V10DictionaryReader reader = new V10DictionaryReader(context, termsHandle.sharedCopy(), postingsHandle.sharedCopy(),
                                                                  footerStart, footerPtr, TypeUtil.BYTE_COMPARABLE_VERSION))
        {
            assertTrue("Expected >= 2 aux pyramid levels, got " + reader.auxLevelCount() + " for " + reader.footer().numBlocks + " blocks",
                       reader.auxLevelCount() >= 2);

            // Unaligned range ends spanning partial level-0 groups, full level-0 groups, and a full level-1 (64-block) node.
            int[][] ranges = new int[][]{ { 17, numDistinct - 23 }, { 500, numDistinct - 501 }, { 1234, numDistinct - 1235 } };
            for (int[] r : ranges)
            {
                for (boolean loInc : new boolean[]{ true, false })
                {
                    for (boolean hiInc : new boolean[]{ true, false })
                    {
                        TreeSet<Integer> expected = new TreeSet<>();
                        int from = loInc ? r[0] : r[0] + 1;
                        int to = hiInc ? r[1] : r[1] - 1;
                        for (int i = from; i <= to; i++)
                            for (int row : postings.get(i))
                                expected.add(row);

                        try (PostingList pl = reader.rangeMatch(keys.get(r[0]), loInc, keys.get(r[1]), hiInc,
                                                                null, new QueryContext(), null, null, null))
                        {
                            assertPostingListMatches(expected, pl);
                        }
                    }
                }
            }
        }
    }

    @Test
    public void testRangeCollectorRowFilteringAndBitsetSpillover() throws IOException
    {
        IndexDescriptor descriptor = newIndexDescriptor();
        IndexContext context = SAITester.createIndexContext("range_bitset_spill", UTF8Type.instance);
        IndexComponents.ForWrite writeComponents = descriptor.newPerIndexComponentsForWrite(context);

        TreeMap<String, int[]> data = new TreeMap<>();
        int firstRow = 3000;
        int lastRow = 7000;
        TreeSet<Integer> expectedFiltered = new TreeSet<>();
        TreeSet<Integer> expectedAll = new TreeSet<>();

        // 2,500 inline terms (5,000 rows spanning [0..10000]) exceed the 256-row spillover threshold used below.
        for (int i = 0; i < 2500; i++)
        {
            int r0 = (i * 4) % 10000;
            int r1 = r0 + 1;
            int[] rows = new int[]{ r0, r1 };
            data.put(String.format("t-%05d", i), rows);
            for (int r : rows)
            {
                expectedAll.add(r);
                if (r >= firstRow && r <= lastRow)
                    expectedFiltered.add(r);
            }
        }

        // Also add 4 external posting lists so mixed bitset-inline + LazyMergePostingList reopen is exercised.
        for (int e = 0; e < 4; e++)
        {
            int[] rows = new int[300];
            for (int j = 0; j < rows.length; j++)
            {
                rows[j] = 2500 + e + j * 20;
                expectedAll.add(rows[j]);
                if (rows[j] >= firstRow && rows[j] <= lastRow)
                    expectedFiltered.add(rows[j]);
            }
            data.put(String.format("z-ext-%02d", e), rows);
        }

        SegmentMetadata.ComponentMetadataMap metas;
        try (V10DictionaryWriter writer = new V10DictionaryWriter(writeComponents, false, false, 0, null, 64))
        {
            for (Map.Entry<String, int[]> e : data.entrySet())
            {
                byte[] b = e.getKey().getBytes(StandardCharsets.UTF_8);
                writer.addRaw(b, b.length, e.getValue(), null, e.getValue().length);
            }
            metas = writer.complete();
        }
        writeComponents.markComplete();

        SegmentMetadata.ComponentMetadata termsMeta = metas.get(IndexComponentType.TERMS_DATA);
        long footerStart = termsMeta.root;
        long footerPtr = Long.parseLong(termsMeta.attributes.get(SAICodecUtils.FOOTER_POINTER));

        int[] rowBoundCalls = new int[1];
        LazyMergePostingList.Rows boundedRows = new LazyMergePostingList.Rows()
        {
            @Override
            public int firstRow()
            {
                rowBoundCalls[0]++;
                return firstRow;
            }

            @Override
            public int lastRow()
            {
                rowBoundCalls[0]++;
                return lastRow;
            }

            @Override
            public int lastSegmentRow()
            {
                return 10000;
            }
        };

        int origMaxLazy = TermsReader.getMaxLazyPostingLists();
        int origSpillThreshold = V10DictionaryReader.getBitsetSpillThreshold();
        TermsReader.setMaxLazyPostingLists(2);
        V10DictionaryReader.setBitsetSpillThreshold(256);
        try (V10DictionaryReader reader = new V10DictionaryReader(context,
                                                                  writeComponents.get(IndexComponentType.TERMS_DATA).createFileHandle(),
                                                                  writeComponents.get(IndexComponentType.POSTING_LISTS).createFileHandle(),
                                                                  footerStart,
                                                                  footerPtr,
                                                                  TypeUtil.BYTE_COMPARABLE_VERSION))
        {
            // Narrow inline range below spill threshold must not call rows.firstRow()/lastRow().
            TreeSet<Integer> expectedSmall = new TreeSet<>();
            for (Map.Entry<String, int[]> e : data.subMap("t-00000", true, "t-00010", true).entrySet())
                for (int r : e.getValue())
                    expectedSmall.add(r);
            try (PostingList pl = reader.rangeMatch("t-00000".getBytes(StandardCharsets.UTF_8), true,
                                                    "t-00010".getBytes(StandardCharsets.UTF_8), true,
                                                    null, new QueryContext(), boundedRows, null, null))
            {
                assertPostingListMatches(expectedSmall, pl);
            }
            assertEquals("Small inline range must not request PrimaryKeyMap row bounds", 0, rowBoundCalls[0]);

            // Wide inline-only range exceeding spill threshold requests row bounds once and filters to [firstRow, lastRow].
            TreeSet<Integer> expectedInlineOnly = new TreeSet<>();
            for (Map.Entry<String, int[]> e : data.subMap("t-", true, "u", false).entrySet())
                for (int r : e.getValue())
                    if (r >= firstRow && r <= lastRow)
                        expectedInlineOnly.add(r);

            try (PostingList pl = reader.rangeMatch("t-".getBytes(StandardCharsets.UTF_8), true,
                                                    "u".getBytes(StandardCharsets.UTF_8), false,
                                                    null, new QueryContext(), boundedRows, null, null))
            {
                assertPostingListMatches(expectedInlineOnly, pl);
            }
            assertEquals("Bitset spill should request firstRow and lastRow once", 2, rowBoundCalls[0]);

            // Combined inline bitset + external lists exceeding maxLazy exercises reopen of bitset posting list.
            try (PostingList pl = reader.rangeMatch("t-".getBytes(StandardCharsets.UTF_8), true,
                                                    "zz".getBytes(StandardCharsets.UTF_8), false,
                                                    null, new QueryContext(), boundedRows, null, null))
            {
                TreeSet<Integer> gotInBounds = new TreeSet<>();
                int r;
                while ((r = pl.nextPosting()) != PostingList.END_OF_STREAM)
                {
                    if (r >= firstRow && r <= lastRow)
                        gotInBounds.add(r);
                }
                assertEquals(expectedFiltered, gotInBounds);
            }
        }
        finally
        {
            V10DictionaryReader.setBitsetSpillThreshold(origSpillThreshold);
            TermsReader.setMaxLazyPostingLists(origMaxLazy);
        }
    }

    @Test
    public void testLazyMergeReopensInlinePostingsWithoutSkippingRows() throws IOException
    {
        IndexDescriptor descriptor = newIndexDescriptor();
        IndexContext context = SAITester.createIndexContext("lazy_inline_reopen", UTF8Type.instance);
        IndexComponents.ForWrite writeComponents = descriptor.newPerIndexComponentsForWrite(context);

        TreeMap<String, int[]> data = new TreeMap<>();
        TreeSet<Integer> expectedAll = new TreeSet<>();

        // Inline singletons spread far apart across [0..5000] so LazyMergePostingList evicts and reopens inline rows.
        for (int i = 0; i < 20; i++)
        {
            int row = i * 250;
            String term = String.format("k-inline-%02d", i);
            data.put(term, new int[]{ row });
            expectedAll.add(row);
        }

        // Multiple external posting lists interleaved across [1..4999] to exceed maxLazyPostingLists = 2.
        for (int e = 0; e < 8; e++)
        {
            int[] rows = new int[320];
            for (int j = 0; j < rows.length; j++)
            {
                rows[j] = 1 + e + j * 15;
                expectedAll.add(rows[j]);
            }
            data.put(String.format("k-ext-%02d", e), rows);
        }

        SegmentMetadata.ComponentMetadataMap metas;
        try (V10DictionaryWriter writer = new V10DictionaryWriter(writeComponents, false, false, 0, null, 64))
        {
            for (Map.Entry<String, int[]> entry : data.entrySet())
            {
                byte[] b = entry.getKey().getBytes(StandardCharsets.UTF_8);
                writer.addRaw(b, b.length, entry.getValue(), null, entry.getValue().length);
            }
            metas = writer.complete();
        }
        writeComponents.markComplete();

        SegmentMetadata.ComponentMetadata termsMeta = metas.get(IndexComponentType.TERMS_DATA);
        long footerStart = termsMeta.root;
        long footerPtr = Long.parseLong(termsMeta.attributes.get(SAICodecUtils.FOOTER_POINTER));

        LazyMergePostingList.Rows segmentRows = new LazyMergePostingList.Rows()
        {
            @Override public int firstRow() { return 0; }
            @Override public int lastRow() { return 5000; }
            @Override public int lastSegmentRow() { return 5000; }
        };

        int origMaxLazy = TermsReader.getMaxLazyPostingLists();
        TermsReader.setMaxLazyPostingLists(2);
        try (V10DictionaryReader reader = new V10DictionaryReader(context,
                                                                  writeComponents.get(IndexComponentType.TERMS_DATA).createFileHandle(),
                                                                  writeComponents.get(IndexComponentType.POSTING_LISTS).createFileHandle(),
                                                                  footerStart,
                                                                  footerPtr,
                                                                  TypeUtil.BYTE_COMPARABLE_VERSION))
        {
            try (PostingList pl = reader.rangeMatch("k-".getBytes(StandardCharsets.UTF_8), true,
                                                    "k.".getBytes(StandardCharsets.UTF_8), false,
                                                    null, new QueryContext(), segmentRows, null, null))
            {
                assertPostingListMatches(expectedAll, pl);
            }
        }
        finally
        {
            TermsReader.setMaxLazyPostingLists(origMaxLazy);
        }
    }

    private static List<String> readAllTerms(TermsIterator it) throws IOException
    {
        List<String> out = new ArrayList<>();
        try (TermsIterator closeable = it)
        {
            while (closeable.hasNext())
            {
                ByteComparable bc = closeable.next();
                byte[] raw = ByteSourceInverse.readBytes(bc.asComparableBytes(TypeUtil.BYTE_COMPARABLE_VERSION));
                out.add(new String(raw, StandardCharsets.UTF_8));
            }
        }
        return out;
    }

    private static void assertPostingListMatches(TreeSet<Integer> expected, PostingList actual) throws IOException
    {
        for (int exp : expected)
            assertEquals(exp, actual.nextPosting());
        assertEquals(PostingList.END_OF_STREAM, actual.nextPosting());
    }
}
