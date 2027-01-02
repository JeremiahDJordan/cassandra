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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.agrona.collections.Int2IntHashMap;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.LikePatterns;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.TermsReader;
import org.apache.cassandra.index.sai.disk.v1.postings.LazyMergePostingList;
import org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryWriter;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentMeta;
import org.apache.cassandra.index.sai.disk.v10.dict.V10StringLeafBlock;
import org.apache.cassandra.index.sai.disk.v10.dict.V10UpperTrie;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PositionsCodec;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.geo.GeoKeyRanges;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.AutomatonQueries;
import org.apache.cassandra.index.sai.utils.RowIdWithByteComparable;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.PrefetchPoolUsage;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.PrefetchesTest;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.MockSchema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.cassandra.utils.vint.VIntCoding;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.ByteBuffersIndexOutput;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.SparseFixedBitSet;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

public class V10DictionaryTest
{
    @Rule
    public TemporaryFolder tempFolder = new TemporaryFolder();

    private static Config.DiskAccessMode origAccessMode;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
        origAccessMode = DatabaseDescriptor.getDiskAccessMode();
    }

    @After
    public void tearDown()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setDiskAccessMode(origAccessMode);
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();
    }

    @Test
    public void testStringDictionaryUncompressedLz4AndZstd() throws IOException
    {
        CompressionParams[] modes = new CompressionParams[]{ null, CompressionParams.lz4(4096), CompressionParams.zstd(4096) };
        for (CompressionParams comp : modes)
        {
            IndexContext ctx = SAITester.createIndexContext("str_idx", UTF8Type.instance);
            IndexComponents.ForWrite writeComps = newWriteComponents(ctx);

            TreeMap<String, int[]> oracle = new TreeMap<>((a, b) -> Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8),
                                                                                           b.getBytes(StandardCharsets.UTF_8)));
            // Mix grouped 220-byte prefixes, singletons, inline lists, external (>255) lists, and an oversized 5 KiB key
            StringBuilder longPrefix = new StringBuilder();
            for (int i = 0; i < 220; i++)
                longPrefix.append('p');
            String lp = longPrefix.toString();

            for (int i = 0; i < 600; i++)
            {
                String k = (i % 10 == 0)
                           ? lp + String.format("_%04d", i)
                           : String.format("term_%04d_%s", i, (i % 7 == 0) ? "match" : "other");
                int[] rows;
                if (i == 42 || i == 333)
                {
                    rows = new int[320];
                    for (int r = 0; r < rows.length; r++)
                        rows[r] = r * 5 + (i % 3);
                }
                else if (i % 5 == 0)
                {
                    rows = new int[]{ i, i + 100, i + 5000, i + 90_000 };
                }
                else
                {
                    rows = new int[]{ i * 7 + 1 };
                }
                oracle.put(k, rows);
            }
            char[] big = new char[5000];
            Arrays.fill(big, 'z');
            oracle.put(new String(big), new int[]{ 99_999 });

            SegmentMetadata.ComponentMetadataMap metas;
            try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
                 V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, comp, Integer.MAX_VALUE, oracle.size()))
            {
                for (Map.Entry<String, int[]> e : oracle.entrySet())
                {
                    byte[] kBytes = e.getKey().getBytes(StandardCharsets.UTF_8);
                    int[] rows = e.getValue();
                    int[] freqs = new int[rows.length];
                    for (int i = 0; i < rows.length; i++)
                        freqs[i] = (i % 4 == 0) ? 3 : 1;
                    writer.addRaw(kBytes, 0, kBytes.length, rows, freqs, rows.length);
                }
                metas = writer.complete();
                outputs.finish();
            }

            for (boolean mmapped : new boolean[]{ true, false })
            {
                try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, mmapped))
                {
                    // Exact hits (including oversized key, inline, external, and frequencies) and misses
                    for (Map.Entry<String, int[]> e : oracle.entrySet())
                    {
                        byte[] kBytes = e.getKey().getBytes(StandardCharsets.UTF_8);
                        try (PostingList pl = reader.exactMatch(kBytes, 0, kBytes.length, true, null))
                        {
                            assertThat(pl).isNotNull();
                            int[] expected = e.getValue();
                            for (int i = 0; i < expected.length; i++)
                            {
                                assertThat(pl.nextPosting()).isEqualTo(expected[i]);
                                assertThat(pl.frequency()).isEqualTo((i % 4 == 0) ? 3 : 1);
                            }
                            assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                        }
                    }
                    assertThat(reader.exactMatch("absent_key".getBytes(StandardCharsets.UTF_8), 0, 10, false, null)).isNull();
                    assertThat(reader.exactMatch("term_0042_miss".getBytes(StandardCharsets.UTF_8), 0, 14, false, null)).isNull();

                    // Range + LIKE automaton scan
                    CompiledAutomaton auto = LikePatterns.suffixAutomaton("match");
                    byte[] lo = "term_0010".getBytes(StandardCharsets.UTF_8);
                    byte[] hi = "term_0450".getBytes(StandardCharsets.UTF_8);
                    TreeSet<Integer> expectedRows = new TreeSet<>();
                    for (Map.Entry<String, int[]> e : oracle.entrySet())
                    {
                        if (e.getKey().compareTo("term_0010") >= 0 && e.getKey().compareTo("term_0450") <= 0 && e.getKey().endsWith("match"))
                        {
                            for (int r : e.getValue())
                                expectedRows.add(r);
                        }
                    }
                    try (PostingList pl = reader.rangeMatch(lo, true, hi, true, auto, queryContext(), bounds(0, 200_000), null, null))
                    {
                        assertThat(drain(pl)).containsExactlyElementsOf(expectedRows);
                    }

                    // Ordered ASC and DESC with LIKE filter across block boundaries
                    List<Integer> expectedOrdered = new ArrayList<>();
                    for (Map.Entry<String, int[]> e : oracle.entrySet())
                    {
                        if (e.getKey().endsWith("match"))
                        {
                            for (int r : e.getValue())
                                expectedOrdered.add(r);
                        }
                    }
                    assertThat(drainOrdered(reader.orderedPostings(null, true, null, true, auto, true, queryContext())))
                        .containsExactlyElementsOf(expectedOrdered);

                    List<Integer> expectedDesc = new ArrayList<>();
                    for (Map.Entry<String, int[]> e : oracle.descendingMap().entrySet())
                    {
                        if (e.getKey().endsWith("match"))
                        {
                            for (int r : e.getValue())
                                expectedDesc.add(r);
                        }
                    }
                    assertThat(drainOrdered(reader.orderedPostings(null, true, null, true, auto, false, queryContext())))
                        .containsExactlyElementsOf(expectedDesc);
                }
            }
        }
    }

    @Test
    public void testMissingPositionsAreCorruption() throws IOException
    {
        // only singletons, and singletons between lists
        for (int rowsOfOddTerms : new int[]{ 1, 4 })
        {
            IndexContext ctx = SAITester.createIndexContext("str_idx", UTF8Type.instance);
            IndexComponents.ForWrite writeComps = newWriteComponents(ctx);
            SegmentMetadata.ComponentMetadataMap metas;
            int terms = 8;
            try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
                 V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, terms))
            {
                for (int i = 0; i < terms; i++)
                {
                    int[] rows = new int[i % 2 == 0 ? 1 : rowsOfOddTerms];
                    int[] freqs = new int[rows.length];
                    Arrays.fill(freqs, 1);
                    for (int j = 0; j < rows.length; j++)
                        rows[j] = i * 10 + j;
                    writer.addRaw(new byte[]{ (byte) ('a' + i) }, 0, 1, rows, freqs, rows.length);
                }
                metas = writer.complete();
                outputs.finish();
            }

            try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, false))
            {
                for (int i = 0; i < terms; i++)
                {
                    byte[] term = { (byte) ('a' + i) };
                    assertThatThrownBy(() -> reader.exactMatch(term, 0, 1, true, true, null)).isInstanceOf(CorruptIndexException.class);
                }
            }
        }
    }

    @Test
    public void testUpperTriePageAlignedDenseForksAndLongChains() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("trie_idx", UTF8Type.instance);
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);

        // Generate prefix-of-another separators, >32-way dense forks, and >1200-byte shared chains across many leaves
        TreeMap<String, Integer> oracle = new TreeMap<>();
        StringBuilder chain = new StringBuilder();
        for (int i = 0; i < 1200; i++)
            chain.append((char) ('a' + (i % 3)));
        String longChain = chain.toString();

        oracle.put("a", 1);
        oracle.put("ab", 2);
        oracle.put("abc", 3);
        int row = 10;
        for (int b1 = 0; b1 < 40; b1++)
        {
            char c1 = (char) ('!' + b1);
            for (int b2 = 0; b2 < 35; b2++)
            {
                char c2 = (char) ('!' + b2);
                String key = (b1 % 7 == 0)
                             ? longChain + c1 + c2
                             : ("" + c1 + c2 + "_payload_" + b1 + '_' + b2);
                oracle.put(key, row++);
            }
        }

        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, null, Integer.MAX_VALUE, oracle.size()))
        {
            for (Map.Entry<String, Integer> e : oracle.entrySet())
            {
                byte[] k = e.getKey().getBytes(StandardCharsets.UTF_8);
                writer.addRaw(k, 0, k.length, new int[]{ e.getValue() }, null, 1);
            }
            metas = writer.complete();
            outputs.finish();
        }

        for (boolean mmapped : new boolean[]{ true, false })
        {
            try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, mmapped))
            {
                assertThat(reader.meta().numBlocks).isGreaterThan(10);
                for (Map.Entry<String, Integer> e : oracle.entrySet())
                {
                    byte[] k = e.getKey().getBytes(StandardCharsets.UTF_8);
                    try (PostingList pl = reader.exactMatch(k, 0, k.length, false, null))
                    {
                        assertThat(pl).isNotNull();
                        assertThat(pl.nextPosting()).isEqualTo(e.getValue().intValue());
                        assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                    }
                }
                assertThat(reader.exactMatch("aa".getBytes(StandardCharsets.UTF_8), 0, 2, false, null)).isNull();
                assertThat(reader.exactMatch((longChain + "~~").getBytes(StandardCharsets.UTF_8), 0, longChain.length() + 2, false, null)).isNull();
            }
        }
    }

    @Test
    public void testWideRangeBitsetSpilloverAndSparseSpanSafety() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("spill_idx", UTF8Type.instance);

        // 1. Dense spillover: pack 200 inline rows per term so 400 terms produce 80,000 rows (> 65,536 spill threshold)
        IndexComponents.ForWrite denseComps = newWriteComponents(ctx);
        TreeSet<Integer> expectedFiltered = new TreeSet<>();
        int filterLo = 10_000;
        int filterHi = 69_999;
        SegmentMetadata.ComponentMetadataMap denseMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(denseComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, null, Integer.MAX_VALUE, 400))
        {
            int[] rows = new int[200];
            for (int t = 0; t < 400; t++)
            {
                byte[] k = String.format("k_%04d", t).getBytes(StandardCharsets.UTF_8);
                int base = t * 200;
                for (int i = 0; i < 200; i++)
                {
                    rows[i] = base + i;
                    if (rows[i] >= filterLo && rows[i] <= filterHi)
                        expectedFiltered.add(rows[i]);
                }
                writer.addRaw(k, 0, k.length, rows, null, rows.length);
            }
            denseMetas = writer.complete();
            outputs.finish();
        }

        try (V10DictionaryReader reader = openReader(ctx, denseComps, denseMetas, false))
        {
            // Small range must NOT invoke firstRow() or lastRow()
            AtomicBoolean boundsInvoked = new AtomicBoolean(false);
            LazyMergePostingList.Rows spyBounds = new LazyMergePostingList.Rows()
            {
                @Override
                public int firstRow()
                {
                    boundsInvoked.set(true);
                    return filterLo;
                }

                @Override
                public int lastRow()
                {
                    boundsInvoked.set(true);
                    return filterHi;
                }

                @Override
                public int lastSegmentRow()
                {
                    return 79_999;
                }
            };
            try (PostingList small = reader.rangeMatch("k_0000".getBytes(StandardCharsets.UTF_8), true,
                                                       "k_0002".getBytes(StandardCharsets.UTF_8), true,
                                                       null, queryContext(), spyBounds, null, null))
            {
                assertThat(drain(small)).hasSize(600);
                assertThat(boundsInvoked.get()).isFalse();
            }

            // Full range spills to bitset, and filters cleanly to [filterLo, filterHi]
            try (PostingList spilled = reader.rangeMatch(null, true, null, true,
                                                         null, queryContext(), spyBounds, null, null))
            {
                assertThat(boundsInvoked.get()).isTrue();
                assertThat(drain(spilled)).containsExactlyElementsOf(expectedFiltered);
            }
        }

        // 2. Sparse 1-billion-row span must stay in compacted sparse mode without allocating a 125 MiB bitset
        IndexComponents.ForWrite sparseComps = newWriteComponents(ctx);
        TreeSet<Integer> sparseOracle = new TreeSet<>();
        SegmentMetadata.ComponentMetadataMap sparseMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(sparseComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, null, Integer.MAX_VALUE, 400))
        {
            int[] rows = new int[200];
            for (int t = 0; t < 400; t++)
            {
                byte[] k = String.format("s_%04d", t).getBytes(StandardCharsets.UTF_8);
                for (int i = 0; i < 200; i++)
                {
                    int r = (t == 399 && i == 199) ? 1_000_000_000 : (t * 200 + i);
                    rows[i] = r;
                    sparseOracle.add(r);
                }
                writer.addRaw(k, 0, k.length, rows, null, rows.length);
            }
            sparseMetas = writer.complete();
            outputs.finish();
        }
        try (V10DictionaryReader reader = openReader(ctx, sparseComps, sparseMetas, false);
             PostingList pl = reader.rangeMatch(null, true, null, true, null, queryContext(), bounds(0, 1_000_000_000), null, null))
        {
            assertThat(drain(pl)).containsExactlyElementsOf(sparseOracle);
        }
    }

    @Test
    public void testNumericColumnarDictionaryAuxPyramidAndFallback() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("num_idx", Int32Type.instance);

        // 1. Mixed Section B + delta bit-packed singletons + 3-level aux pyramid (base=8, fanout=8 -> level 2 span 512)
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);
        int numKeys = 65_000;
        int[] inlinePayload = new int[16];
        Map<Integer, int[]> oracle = new HashMap<>(numKeys);
        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, true, false, Integer.BYTES, null, 8, numKeys))
        {
            for (int k = 0; k < numKeys; k++)
            {
                int unsignedKey = k ^ 0x80000000;
                int[] rows;
                if (k < 4_000)
                {
                    // All-singleton contiguous region exercising FLAG_ROW_ID_DELTA_BITPACKED
                    rows = new int[]{ 500_000 + k };
                }
                else if (k % 250 == 0)
                {
                    // External list (>255 rows)
                    rows = new int[300];
                    for (int r = 0; r < rows.length; r++)
                        rows[r] = k + r * 3;
                }
                else
                {
                    // Multi-row inline list (<= MAX_INLINE_ROWS) to reach >520 numeric leaves compactly
                    for (int i = 0; i < inlinePayload.length; i++)
                        inlinePayload[i] = k * 300 + i * 200;
                    rows = inlinePayload.clone();
                }
                oracle.put(k, rows);
                writer.addRawInt4(unsignedKey, rows, rows.length);
            }
            metas = writer.complete();
            outputs.finish();
        }

        for (boolean mmapped : new boolean[]{ true, false })
        {
            try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, mmapped))
            {
                assertThat(reader.meta().hasAuxPyramid()).isTrue();
                assertThat(reader.meta().numBlocks).isGreaterThan(520);

                // Spot-check exact hits across singleton delta-bitpacked, inline, and external regions
                byte[] keyBuf = new byte[4];
                for (int k : new int[]{ 0, 123, 3999, 4000, 4250, 15000, numKeys - 1 })
                {
                    ByteArrayUtil.putInt(keyBuf, 0, k ^ 0x80000000);
                    assertThat(reader.count(keyBuf, true, keyBuf, true, queryContext())).isEqualTo(oracle.get(k).length);
                    try (PostingList pl = reader.exactMatch(keyBuf, 0, 4, false, null))
                    {
                        assertThat(pl).isNotNull();
                        assertThat(drain(pl)).containsExactly(Arrays.stream(oracle.get(k)).boxed().toArray(Integer[]::new));
                    }
                }

                // Wide range spanning across aux pyramid groups (verifies exact parity against independent oracle)
                byte[] lo = new byte[4];
                byte[] hi = new byte[4];
                ByteArrayUtil.putInt(lo, 0, 100 ^ 0x80000000);
                // Only the singleton region assigns a distinct row to each term.
                ByteArrayUtil.putInt(hi, 0, 3900 ^ 0x80000000);
                assertThat(reader.count(lo, false, hi, true, queryContext())).isEqualTo(3800);
                ByteArrayUtil.putInt(hi, 0, (numKeys - 100) ^ 0x80000000);
                TreeSet<Integer> expected = new TreeSet<>();
                for (int k = 100; k <= numKeys - 100; k++)
                {
                    for (int r : oracle.get(k))
                        expected.add(r);
                }
                try (PostingList pl = reader.rangeMatch(lo, true, hi, true, null, queryContext(), bounds(0, 25_000_000), null, null))
                {
                    assertThat(drain(pl)).containsExactlyElementsOf(expected);
                }
            }
        }

        // 2. Bounded memory fallback: tiny maxAuxMemoryBytes disables pyramid cleanly with identical range results
        IndexComponents.ForWrite fallbackComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap fallbackMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(fallbackComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, true, false, Integer.BYTES, null, 8, 2_000, 128L))
        {
            for (int k = 0; k < 2_000; k++)
                writer.addRawInt4(k ^ 0x80000000, new int[]{ k * 2, k * 2 + 1 }, 2);
            fallbackMetas = writer.complete();
            outputs.finish();
        }
        try (V10DictionaryReader reader = openReader(ctx, fallbackComps, fallbackMetas, false))
        {
            assertThat(reader.meta().hasAuxPyramid()).isFalse();
            byte[] lo = new byte[4];
            byte[] hi = new byte[4];
            ByteArrayUtil.putInt(lo, 0, 100 ^ 0x80000000);
            ByteArrayUtil.putInt(hi, 0, 1900 ^ 0x80000000);
            assertThat(reader.count(lo, true, hi, true, queryContext())).isEqualTo(1801 * 2);
            try (PostingList pl = reader.rangeMatch(lo, true, hi, true, null, queryContext(), bounds(0, 10_000), null, null))
            {
                assertThat(drain(pl)).hasSize(1801 * 2);
            }
        }

        // 3. Small segment below auxMinBlocks=64 omits unreachable aux groups cleanly
        IndexComponents.ForWrite exactBoundComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap exactBoundMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(exactBoundComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, true, false, Integer.BYTES, null, 64, 500))
        {
            for (int k = 0; k < 500; k++)
                writer.addRawInt4(k ^ 0x80000000, new int[]{ k }, 1);
            exactBoundMetas = writer.complete();
            outputs.finish();
        }
        try (V10DictionaryReader reader = openReader(ctx, exactBoundComps, exactBoundMetas, false))
        {
            assertThat(reader.meta().hasAuxPyramid()).isFalse();
        }
    }

    @Test
    public void testAbortedQueryContextCancelsOrderedLikeAndLazyMerge() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("abort_idx", UTF8Type.instance);
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);

        // 80 external lists (> default lazy merge threshold) to exercise LazyMergePostingList open/close balance on abort
        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, null, Integer.MAX_VALUE, 80))
        {
            int[] rows = new int[300];
            for (int t = 0; t < 80; t++)
            {
                byte[] k = String.format("ext_%03d", t).getBytes(StandardCharsets.UTF_8);
                for (int r = 0; r < rows.length; r++)
                    rows[r] = r * 10 + (t % 7);
                writer.addRaw(k, 0, k.length, rows, null, rows.length);
            }
            metas = writer.complete();
            outputs.finish();
        }

        int savedMaxLazy = TermsReader.getMaxLazyPostingLists();
        TermsReader.setMaxLazyPostingLists(8);
        try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, false))
        {
            AtomicInteger checkpoints = new AtomicInteger();
            AtomicBoolean armAbort = new AtomicBoolean(false);
            QueryEventListener.PostingListEventListener listener = QueryEventListener.PostingListEventListener.NO_OP;
            QueryContext abortCtx = new QueryContext()
            {
                @Override
                public void checkpoint()
                {
                    if (armAbort.get() || checkpoints.incrementAndGet() >= 5)
                        throw new RuntimeException("aborted");
                }
            };

            assertThatThrownBy(() -> {
                try (PostingList pl = reader.rangeMatch(null, true, null, true, null, abortCtx, bounds(0, 10_000), null, listener))
                {
                    drain(pl);
                }
            }).hasMessageContaining("aborted");
            assertThat(checkpoints.get()).isGreaterThanOrEqualTo(5);

            // Ordered LIKE cancellation
            armAbort.set(true);
            assertThatThrownBy(() -> {
                try (CloseableIterator<RowIdWithByteComparable> it = reader.orderedPostings(null, true, null, true,
                                                                                          LikePatterns.suffixAutomaton("0"), true, abortCtx))
                {
                    while (it.hasNext())
                        it.next();
                }
            }).hasMessageContaining("aborted");
        }
        finally
        {
            TermsReader.setMaxLazyPostingLists(savedMaxLazy);
        }
    }

    @Test
    public void testDictionaryCorruptionCaughtOnMmapAndChunkCache() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("corrupt_dict", UTF8Type.instance);
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, null, Integer.MAX_VALUE, 500))
        {
            for (int i = 0; i < 500; i++)
            {
                byte[] k = String.format("key_%05d", i).getBytes(StandardCharsets.UTF_8);
                writer.addRaw(k, 0, k.length, new int[]{ i }, null, 1);
            }
            metas = writer.complete();
            outputs.finish();
        }

        File origTerms = writeComps.get(IndexComponentType.TERMS_DATA).file();
        File origPostings = writeComps.get(IndexComponentType.POSTING_LISTS).file();
        File origCrc = writeComps.get(IndexComponentType.PAGE_CHECKSUMS).file();
        long termsPages = origTerms.length() >>> PageChecksums.PAGE_SHIFT;
        byte[] origBytes = java.nio.file.Files.readAllBytes(origTerms.toPath());
        SegmentMetadata.ComponentMetadata termsMeta = metas.get(IndexComponentType.TERMS_DATA);

        // Flip 1 bit inside leaf payload and verify PageChecksums rejects on both mmap and ChunkCache
        byte[] flipped = origBytes.clone();
        flipped[(int) termsMeta.root + 20] ^= 0x01;
        Path flippedPath = tempFolder.newFile("corrupt_terms.db").toPath();
        java.nio.file.Files.write(flippedPath, flipped);

        for (boolean mmapped : new boolean[]{ true, false })
        {
            if (!mmapped && ChunkCache.instance != null)
                ChunkCache.instance.clear();
            try (V10DictionaryReader reader = new V10DictionaryReader(ctx,
                                                                      openChecked(new File(flippedPath), origCrc, 0L, mmapped),
                                                                      openChecked(origPostings, origCrc, termsPages, mmapped),
                                                                      termsMeta,
                                                                      ByteComparable.Version.OSS50))
            {
                assertThatThrownBy(() -> reader.exactMatch("key_00010".getBytes(StandardCharsets.UTF_8), 0, 9, false, null))
                    .isInstanceOf(CorruptSSTableException.class);
            }
            catch (CorruptSSTableException expected)
            {
                // expected
            }
        }

        // Malformed metadata fails closed with CorruptIndexException
        SegmentMetadata.ComponentMetadataMap badMap = new SegmentMetadata.ComponentMetadataMap();
        badMap.put(IndexComponentType.TERMS_DATA, termsMeta.root, termsMeta.offset, termsMeta.length,
                   Collections.singletonMap("num_blocks", "0"));
        SegmentMetadata.ComponentMetadata badMeta = badMap.get(IndexComponentType.TERMS_DATA);
        assertThatThrownBy(() -> new V10DictionaryReader(ctx,
                                                         openChecked(origTerms, origCrc, 0L, false),
                                                         openChecked(origPostings, origCrc, termsPages, false),
                                                         badMeta,
                                                         ByteComparable.Version.OSS50))
            .isInstanceOf(CorruptIndexException.class);
    }

    @Test
    public void testMultiBlockAutomatonDfaAndOrderedParityOnMmapAndChunkCache() throws IOException
    {
        CompressionParams[] modes = new CompressionParams[]{ null, CompressionParams.lz4(4096), CompressionParams.zstd(4096) };
        String deepPrefix = "q".repeat(4200);
        for (CompressionParams comp : modes)
        {
            IndexContext ctx = SAITester.createIndexContext("auto_idx", UTF8Type.instance);
            IndexComponents.ForWrite writeComps = newWriteComponents(ctx);

            TreeMap<String, int[]> oracle = new TreeMap<>((a, b) -> Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8),
                                                                                           b.getBytes(StandardCharsets.UTF_8)));
            oracle.put("", new int[]{ 0 });
            oracle.put("a", new int[]{ 1 });
            oracle.put("é", new int[]{ 2 });
            oracle.put("😀", new int[]{ 3 });
            oracle.put("日_本", new int[]{ 4 });
            oracle.put("日x本", new int[]{ 5 });
            oracle.put("xé", new int[]{ 6 });
            oracle.put("日é本", new int[]{ 7 });
            for (int i = 0; i < 1600; i++)
            {
                String key = String.format("grp_%02d/item_%04d_%s", i % 19, i, (i % 13 == 0) ? "hit" : "miss");
                int[] rows = (i == 39 || i == 780)
                             ? new int[300]
                             : (i % 7 == 0 ? new int[]{ i + 10, i + 5000 } : new int[]{ i + 10 });
                if (rows.length == 300)
                {
                    for (int r = 0; r < rows.length; r++)
                        rows[r] = r * 4 + (i % 3);
                }
                oracle.put(key, rows);
            }
            for (int i = 0; i < 20; i++)
                oracle.put(deepPrefix + String.format("_%02d_hit", i), new int[]{ 50_000 + i });

            SegmentMetadata.ComponentMetadataMap metas;
            try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
                 V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, comp, Integer.MAX_VALUE, oracle.size()))
            {
                for (Map.Entry<String, int[]> e : oracle.entrySet())
                {
                    byte[] k = e.getKey().getBytes(StandardCharsets.UTF_8);
                    writer.addRaw(k, 0, k.length, e.getValue(), null, e.getValue().length);
                }
                metas = writer.complete();
                outputs.finish();
            }

            CompiledAutomaton[] patterns = new CompiledAutomaton[]
            {
                LikePatterns.suffixAutomaton("hit"),
                LikePatterns.containsAutomaton("item_07"),
                LikePatterns.patternAutomaton("grp_0_/item_0__0_hit"),
                LikePatterns.patternAutomaton("_"),
                LikePatterns.patternAutomaton("日_本"),
                LikePatterns.patternAutomaton("__p%"),
                LikePatterns.patternAutomaton("_é%"),
                LikePatterns.compileFuzzy(Operator.FUZZY, "grp_07/item_0007_mis", 2, ""),
                LikePatterns.compileFuzzy(Operator.FUZZY, "日x本é", 2, ""),
                LikePatterns.patternAutomaton("grp_00/item_0000_hit"), // SINGLE
                LikePatterns.patternAutomaton("%"), // ALL
                new CompiledAutomaton(Automata.makeEmpty(), true, true) // NONE
            };

            for (boolean mmapped : new boolean[]{ true, false })
            {
                try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, mmapped))
                {
                    assertThat(reader.meta().numBlocks).isGreaterThan(10);
                    for (CompiledAutomaton auto : patterns)
                    {
                        TreeSet<Integer> expectedRows = new TreeSet<>();
                        List<Integer> expectedAsc = new ArrayList<>();
                        for (Map.Entry<String, int[]> e : oracle.entrySet())
                        {
                            if (LikePatterns.accepts(auto, e.getKey().getBytes(StandardCharsets.UTF_8)))
                            {
                                for (int r : e.getValue())
                                {
                                    expectedRows.add(r);
                                    expectedAsc.add(r);
                                }
                            }
                        }
                        List<Integer> expectedDesc = new ArrayList<>();
                        for (Map.Entry<String, int[]> e : oracle.descendingMap().entrySet())
                        {
                            if (LikePatterns.accepts(auto, e.getKey().getBytes(StandardCharsets.UTF_8)))
                            {
                                for (int r : e.getValue())
                                    expectedDesc.add(r);
                            }
                        }

                        try (PostingList pl = reader.rangeMatch(null, true, null, true, auto, queryContext(), bounds(0, 100_000), null, null))
                        {
                            assertThat(drain(pl)).containsExactlyElementsOf(expectedRows);
                        }
                        assertThat(drainOrdered(reader.orderedPostings(null, true, null, true, auto, true, queryContext())))
                            .containsExactlyElementsOf(expectedAsc);
                        assertThat(drainOrdered(reader.orderedPostings(null, true, null, true, auto, false, queryContext())))
                            .containsExactlyElementsOf(expectedDesc);
                    }

                    // SINGLE automaton outside bounds returns empty.
                    CompiledAutomaton single = LikePatterns.patternAutomaton("grp_00/item_0000_hit");
                    byte[] lo = "grp_01".getBytes(StandardCharsets.UTF_8);
                    try (PostingList pl = reader.rangeMatch(lo, true, null, true, single, queryContext(), bounds(0, 100_000), null, null))
                    {
                        assertThat(drain(pl)).isEmpty();
                    }

                    // QueryContext cancellation aborts DFA automaton rangeMatch cleanly.
                    QueryContext abortCtx = new QueryContext()
                    {
                        @Override
                        public void checkpoint()
                        {
                            throw new RuntimeException("automaton-aborted");
                        }
                    };
                    assertThatThrownBy(() -> reader.rangeMatch(null, true, null, true, LikePatterns.suffixAutomaton("hit"),
                                                               abortCtx, bounds(0, 100_000), null, null))
                        .hasMessageContaining("automaton-aborted");
                }
                if (!mmapped)
                    ChunksInUse.assertNone();
            }
        }
    }

    private IndexComponents.ForWrite newWriteComponents(IndexContext ctx) throws IOException
    {
        Descriptor sstableDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexDescriptor desc = IndexDescriptor.empty(sstableDesc, SAITester.EMPTY_COMPARATOR);
        return desc.newPerIndexComponentsForWrite(ctx);
    }

    @Test
    public void testUpperTrieUnaryRunsAndBoundaries() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("upper_trie_idx", UTF8Type.instance);
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);

        // Include empty key, 1-byte keys, multi-byte UTF-8, and long shared-prefix URLs producing deep
        // SingleNoPayload4 unary runs and a multi-page upper trie.
        TreeMap<byte[], Integer> keys = new TreeMap<>((a, b) -> Arrays.compareUnsigned(a, 0, a.length, b, 0, b.length));
        int row = 0;
        keys.put(new byte[0], row++);
        for (int b = 0; b < 32; b++)
            keys.put(new byte[]{ (byte) (b * 8) }, row++);

        String[] prefixes = new String[]
        {
            "https://service-alpha.internal.example.com/api/v1/tenants/organization-0001/projects/",
            "https://service-alpha.internal.example.com/api/v1/tenants/organization-0002/projects/",
            "https://service-beta.internal.example.com/documents/archive/2026/quarter-four/items/",
            "utf8-\u00e9\u00e8\u00ea-\u4e2d\u6587-\ud83d\ude80/long-shared-segment-path-for-unary-chains/"
        };
        for (int p = 0; p < prefixes.length; p++)
        {
            for (int i = 0; i < 2400; i++)
            {
                String s = prefixes[p] + String.format("tenant-%02d/resource-identifier-%06d/leaf-value-%04d", i % 37, i, (i * 97) % 9973);
                keys.put(s.getBytes(StandardCharsets.UTF_8), row++);
            }
        }
        // Add prefix-of-another-key chains to exercise PayloadOnly and prefix-payload fallback paths.
        String chainBase = "https://chain.example.com/prefix-test-path/";
        for (int len = 1; len <= 48; len++)
        {
            StringBuilder sb = new StringBuilder(chainBase);
            for (int k = 0; k < len; k++)
                sb.append((char) ('a' + (k % 26)));
            keys.put(sb.toString().getBytes(StandardCharsets.UTF_8), row++);
        }

        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, null, Integer.MAX_VALUE, keys.size()))
        {
            for (Map.Entry<byte[], Integer> entry : keys.entrySet())
                writer.addRaw(entry.getKey(), 0, entry.getKey().length, new int[]{ entry.getValue().intValue() }, null, 1);
            metas = writer.complete();
            outputs.finish();
        }

        for (boolean mmapped : new boolean[]{ true, false })
        {
            if (!mmapped && ChunkCache.instance != null)
                ChunkCache.instance.clear();
            try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, mmapped))
            {
                assertThat(reader.meta().numBlocks).isGreaterThan(50);
                assertThat(reader.meta().trieRoot - reader.meta().blocksEnd).isGreaterThan(PageAware.PAGE_SIZE);
                for (Map.Entry<byte[], Integer> entry : keys.entrySet())
                {
                    byte[] k = entry.getKey();
                    try (PostingList pl = reader.exactMatch(k, 0, k.length, false, null))
                    {
                        assertThat(pl).as("mmapped=%s len=%d", mmapped, k.length).isNotNull();
                        assertThat(drain(pl)).containsExactly(entry.getValue());
                    }
                    // Probe immediate successor and truncated prefix misses across unary runs
                    byte[] miss = Arrays.copyOf(k, k.length + 1);
                    miss[k.length] = (byte) 0xFF;
                    if (!keys.containsKey(miss))
                    {
                        try (PostingList pl = reader.exactMatch(miss, 0, miss.length, false, null))
                        {
                            assertThat(pl).isNull();
                        }
                    }
                }
            }
            if (!mmapped)
                ChunksInUse.assertNone();
        }
    }

    @Test
    public void testCorruptResolveFloorRelAndExtendedVIntOverflowRejected() throws IOException
    {
        // 1. Corrupt negative-overflow extended VInt (15 + Integer.MAX_VALUE) rejected on ByteBuffer and byte[] paths
        byte[] overflowSuffixSecA;
        try (DataOutputBuffer out = new DataOutputBuffer(64))
        {
            out.writeByte(0); // blockPrefixLen = 0
            out.writeShort(1); // numRestarts = 1
            out.writeShort(0); // restartOffset[0] = 0
            out.writeByte(0x0F); // shared = 0, suffixLen = 15 (extended VInt follows)
            VIntCoding.writeUnsignedVInt32(Integer.MAX_VALUE, out);
            out.write(new byte[8]);
            overflowSuffixSecA = Arrays.copyOf(out.getData(), out.getLength());
        }

        byte[] overflowSharedSecA;
        try (DataOutputBuffer out = new DataOutputBuffer(64))
        {
            out.writeByte(0); // blockPrefixLen = 0
            out.writeShort(1); // numRestarts = 1
            out.writeShort(0); // restartOffset[0] = 0
            out.writeByte(0x02); // entry 0: "aa"
            out.writeByte('a');
            out.writeByte('a');
            out.writeByte(0xF1); // entry 1: shared = 15 (extended VInt follows), suffixLen = 1
            VIntCoding.writeUnsignedVInt32(Integer.MAX_VALUE, out);
            out.writeByte('b');
            overflowSharedSecA = Arrays.copyOf(out.getData(), out.getLength());
        }

        byte[] probeA = "a".getBytes(StandardCharsets.UTF_8);
        byte[] probeAb = "ab".getBytes(StandardCharsets.UTF_8);
        CompiledAutomaton suffixB = LikePatterns.suffixAutomaton("b");

        for (boolean direct : new boolean[]{ false, true })
        {
            ByteBuffer sufBuf = toBuffer(overflowSuffixSecA, direct);
            assertThatThrownBy(() -> V10StringLeafBlock.findExact(sufBuf, 0, overflowSuffixSecA.length, 1, 0, probeA, 0, 1, "corrupt"))
                .isInstanceOf(CorruptIndexException.class);
            assertThatThrownBy(() -> V10StringLeafBlock.findLowerBound(sufBuf, 0, overflowSuffixSecA.length, 1, 0, probeA, 0, 1, true, "corrupt"))
                .isInstanceOf(CorruptIndexException.class);
            assertThatThrownBy(() -> V10StringLeafBlock.scanAutomatonTerms(sufBuf, 0, overflowSuffixSecA.length, 1, 0, 0, 1,
                                                                           suffixB, new V10StringLeafBlock.ScanState(), idx -> {}, "corrupt"))
                .isInstanceOf(CorruptIndexException.class);

            ByteBuffer shBuf = toBuffer(overflowSharedSecA, direct);
            assertThatThrownBy(() -> V10StringLeafBlock.findExact(shBuf, 0, overflowSharedSecA.length, 2, 0, probeAb, 0, 2, "corrupt"))
                .isInstanceOf(CorruptIndexException.class);
            assertThatThrownBy(() -> V10StringLeafBlock.findLowerBound(shBuf, 0, overflowSharedSecA.length, 2, 0, probeAb, 0, 2, true, "corrupt"))
                .isInstanceOf(CorruptIndexException.class);
            assertThatThrownBy(() -> V10StringLeafBlock.scanAutomatonTerms(shBuf, 0, overflowSharedSecA.length, 2, 0, 0, 2,
                                                                           suffixB, new V10StringLeafBlock.ScanState(), idx -> {}, "corrupt"))
                .isInstanceOf(CorruptIndexException.class);
        }

        // 2. Corrupt upper trie resolveFloorRel: out-of-bounds relOffset and non-decreasing child loop
        IndexContext ctx = SAITester.createIndexContext("corrupt_trie_idx", UTF8Type.instance);
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, null, Integer.MAX_VALUE, 2000))
        {
            for (int i = 0; i < 2000; i++)
            {
                byte[] k = String.format("corrupt_trie_key_%05d", i).getBytes(StandardCharsets.UTF_8);
                writer.addRaw(k, 0, k.length, new int[]{ i }, null, 1);
            }
            metas = writer.complete();
            outputs.finish();
        }

        File origTerms = writeComps.get(IndexComponentType.TERMS_DATA).file();
        File origPostings = writeComps.get(IndexComponentType.POSTING_LISTS).file();
        File origCrc = writeComps.get(IndexComponentType.PAGE_CHECKSUMS).file();
        long origTermsPages = origTerms.length() >>> PageChecksums.PAGE_SHIFT;
        byte[] origBytes = java.nio.file.Files.readAllBytes(origTerms.toPath());
        SegmentMetadata.ComponentMetadata termsMeta = metas.get(IndexComponentType.TERMS_DATA);
        V10SegmentMeta segMeta = V10SegmentMeta.fromComponentMetadata(termsMeta, ctx.getKeyspace(), ctx.getTable(),
                                                                      origBytes.length, origTerms.path());
        long blocksEnd = segMeta.blocksEnd;
        long dataEnd = segMeta.dataEnd;
        int triePos = (int) blocksEnd;
        if (PageAware.bytesLeftInPage(triePos) < 16)
            triePos = (int) PageAware.padded(triePos);
        int triePage = triePos & ~((int) PageChecksums.PAGE_MASK);

        // Case 2a: PayloadOnly relOffset >= blocksSpan reached via resolveFloorRel and floor
        byte[] oobBytes = origBytes.clone();
        oobBytes[triePos] = 0x04; // PayloadOnly, 4-byte payload
        ByteArrayUtil.putInt(oobBytes, triePos + 1, 0x7FFF_0000);
        oobBytes[triePos + 5] = 0x15; // SingleNoPayload4, delta -5 -> triePos
        oobBytes[triePos + 6] = 'a';
        Path oobPath = tempFolder.newFile("corrupt_trie_oob.db").toPath();
        java.nio.file.Files.write(oobPath, oobBytes);
        File oobCrc = writeChecksumsFile(oobBytes, "corrupt_trie_oob_crc.db");

        Map<String, String> oobAttrs = new HashMap<>(termsMeta.attributes);
        oobAttrs.put("trie_root", Long.toString(triePos + 5L));
        SegmentMetadata.ComponentMetadataMap oobMap = new SegmentMetadata.ComponentMetadataMap();
        oobMap.put(IndexComponentType.TERMS_DATA, termsMeta.root, termsMeta.offset, termsMeta.length, oobAttrs);
        byte[] probeB = "b".getBytes(StandardCharsets.UTF_8);
        CompiledAutomaton suffixX = LikePatterns.suffixAutomaton("x");
        try (V10DictionaryReader reader = new V10DictionaryReader(ctx,
                                                                  openChecked(new File(oobPath), oobCrc, 0L, false),
                                                                  openChecked(origPostings, origCrc, origTermsPages, false),
                                                                  oobMap.get(IndexComponentType.TERMS_DATA),
                                                                  ByteComparable.Version.OSS50))
        {
            assertThatThrownBy(() -> reader.rangeMatch(probeB, true, null, true, suffixX, queryContext(), bounds(0, 2000), null, null))
                .isInstanceOf(CorruptIndexException.class);
            assertThatThrownBy(() -> reader.rangeMatch(probeB, true, null, true, null, queryContext(), bounds(0, 2000), null, null))
                .isInstanceOf(CorruptIndexException.class);
        }

        // Case 2b: Non-decreasing child pointer (delta 0 self-loop) inside resolveFloorRel and floor
        byte[] loopBytes = origBytes.clone();
        loopBytes[triePos] = 0x10; // SingleNoPayload4, delta 0 -> self-loop
        loopBytes[triePos + 1] = 'a';
        loopBytes[triePos + 2] = 0x12; // SingleNoPayload4, delta -2 -> triePos
        loopBytes[triePos + 3] = 'a';
        Path loopPath = tempFolder.newFile("corrupt_trie_loop.db").toPath();
        java.nio.file.Files.write(loopPath, loopBytes);
        File loopCrc = writeChecksumsFile(loopBytes, "corrupt_trie_loop_crc.db");

        Map<String, String> loopAttrs = new HashMap<>(termsMeta.attributes);
        loopAttrs.put("trie_root", Long.toString(triePos + 2L));
        SegmentMetadata.ComponentMetadataMap loopMap = new SegmentMetadata.ComponentMetadataMap();
        loopMap.put(IndexComponentType.TERMS_DATA, termsMeta.root, termsMeta.offset, termsMeta.length, loopAttrs);
        try (V10DictionaryReader reader = new V10DictionaryReader(ctx,
                                                                  openChecked(new File(loopPath), loopCrc, 0L, false),
                                                                  openChecked(origPostings, origCrc, origTermsPages, false),
                                                                  loopMap.get(IndexComponentType.TERMS_DATA),
                                                                  ByteComparable.Version.OSS50))
        {
            assertThatThrownBy(() -> reader.rangeMatch(probeB, true, null, true, suffixX, queryContext(), bounds(0, 2000), null, null))
                .isInstanceOf(CorruptIndexException.class);
            assertThatThrownBy(() -> reader.rangeMatch(probeB, true, null, true, null, queryContext(), bounds(0, 2000), null, null))
                .isInstanceOf(CorruptIndexException.class);
        }

        // Case 2c: a node with a transition starts on the last byte of its page
        byte[] truncatedBytes = origBytes.clone();
        int lastByte = triePage + PageAware.PAGE_SIZE - 1;
        assertThat((long) lastByte).isLessThan(dataEnd);
        truncatedBytes[lastByte] = 0x10;
        Path truncatedPath = tempFolder.newFile("corrupt_trie_truncated.db").toPath();
        java.nio.file.Files.write(truncatedPath, truncatedBytes);
        File truncatedCrc = writeChecksumsFile(truncatedBytes, "corrupt_trie_truncated_crc.db");

        Map<String, String> truncatedAttrs = new HashMap<>(termsMeta.attributes);
        truncatedAttrs.put("trie_root", Long.toString(lastByte));
        SegmentMetadata.ComponentMetadataMap truncatedMap = new SegmentMetadata.ComponentMetadataMap();
        truncatedMap.put(IndexComponentType.TERMS_DATA, termsMeta.root, termsMeta.offset, termsMeta.length, truncatedAttrs);
        try (V10DictionaryReader reader = new V10DictionaryReader(ctx,
                                                                  openChecked(new File(truncatedPath), truncatedCrc, 0L, false),
                                                                  openChecked(origPostings, origCrc, origTermsPages, false),
                                                                  truncatedMap.get(IndexComponentType.TERMS_DATA),
                                                                  ByteComparable.Version.OSS50))
        {
            assertThatThrownBy(() -> reader.rangeMatch(probeB, true, null, true, null, queryContext(), bounds(0, 2000), null, null))
                .isInstanceOf(CorruptIndexException.class);
        }
        ChunksInUse.assertNone();
    }

    /**
     * Each pair of keys has a long prefix of its own, so the separators of the blocks fill many pages of the trie.
     */
    @Test
    public void testAbortedQueryStopsReadingUpperTrie() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("walk_idx", UTF8Type.instance);
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);
        int pairs = 40;
        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, null, Integer.MAX_VALUE, 2 * pairs))
        {
            for (int i = 0; i < 2 * pairs; i++)
            {
                byte[] k = (String.format("%03d", i / 2) + "p".repeat(3000) + i % 2 + "s".repeat(3000)).getBytes(StandardCharsets.UTF_8);
                writer.addRaw(k, 0, k.length, new int[]{ i }, null, 1);
            }
            metas = writer.complete();
            outputs.finish();
        }

        File terms = writeComps.get(IndexComponentType.TERMS_DATA).file();
        File postings = writeComps.get(IndexComponentType.POSTING_LISTS).file();
        File crcFile = writeComps.get(IndexComponentType.PAGE_CHECKSUMS).file();
        long termsPages = terms.length() >>> PageChecksums.PAGE_SHIFT;
        AtomicInteger reads = new AtomicInteger();
        FileChannel channel = spy(FileChannel.open(terms.toPath()));
        doAnswer(read -> {
            reads.incrementAndGet();
            return read.callRealMethod();
        }).when(channel).read(any(ByteBuffer.class), anyLong());
        FileHandle termsHandle;
        try (FileHandle crcHandle = openSelfChecked(crcFile, false))
        {
            termsHandle = new FileHandle.Builder(terms).order(ByteOrder.BIG_ENDIAN)
                                                       .bufferSize(PageAware.PAGE_SIZE)
                                                       .comparePages(new PageChecksums(terms, crcHandle.sharedCopy(), 0L, 0L, terms.length(), null))
                                                       .complete(file -> new ChannelProxy(file, channel));
        }
        CompiledAutomaton broad = LikePatterns.containsAutomaton("absent");
        try (V10DictionaryReader reader = new V10DictionaryReader(ctx, termsHandle, openChecked(postings, crcFile, termsPages, false),
                                                                  metas.get(IndexComponentType.TERMS_DATA), ByteComparable.Version.OSS50))
        {
            int triePages = (int) ((reader.meta().trieRoot - reader.meta().blocksEnd) / PageAware.PAGE_SIZE);
            assertThat(triePages).isGreaterThan(20);

            // the query times out once the search has begun
            AtomicBoolean hasBegun = new AtomicBoolean();
            QueryContext abortCtx = new QueryContext()
            {
                @Override
                public void checkpoint()
                {
                    if (hasBegun.getAndSet(true))
                        throw new AbortedOperationException();
                }
            };
            reads.set(0);
            assertThatThrownBy(() -> reader.rangeMatch(null, true, null, true, broad, abortCtx, bounds(0, 2 * pairs), null, null))
                .isInstanceOf(AbortedOperationException.class);
            assertThat(reads.get()).isLessThan(triePages / 2);
        }
    }

    /**
     * The blocks of many keys are the same however the pages of the trie come, mapped, through the chunk cache, or
     * without it.
     */
    @Test
    public void testBlockPositions() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("positions_idx", LongType.instance);
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);
        int numKeys = 600_000;
        long[] keys = new long[numKeys / 200];
        Random random = new Random(5);
        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, true, false, Long.BYTES, null, Integer.MAX_VALUE, numKeys))
        {
            long key = 0;
            for (int i = 0; i < numKeys; i++)
            {
                key += 1 + (random.nextLong() >>> 20);
                writer.addRawInt8(key, new int[]{ i }, 1);
                if (i % 200 == 0)
                    keys[i / 200] = key - i / 200 % 2;
            }
            metas = writer.complete();
            outputs.finish();
        }

        long[] expected;
        int triePages;
        try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, true);
             V10DictionaryReader.BlockPositions positions = reader.new BlockPositions(queryContext()))
        {
            // with a part of a page at the start and at the end
            triePages = (int) ((reader.meta().trieRoot - reader.meta().blocksEnd) / PageAware.PAGE_SIZE) + 2;
            assertThat(triePages).isGreaterThan(4);
            expected = positions.of(keys);
            assertThat(expected[keys.length - 1]).isGreaterThan(expected[0]);
        }

        File terms = writeComps.get(IndexComponentType.TERMS_DATA).file();
        File postings = writeComps.get(IndexComponentType.POSTING_LISTS).file();
        File crcFile = writeComps.get(IndexComponentType.PAGE_CHECKSUMS).file();
        long termsPages = terms.length() >>> PageChecksums.PAGE_SHIFT;
        AtomicInteger reads = new AtomicInteger();
        for (ChunkCache cache : new ChunkCache[]{ ChunkCache.instance, null })
        {
            FileChannel channel = spy(FileChannel.open(terms.toPath()));
            doAnswer(read -> {
                Object bytes = read.callRealMethod();
                // not the one that finds the end of the file
                if ((int) bytes > 0)
                    reads.incrementAndGet();
                return bytes;
            }).when(channel).read(any(ByteBuffer.class), anyLong());
            FileHandle termsHandle;
            try (FileHandle crcHandle = openSelfChecked(crcFile, false))
            {
                termsHandle = new FileHandle.Builder(terms).order(ByteOrder.BIG_ENDIAN)
                                                           .bufferSize(PageAware.PAGE_SIZE)
                                                           .comparePages(new PageChecksums(terms, crcHandle.sharedCopy(), 0L, 0L, terms.length(), null))
                                                           .withChunkCache(cache)
                                                           .complete(file -> new ChannelProxy(file, channel));
            }
            try (V10DictionaryReader reader = new V10DictionaryReader(ctx, termsHandle, openChecked(postings, crcFile, termsPages, false),
                                                                      metas.get(IndexComponentType.TERMS_DATA), ByteComparable.Version.OSS50))
            {
                // as many pages at once as there are, one, or none
                for (long maxInFlight : new long[]{ Long.MAX_VALUE, PageAware.PAGE_SIZE, 0 })
                {
                    if (cache != null)
                        cache.clear();
                    reads.set(0);
                    try (Prefetches prefetches = PrefetchesTest.limitedTo(maxInFlight);
                         V10DictionaryReader.BlockPositions positions = reader.new BlockPositions(new LoadingContext(prefetches)))
                    {
                        assertThat(positions.of(keys)).isEqualTo(expected);
                        assertThat(prefetches.available()).isEqualTo(maxInFlight);
                    }
                    if (cache != null)
                        assertThat(reads.get()).isLessThanOrEqualTo(triePages);

                    // the query times out during the first read
                    if (cache != null)
                        cache.clear();
                    reads.set(0);
                    try (Prefetches prefetches = PrefetchesTest.limitedTo(maxInFlight);
                         V10DictionaryReader.BlockPositions positions = reader.new BlockPositions(new LoadingContext(prefetches)
                         {
                             @Override
                             boolean isAborted()
                             {
                                 return reads.get() > 0;
                             }
                         }))
                    {
                        assertThatThrownBy(() -> positions.of(keys)).isInstanceOf(AbortedOperationException.class);
                    }
                    assertThat(reads.get()).isLessThanOrEqualTo(2);
                }

                // a search gives back the room of the loads that haven't begun when it ends, not when the query does
                if (cache != null)
                {
                    long maxInFlight = 4 * PageAware.PAGE_SIZE;
                    cache.clear();
                    try (Prefetches prefetches = PrefetchPoolUsage.withoutThreads(maxInFlight))
                    {
                        QueryContext context = new LoadingContext(prefetches);
                        try (V10DictionaryReader.BlockPositions positions = reader.new BlockPositions(context))
                        {
                            assertThat(positions.of(keys)).isEqualTo(expected);
                            assertThat(prefetches.available()).isLessThan(maxInFlight);
                        }
                        assertThat(prefetches.available()).isEqualTo(maxInFlight);

                        GeoKeyRanges ranges = new GeoKeyRanges();
                        ranges.add(keys[0], keys[keys.length - 1], true);
                        assertThat(reader.numericRangesCount(ranges, key -> true, context)).isGreaterThan(0);
                        assertThat(prefetches.available()).isEqualTo(maxInFlight);
                    }
                }
            }
        }
    }

    private static class LoadingContext extends QueryContext
    {
        private final Prefetches prefetches;

        private LoadingContext(Prefetches prefetches)
        {
            this.prefetches = prefetches;
        }

        @Override
        public Prefetches prefetches()
        {
            return prefetches;
        }

        @Override
        public void checkpoint()
        {
            if (isAborted())
                throw new AbortedOperationException();
        }

        boolean isAborted()
        {
            return false;
        }
    }

    @Test
    public void testChunkCacheCrossPageDeferredSectionBMultipleMatchesInSameBlock() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("cross_page_secb_idx", UTF8Type.instance);
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);

        // High min-compress-ratio LZ4 keeps Section A uncompressed while allowing blocks to pack across
        // 4 KiB page boundaries so header + Section A stay on one page while Section B crosses to the next.
        CompressionParams crossPageUncompressed = CompressionParams.lz4(4096, 128);
        TreeMap<String, int[]> oracle = new TreeMap<>((a, b) -> Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8),
                                                                                       b.getBytes(StandardCharsets.UTF_8)));
        for (int i = 0; i < 160; i++)
        {
            String key = String.format("k%03d_%s", i, (i % 2 == 0) ? "hit" : "miss");
            int[] rows = new int[40];
            for (int r = 0; r < rows.length; r++)
                rows[r] = i * 500 + r * 3 + 1;
            oracle.put(key, rows);
        }

        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, crossPageUncompressed, Integer.MAX_VALUE, oracle.size()))
        {
            for (Map.Entry<String, int[]> e : oracle.entrySet())
            {
                byte[] k = e.getKey().getBytes(StandardCharsets.UTF_8);
                writer.addRaw(k, 0, k.length, e.getValue(), null, e.getValue().length);
            }
            metas = writer.complete();
            outputs.finish();
        }

        // Verify at least one uncompressed multi-entry leaf block defers Section B across a 4 KiB page boundary.
        File termsFile = writeComps.get(IndexComponentType.TERMS_DATA).file();
        File crcFile = writeComps.get(IndexComponentType.PAGE_CHECKSUMS).file();
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();
        int deferredMultiEntryBlocks = 0;
        try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, false);
             FileHandle fh = openChecked(termsFile, crcFile, 0L, false);
             V10RebuffererPageSource source = new V10RebuffererPageSource(fh);
             V10BlockCodec.BlockView view = new V10BlockCodec.BlockView())
        {
            V10PageCursor cursor = new V10PageCursor(source);
            long cur = reader.meta().blocksStart;
            while (cur < reader.meta().blocksEnd)
            {
                V10BlockCodec.readSectionAOnly(cursor, cur, reader.meta().blocksEnd, crossPageUncompressed, view);
                if (view.secBBuf == null
                    && (view.flags & V10BlockCodec.FLAG_SECTION_A_COMPRESSED) == 0
                    && view.entryCount >= 6)
                    deferredMultiEntryBlocks++;
                cur = view.nextBlockStart;
            }
            assertThat(deferredMultiEntryBlocks).isGreaterThan(0);

            CompiledAutomaton hitAuto = LikePatterns.suffixAutomaton("hit");
            TreeSet<Integer> expectedRows = new TreeSet<>();
            for (Map.Entry<String, int[]> e : oracle.entrySet())
            {
                if (!e.getKey().endsWith("hit"))
                    continue;
                for (int r : e.getValue())
                    expectedRows.add(r);
            }

            try (PostingList pl = reader.rangeMatch(null, true, null, true, hitAuto, queryContext(), bounds(0, 200_000), null, null))
            {
                assertThat(drain(pl)).containsExactlyElementsOf(expectedRows);
            }
        }
        ChunksInUse.assertNone();
    }

    @Test
    public void testLiteralContainsParityAndEdgeCases() throws IOException
    {
        CompressionParams[] modes = new CompressionParams[]{ null, CompressionParams.lz4(4096) };
        for (CompressionParams comp : modes)
        {
            IndexContext ctx = SAITester.createIndexContext("lit_contains_idx", UTF8Type.instance);
            IndexComponents.ForWrite writeComps = newWriteComponents(ctx);

            TreeMap<String, int[]> oracle = new TreeMap<>((a, b) -> Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8),
                                                                                           b.getBytes(StandardCharsets.UTF_8)));
            oracle.put("", new int[]{ 0 });
            oracle.put("a", new int[]{ 1 });
            oracle.put("aaab", new int[]{ 2 });
            oracle.put("aaaaab", new int[]{ 3 });
            oracle.put("abababac", new int[]{ 4 });
            oracle.put("café_latte", new int[]{ 5 });
            oracle.put("prefix_日_本_suffix", new int[]{ 6 });
            oracle.put("emoji_😀_middle_😀_end", new int[]{ 7 });

            // Terms where needle[0] is adjacent to a byte differing in the lowest bit, with front-coded followers
            oracle.put("bcbx12345", new int[]{ 8 });
            oracle.put("bcbx12345_follower", new int[]{ 9 });
            oracle.put("bcat_and_more_text", new int[]{ 10 });
            oracle.put("bcat_and_more_text_next", new int[]{ 11 });
            oracle.put("course_materials", new int[]{ 12 });
            oracle.put("course_materials_2", new int[]{ 13 });
            oracle.put("nurse practitioner x", new int[]{ 14 });
            oracle.put("de", new int[]{ 15 });
            oracle.put("de_01234567", new int[]{ 16 });
            oracle.put("ut", new int[]{ 17 });
            oracle.put("ut_01234567", new int[]{ 18 });

            // Block-prefix group where every term shares a prefix containing the needle "shared_needle"
            for (int i = 0; i < 64; i++)
                oracle.put(String.format("blk_shared_needle_grp_%03d", i), new int[]{ 100 + i });

            // Boundary straddling and 8-byte alignment positions in suffix
            String sharedBase = "align_prefix_0123456789_";
            for (int pad = 0; pad < 24; pad++)
            {
                String term = sharedBase + "x".repeat(pad) + "WXYZ" + "y".repeat(24 - pad);
                oracle.put(term, new int[]{ 200 + pad });
            }
            // Shared prefix ending right inside needle ("boundary_mark")
            oracle.put("straddle_head_bound", new int[]{ 300 });
            oracle.put("straddle_head_boundary_mark_1", new int[]{ 301 });
            oracle.put("straddle_head_boundary_mark_2", new int[]{ 302 });
            oracle.put("straddle_head_boundary_miss", new int[]{ 303 });
            oracle.put("straddle_head_bounz", new int[]{ 304 });

            // External posting list (> 255 rows) and inline lists
            int[] extRows = new int[300];
            for (int r = 0; r < extRows.length; r++)
                extRows[r] = 1000 + r * 2;
            oracle.put("ext_contains_target_term", extRows);

            // Randomized corpus covering varied lengths, UTF-8, and overlapping prefixes
            Random rng = new Random(1337L);
            String[] tokens = { "aa", "ab", "ba", "café", "日", "😀", "αβ", "01234567", "needle", "xyz", "q" };
            for (int i = 0; i < 600; i++)
            {
                StringBuilder sb = new StringBuilder();
                int parts = 2 + rng.nextInt(7);
                for (int p = 0; p < parts; p++)
                    sb.append(tokens[rng.nextInt(tokens.length)]);
                sb.append('_').append(i);
                int rowCount = (i % 9 == 0) ? 4 : 1;
                int[] rows = new int[rowCount];
                for (int r = 0; r < rowCount; r++)
                    rows[r] = 5000 + i * 10 + r;
                oracle.put(sb.toString(), rows);
            }

            SegmentMetadata.ComponentMetadataMap metas;
            try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
                 V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, comp, Integer.MAX_VALUE, oracle.size()))
            {
                for (Map.Entry<String, int[]> e : oracle.entrySet())
                {
                    byte[] k = e.getKey().getBytes(StandardCharsets.UTF_8);
                    writer.addRaw(k, 0, k.length, e.getValue(), null, e.getValue().length);
                }
                metas = writer.complete();
                outputs.finish();
            }

            String[] needles = {
                "aaab", "ababac", "shared_needle", "WXYZ", "boundary_mark",
                "café", "日_本", "😀", "αβ", "target",
                "01234567", "align_prefix_0123456789_xxxxxxxW",
                "head_bound", "xy", "qqqqq_absent", "ab",
                "bb", "re", "bat", "ee", "tt"
            };

            for (boolean mmapped : new boolean[]{ true, false })
            {
                try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, mmapped))
                {
                    for (String needleStr : needles)
                    {
                        byte[] needle = needleStr.getBytes(StandardCharsets.UTF_8);
                        TreeSet<Integer> expected = new TreeSet<>();
                        for (Map.Entry<String, int[]> e : oracle.entrySet())
                        {
                            if (e.getKey().contains(needleStr))
                            {
                                for (int r : e.getValue())
                                    expected.add(r);
                            }
                        }

                        try (PostingList literalPl = reader.containsLiteralMatch(needle, queryContext(), bounds(0, 20_000), null, null);
                             PostingList autoPl = reader.rangeMatch(null, true, null, true,
                                                                    LikePatterns.containsAutomaton(needleStr),
                                                                    queryContext(), bounds(0, 20_000), null, null))
                        {
                            List<Integer> literalRows = drain(literalPl);
                            List<Integer> autoRows = drain(autoPl);
                            assertThat(literalRows).as("needle=%s mmapped=%s comp=%s", needleStr, mmapped, comp)
                                                   .containsExactlyElementsOf(expected);
                            assertThat(literalRows).containsExactlyElementsOf(autoRows);
                        }
                    }
                }
            }
        }

        // Direct V10StringLeafBlock.scanLiteralContains verification across heap byte[], big-endian direct,
        // and little-endian direct ByteBuffers with non-zero secAOff, mid-bucket fromIdx, small-alphabet
        // terms with adjacent bytes differing in the lowest bit, and needle lengths 2..32.
        V10StringLeafBlock.Builder builder = new V10StringLeafBlock.Builder();
        TreeSet<String> blockTermSet = new TreeSet<>((a, b) -> Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8),
                                                                                      b.getBytes(StandardCharsets.UTF_8)));
        for (int i = 0; i < 40; i++)
            blockTermSet.add(String.format("blk_pref_%02d_%s_%s", i, "a".repeat(i % 7) + "b", "0123456789abcdef0123456789abcdef".substring(0, (i % 32) + 1)));
        blockTermSet.add("bcbx12345");
        blockTermSet.add("bcbx12345_next");
        blockTermSet.add("bcat_and_more_text");
        blockTermSet.add("bcat_and_more_text_next");
        blockTermSet.add("course_materials");
        blockTermSet.add("course_materials_2");
        blockTermSet.add("nurse practitioner x");
        blockTermSet.add("de");
        blockTermSet.add("de_01234567");
        blockTermSet.add("ut");
        blockTermSet.add("ut_01234567");
        Random smallRng = new Random(9001L);
        char[] smallAlpha = new char[]{ 'b', 'c', 'r', 's', 'd', 'e' };
        for (int i = 0; i < 120; i++)
        {
            int len = 2 + smallRng.nextInt(30);
            StringBuilder sb = new StringBuilder(len);
            for (int j = 0; j < len; j++)
                sb.append(smallAlpha[smallRng.nextInt(smallAlpha.length)]);
            blockTermSet.add(sb.toString());
        }
        List<String> blockTerms = new ArrayList<>(blockTermSet);
        for (String t : blockTerms)
        {
            byte[] b = t.getBytes(StandardCharsets.UTF_8);
            builder.addTerm(b, 0, b.length);
        }
        int flags = builder.finishSectionA();
        byte[] secAData = Arrays.copyOf(builder.secAData(), builder.secALength());

        byte[] paddedSecA = new byte[secAData.length + 13];
        System.arraycopy(secAData, 0, paddedSecA, 13, secAData.length);
        ByteBuffer[] buffers = new ByteBuffer[]
        {
            ByteBuffer.wrap(secAData).order(ByteOrder.BIG_ENDIAN),
            ByteBuffer.wrap(secAData).order(ByteOrder.BIG_ENDIAN).asReadOnlyBuffer(),
            toBuffer(secAData, true, ByteOrder.BIG_ENDIAN),
            toBuffer(secAData, true, ByteOrder.LITTLE_ENDIAN),
            ByteBuffer.wrap(paddedSecA).order(ByteOrder.BIG_ENDIAN),
            ByteBuffer.wrap(paddedSecA).order(ByteOrder.BIG_ENDIAN).asReadOnlyBuffer(),
            toBuffer(paddedSecA, true, ByteOrder.BIG_ENDIAN),
            toBuffer(paddedSecA, true, ByteOrder.LITTLE_ENDIAN)
        };
        int[] offsets = new int[]{ 0, 0, 0, 0, 13, 13, 13, 13 };
        V10StringLeafBlock.ScanState scanState = new V10StringLeafBlock.ScanState();
        String[] directNeedles = {
            "bb", "re", "bat", "ee", "tt", "bc", "cb", "rs", "de", "ed", "bbb", "cre", "bcr",
            "aaab", "blk_pref_", "pref_1", "0123456789abcdef", "0123456789abcdef0123456789abcdef"
        };
        for (int bi = 0; bi < buffers.length; bi++)
        {
            ByteBuffer buf = buffers[bi];
            int secAOff = offsets[bi];
            for (String n : directNeedles)
            {
                byte[] needle = n.getBytes(StandardCharsets.UTF_8);
                int fromIdx = 5;
                int toIdx = blockTerms.size() - 3;
                List<Integer> expectedIdx = new ArrayList<>();
                for (int i = fromIdx; i < toIdx; i++)
                {
                    if (blockTerms.get(i).contains(n))
                        expectedIdx.add(i);
                }
                List<Integer> actualIdx = new ArrayList<>();
                V10StringLeafBlock.scanLiteralContains(buf, secAOff, secAData.length, blockTerms.size(), flags,
                                                       fromIdx, toIdx, needle, scanState, actualIdx::add, "test");
                assertThat(actualIdx).as("needle=%s direct=%s ro=%s order=%s secAOff=%d", n, buf.isDirect(), buf.isReadOnly(), buf.order(), secAOff)
                                     .containsExactlyElementsOf(expectedIdx);
            }
        }
        assertThatThrownBy(() -> V10StringLeafBlock.scanLiteralContains(buffers[0], 0, secAData.length, blockTerms.size(), flags,
                                                                        0, blockTerms.size(), new byte[]{ 'b' }, scanState, i -> {}, "test"))
            .isInstanceOf(IllegalArgumentException.class);

        // Corrupt non-initial restart entry with shared > 0 must be rejected cleanly.
        byte[] corruptRestart;
        try (DataOutputBuffer out = new DataOutputBuffer(64))
        {
            out.writeByte(0); // blockPrefixLen = 0
            out.writeShort(2); // numRestarts = 2 (entries 0..7 and entry 8)
            out.writeShort(0); // restart[0] = 0
            out.writeShort(24); // restart[1] = 24 (8 entries * 3 bytes each)
            for (int i = 0; i < 8; i++)
            {
                out.writeByte(0x02); // shared=0, suffixLen=2
                out.writeByte('a');
                out.writeByte('a' + i);
            }
            out.writeByte(0x11); // entry 8 (restart): corrupt shared=1, suffixLen=1
            out.writeByte('z');
            corruptRestart = Arrays.copyOf(out.getData(), out.getLength());
        }
        assertThatThrownBy(() -> V10StringLeafBlock.scanLiteralContains(ByteBuffer.wrap(corruptRestart), 0, corruptRestart.length, 9, 0,
                                                                        0, 9, new byte[]{ 'a', 'z' }, scanState, i -> {}, "corrupt"))
            .isInstanceOf(CorruptIndexException.class);
        ChunksInUse.assertNone();
    }

    @Test
    public void testSampleAutomatonSelectivityAndCheckpointAbort() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("sample_sel_idx", UTF8Type.instance);
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);

        int totalRows = 6000;
        TreeMap<String, int[]> oracle = new TreeMap<>((a, b) -> Arrays.compareUnsigned(a.getBytes(StandardCharsets.UTF_8),
                                                                                       b.getBytes(StandardCharsets.UTF_8)));
        for (int i = 0; i < totalRows; i++)
        {
            String tag = (i % 2 == 0) ? "half_hit" : "half_miss";
            String rare = (i % 1000 == 0) ? "rare_marker" : "common_fill";
            String key = String.format("row_%05d_%s_%s_%s", i, tag, rare, "p".repeat(60));
            oracle.put(key, new int[]{ i });
        }

        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, CompressionParams.lz4(4096), Integer.MAX_VALUE, oracle.size()))
        {
            for (Map.Entry<String, int[]> e : oracle.entrySet())
            {
                byte[] k = e.getKey().getBytes(StandardCharsets.UTF_8);
                writer.addRaw(k, 0, k.length, e.getValue(), null, 1);
            }
            metas = writer.complete();
            outputs.finish();
        }

        try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, false))
        {
            assertThat(reader.meta().numBlocks).isGreaterThan(30);

            long halfEst = reader.sampleAutomatonSelectivity(null, "half_hit".getBytes(StandardCharsets.UTF_8), totalRows, queryContext());
            assertThat(halfEst).isBetween(1500L, 4500L);

            long allEst = reader.sampleAutomatonSelectivity(null, "row_".getBytes(StandardCharsets.UTF_8), totalRows, queryContext());
            assertThat(allEst).isEqualTo(totalRows);

            long rareEst = reader.sampleAutomatonSelectivity(null, "rare_marker".getBytes(StandardCharsets.UTF_8), totalRows, queryContext());
            assertThat(rareEst).isBetween(1L, 400L);

            long suffixEst = reader.sampleAutomatonSelectivity(LikePatterns.suffixAutomaton("p".repeat(10)), null, totalRows, queryContext());
            assertThat(suffixEst).isEqualTo(totalRows);

            // Abort checkpoint mid-scan in both containsLiteralMatch and sampleAutomatonSelectivity.
            AtomicInteger abortAfter = new AtomicInteger(0);
            QueryContext abortingCtx = new QueryContext()
            {
                @Override
                public void checkpoint()
                {
                    if (abortAfter.incrementAndGet() >= 2)
                        throw new AbortedOperationException();
                }
            };
            assertThatThrownBy(() -> reader.containsLiteralMatch("half_hit".getBytes(StandardCharsets.UTF_8), abortingCtx, bounds(0, totalRows), null, null))
                .isInstanceOf(AbortedOperationException.class);

            abortAfter.set(0);
            assertThatThrownBy(() -> reader.sampleAutomatonSelectivity(null, "half_hit".getBytes(StandardCharsets.UTF_8), totalRows, abortingCtx))
                .isInstanceOf(AbortedOperationException.class);
        }

        // Skewed upper trie where one prefix holds almost all blocks and a sibling prefix holds one block.
        IndexContext skewedCtx = SAITester.createIndexContext("skewed_sample_idx", UTF8Type.instance);
        IndexComponents.ForWrite skewedComps = newWriteComponents(skewedCtx);
        int skewedRows = 3500;
        SegmentMetadata.ComponentMetadataMap skewedMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(skewedComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, CompressionParams.lz4(4096), Integer.MAX_VALUE, skewedRows + 2))
        {
            for (int i = 0; i < skewedRows; i++)
            {
                String k = String.format("a_%05d_%s_%s", i, (i % 5 == 0) ? "hit_skew" : "miss_skew", "q".repeat(60));
                byte[] kb = k.getBytes(StandardCharsets.UTF_8);
                writer.addRaw(kb, 0, kb.length, new int[]{ i }, null, 1);
            }
            byte[] z1 = "z_singleton_hit_skew".getBytes(StandardCharsets.UTF_8);
            byte[] z2 = "z_singleton_miss".getBytes(StandardCharsets.UTF_8);
            writer.addRaw(z1, 0, z1.length, new int[]{ skewedRows }, null, 1);
            writer.addRaw(z2, 0, z2.length, new int[]{ skewedRows + 1 }, null, 1);
            skewedMetas = writer.complete();
            outputs.finish();
        }
        try (V10DictionaryReader skewedReader = openReader(skewedCtx, skewedComps, skewedMetas, false))
        {
            assertThat(skewedReader.meta().numBlocks).isGreaterThan(20);
            long skewedEst = skewedReader.sampleAutomatonSelectivity(null, "hit_skew".getBytes(StandardCharsets.UTF_8), skewedRows + 2, queryContext());
            assertThat(skewedEst).isBetween(450L, 1000L);
        }
        ChunksInUse.assertNone();
    }

    private static ByteBuffer toBuffer(byte[] bytes, boolean direct)
    {
        return toBuffer(bytes, direct, ByteOrder.BIG_ENDIAN);
    }

    private static ByteBuffer toBuffer(byte[] bytes, boolean direct, ByteOrder order)
    {
        if (!direct)
            return ByteBuffer.wrap(bytes).order(order);
        ByteBuffer buf = ByteBuffer.allocateDirect(bytes.length).order(order);
        buf.put(bytes).flip();
        return buf;
    }

    private File writeChecksumsFile(byte[] dataBytes, String fileName) throws IOException
    {
        File crcFile = new File(tempFolder.newFile(fileName));
        try (SequentialWriter sw = new SequentialWriter(crcFile, SequentialWriterOption.DEFAULT))
        {
            PageChecksums.Writer writer = new PageChecksums.Writer(sw);
            long pages = PageChecksums.pageCount(dataBytes.length);
            for (long p = 0; p < pages; p++)
            {
                int off = (int) (p << PageChecksums.PAGE_SHIFT);
                int len = Math.min(PageChecksums.PAGE_BYTES, dataBytes.length - off);
                writer.add(PageChecksums.pageChecksum(dataBytes, off, len, p));
            }
            writer.finish();
            sw.finish();
        }
        return crcFile;
    }

    private static V10DictionaryReader openReader(IndexContext ctx,
                                                  IndexComponents.ForWrite comps,
                                                  SegmentMetadata.ComponentMetadataMap metas,
                                                  boolean mmapped) throws IOException
    {
        if (!mmapped && ChunkCache.instance != null)
            ChunkCache.instance.clear();
        File termsFile = comps.get(IndexComponentType.TERMS_DATA).file();
        File postingsFile = comps.get(IndexComponentType.POSTING_LISTS).file();
        File crcFile = comps.get(IndexComponentType.PAGE_CHECKSUMS).file();
        long termsPages = termsFile.length() >>> PageChecksums.PAGE_SHIFT;
        long postingsPages = postingsFile.length() >>> PageChecksums.PAGE_SHIFT;
        FileHandle positionsHandle = comps.has(IndexComponentType.POSTING_POSITIONS)
                                     ? openChecked(comps.get(IndexComponentType.POSTING_POSITIONS).file(), crcFile, termsPages + postingsPages, mmapped)
                                     : null;
        return new V10DictionaryReader(ctx,
                                       openChecked(termsFile, crcFile, 0L, mmapped),
                                       openChecked(postingsFile, crcFile, termsPages, mmapped),
                                       positionsHandle,
                                       metas.get(IndexComponentType.TERMS_DATA),
                                       V10OnDiskFormat.expectedComponentPath(comps, IndexComponentType.POSTING_POSITIONS),
                                       ByteComparable.Version.OSS50);
    }

    private static FileHandle openSelfChecked(File crcFile, boolean mmapped)
    {
        FileHandle.Builder b = new FileHandle.Builder(crcFile)
                               .order(ByteOrder.LITTLE_ENDIAN)
                               .mmapped(mmapped)
                               .comparePages(PageChecksums.selfCheck(crcFile, 0L, crcFile.length(), null));
        if (!mmapped)
        {
            b.bufferSize(4096);
            if (ChunkCache.instance != null)
                b.withChunkCache(ChunkCache.instance);
        }
        return b.complete();
    }

    private static FileHandle openChecked(File file, File crcFile, long firstPage, boolean mmapped)
    {
        try (FileHandle crcHandle = openSelfChecked(crcFile, mmapped))
        {
            FileHandle.Builder b = new FileHandle.Builder(file)
                                   .order(ByteOrder.BIG_ENDIAN)
                                   .mmapped(mmapped)
                                   .comparePages(new PageChecksums(file, crcHandle.sharedCopy(), 0L, firstPage, file.length(), null));
            if (!mmapped)
            {
                b.bufferSize(4096);
                if (ChunkCache.instance != null)
                    b.withChunkCache(ChunkCache.instance);
            }
            return b.complete();
        }
    }

    private static QueryContext queryContext()
    {
        return new QueryContext();
    }

    private static LazyMergePostingList.Rows bounds(int first, int last)
    {
        return new LazyMergePostingList.Rows()
        {
            @Override
            public int firstRow()
            {
                return first;
            }

            @Override
            public int lastRow()
            {
                return last;
            }

            @Override
            public int lastSegmentRow()
            {
                return last;
            }
        };
    }

    private static List<Integer> drain(PostingList pl) throws IOException
    {
        List<Integer> out = new ArrayList<>();
        int r;
        while ((r = pl.nextPosting()) != PostingList.END_OF_STREAM)
            out.add(r);
        return out;
    }

    @Test
    public void testOrderedPostingsWithMatchingRows() throws IOException
    {
        // Numeric 8-byte segment with singletons, inline lists, and multi-block external postings across multiple leaf blocks
        {
            IndexContext ctx = SAITester.createIndexContext("num_filtered_order", LongType.instance);
            IndexComponents.ForWrite writeComps = newWriteComponents(ctx);
            int maxRow = 20_000;
            TreeMap<Long, int[]> oracle = new TreeMap<>();
            int nextRow = 1;
            for (long val = 0; val < 400; val++)
            {
                int count;
                if (val % 50 == 0)
                    count = 400; // external multi-block (>128)
                else if (val % 5 == 0)
                    count = 12; // inline list
                else
                    count = 1; // singleton
                int[] rows = new int[count];
                for (int j = 0; j < count; j++)
                {
                    rows[j] = nextRow;
                    nextRow += 1 + (j % 3);
                }
                if (rows[count - 1] >= maxRow)
                    maxRow = rows[count - 1] + 10;
                oracle.put(val, rows);
            }

            SegmentMetadata.ComponentMetadataMap metas;
            try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
                 V10DictionaryWriter writer = new V10DictionaryWriter(outputs, true, false, Long.BYTES, null, Integer.MAX_VALUE, oracle.size()))
            {
                byte[] buf = new byte[Long.BYTES];
                for (Map.Entry<Long, int[]> e : oracle.entrySet())
                {
                    ByteArrayUtil.putLong(buf, 0, e.getKey() ^ Long.MIN_VALUE);
                    writer.addRaw(buf, 0, Long.BYTES, e.getValue(), null, e.getValue().length);
                }
                metas = writer.complete();
                outputs.finish();
            }

            SparseFixedBitSet sparse = new SparseFixedBitSet(maxRow);
            for (int r = 100; r < maxRow; r += 37)
                sparse.set(r);
            SparseFixedBitSet empty = new SparseFixedBitSet(maxRow);
            SparseFixedBitSet single = new SparseFixedBitSet(maxRow);
            int singleRow = oracle.get(150L)[200];
            single.set(singleRow);

            byte[] lo = new byte[Long.BYTES];
            byte[] hi = new byte[Long.BYTES];
            ByteArrayUtil.putLong(lo, 0, 50L ^ Long.MIN_VALUE);
            ByteArrayUtil.putLong(hi, 0, 300L ^ Long.MIN_VALUE);
            byte[] resume = new byte[Long.BYTES];
            ByteArrayUtil.putLong(resume, 0, 150L ^ Long.MIN_VALUE);
            int resumeRow = oracle.get(150L)[150];

            try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, false))
            {
                for (boolean asc : new boolean[]{ true, false })
                {
                    assertThat(drainOrdered(reader.orderedPostings(null, true, null, true, null, asc, queryContext(), null, 0, empty)))
                        .isEmpty();

                    assertFilteredOrderedMatchesOracle(reader, null, true, null, true, null, asc, null, 0, sparse);
                    assertFilteredOrderedMatchesOracle(reader, null, true, null, true, null, asc, null, 0, single);
                    assertFilteredOrderedMatchesOracle(reader, lo, true, hi, false, null, asc, null, 0, sparse);
                    assertFilteredOrderedMatchesOracle(reader, lo, false, hi, true, null, asc, resume, resumeRow, sparse);
                    assertFilteredOrderedMatchesOracle(reader, null, true, null, true, null, asc, resume, Integer.MAX_VALUE, sparse);

                    // Tight walk budget must stop early and report isBudgetExceeded() == true.
                    try (V10DictionaryReader.OrderedPostings bounded = reader.orderedPostings(null, true, null, true, null, asc, queryContext(), null, 0, single, 10L))
                    {
                        while (bounded.hasNext())
                            bounded.next();
                        assertThat(bounded.isBudgetExceeded()).isTrue();
                    }
                    // Unlimited budget must complete with isBudgetExceeded() == false.
                    try (V10DictionaryReader.OrderedPostings unbounded = reader.orderedPostings(null, true, null, true, null, asc, queryContext(), null, 0, single, Long.MAX_VALUE))
                    {
                        assertThat(drainOrdered(unbounded)).containsExactly(singleRow);
                        assertThat(unbounded.isBudgetExceeded()).isFalse();
                    }
                    // Finite budget without matchingRows must be rejected.
                    assertThatThrownBy(() -> reader.orderedPostings(null, true, null, true, null, asc, queryContext(), null, 0, null, 10L))
                        .isInstanceOf(IllegalArgumentException.class);
                }

                // Budget exhaustion mid-term inside an external posting list (term 150L has > MAX_INLINE_ROWS postings).
                int[] extRows = oracle.get(150L);
                SparseFixedBitSet extMatches = new SparseFixedBitSet(maxRow);
                List<Integer> expectedExtRows = new ArrayList<>();
                for (int j = 0; j < extRows.length; j += 10)
                {
                    extMatches.set(extRows[j]);
                    expectedExtRows.add(extRows[j]);
                }
                assertThat(expectedExtRows.size()).isGreaterThan(10);
                try (V10DictionaryReader.OrderedPostings midExt = reader.orderedPostings(resume, true, resume, true, null, true, queryContext(), null, 0, extMatches, 5L))
                {
                    List<Integer> emitted = drainOrdered(midExt);
                    assertThat(emitted).isNotEmpty();
                    assertThat(emitted.size()).isLessThan(expectedExtRows.size());
                    assertThat(emitted).isEqualTo(expectedExtRows.subList(0, emitted.size()));
                    assertThat(midExt.isBudgetExceeded()).isTrue();
                }
            }
        }

        // Compressed string segment with singletons, inline lists, external multi-block postings, and LIKE automaton
        {
            IndexContext ctx = SAITester.createIndexContext("str_filtered_order", UTF8Type.instance);
            IndexComponents.ForWrite writeComps = newWriteComponents(ctx);
            int maxRow = 20_000;
            TreeMap<String, int[]> oracle = new TreeMap<>();
            int nextRow = 1;
            for (int i = 0; i < 400; i++)
            {
                String term = String.format("term_%04d_%s", i, i % 7 == 0 ? "hit" : "miss");
                int count = (i % 60 == 0) ? 350 : (i % 4 == 0 ? 10 : 1);
                int[] rows = new int[count];
                for (int j = 0; j < count; j++)
                {
                    rows[j] = nextRow;
                    nextRow += 1 + (j % 2);
                }
                if (rows[count - 1] >= maxRow)
                    maxRow = rows[count - 1] + 10;
                oracle.put(term, rows);
            }

            SegmentMetadata.ComponentMetadataMap metas;
            try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
                 V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, CompressionParams.lz4(), Integer.MAX_VALUE, oracle.size()))
            {
                for (Map.Entry<String, int[]> e : oracle.entrySet())
                {
                    byte[] bytes = e.getKey().getBytes(StandardCharsets.UTF_8);
                    writer.addRaw(bytes, 0, bytes.length, e.getValue(), null, e.getValue().length);
                }
                metas = writer.complete();
                outputs.finish();
            }

            SparseFixedBitSet sparse = new SparseFixedBitSet(maxRow);
            for (int r = 50; r < maxRow; r += 29)
                sparse.set(r);
            byte[] lo = "term_0060_hit".getBytes(StandardCharsets.UTF_8);
            byte[] hi = "term_0320_miss".getBytes(StandardCharsets.UTF_8);
            byte[] resume = "term_0180_miss".getBytes(StandardCharsets.UTF_8);
            int resumeRow = oracle.get("term_0180_miss")[120];
            CompiledAutomaton suffixAuto = LikePatterns.suffixAutomaton("hit");

            try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, false))
            {
                for (boolean asc : new boolean[]{ true, false })
                {
                    assertFilteredOrderedMatchesOracle(reader, null, true, null, true, null, asc, null, 0, sparse);
                    assertFilteredOrderedMatchesOracle(reader, lo, true, hi, true, null, asc, null, 0, sparse);
                    assertFilteredOrderedMatchesOracle(reader, lo, true, hi, true, null, asc, resume, resumeRow, sparse);
                    assertFilteredOrderedMatchesOracle(reader, null, true, null, true, suffixAuto, asc, null, 0, sparse);
                    assertFilteredOrderedMatchesOracle(reader, lo, true, hi, true, suffixAuto, asc, null, 0, sparse);
                }
            }
        }
    }

    @Test
    public void testChunkedAndBulkTermWritersMatchRawAndPostingListByteForByte() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        IndexContext ctx = SAITester.createIndexContext("chunked_idx", UTF8Type.instance);

        // Cover empty, singleton (freq 1 and >1), inline (<=255 rows fitting in 256 B),
        // 1-block external (inline byte overflow <=128 rows), 2-block inline overflow (150 sparse rows),
        // boundary sizes (127, 128, 129, 255, 256), and multi-block external (300, 1200 rows).
        int[] rowCounts = new int[]{ 0, 1, 1, 2, 7, 60, 90, 127, 128, 129, 150, 255, 256, 300, 1200 };
        byte[][] terms = new byte[rowCounts.length][];
        int[][] allRows = new int[rowCounts.length][];
        int[][] allFreqs = new int[rowCounts.length][];
        Int2IntHashMap docLengths = new Int2IntHashMap(Integer.MIN_VALUE);
        int maxRowId = 0;

        for (int t = 0; t < rowCounts.length; t++)
        {
            terms[t] = String.format("term_%03d", t).getBytes(StandardCharsets.UTF_8);
            int n = rowCounts[t];
            int[] rows = new int[n];
            int[] freqs = new int[n];
            // Sparse gaps on t == 6 (90 rows) and t == 10 (150 rows) overflow MAX_INLINE_BYTES=256 to external.
            int step = (t == 6 || t == 10) ? 50_000 : 1;
            int r = t * 3;
            for (int i = 0; i < n; i++)
            {
                r += (i == 0) ? 1 : step;
                rows[i] = r;
                if (t == 2)
                    freqs[i] = 5;
                else
                    freqs[i] = (i % 11 == 0) ? 3 : 1;
                int len = 4 + (r % 250);
                docLengths.put(r, len);
                if (r > maxRowId)
                    maxRowId = r;
            }
            allRows[t] = rows;
            allFreqs[t] = freqs;
        }

        byte[] encodedNorms = new byte[maxRowId + 1];
        for (Int2IntHashMap.EntryIterator it = docLengths.entrySet().iterator(); it.hasNext(); )
        {
            it.next();
            encodedNorms[it.getIntKey()] = V10Bm25Impacts.encodeNorm(it.getIntValue());
        }

        int[] chunkSizes = new int[]{ 0, 1, 7, 127, 128, 129, 300 };

        for (boolean withFreqs : new boolean[]{ false, true })
        {
            // Baseline written via addRaw + setDocLengths
            IndexComponents.ForWrite rawComps = newWriteComponents(ctx);
            SegmentMetadata.ComponentMetadataMap rawMetas;
            try (V10IndexOutputs outputs = new V10IndexOutputs(rawComps);
                 V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, withFreqs, 0, null, Integer.MAX_VALUE, terms.length))
            {
                if (withFreqs)
                    writer.setDocLengths(docLengths);
                for (int t = 0; t < terms.length; t++)
                    writer.addRaw(terms[t], 0, terms[t].length, allRows[t], withFreqs ? allFreqs[t] : null, allRows[t].length);
                rawMetas = writer.complete();
                outputs.finish();
            }

            byte[] expectedTerms = Files.readAllBytes(rawComps.get(IndexComponentType.TERMS_DATA).file().toPath());
            byte[] expectedPostings = Files.readAllBytes(rawComps.get(IndexComponentType.POSTING_LISTS).file().toPath());
            byte[] expectedCrc = Files.readAllBytes(rawComps.get(IndexComponentType.PAGE_CHECKSUMS).file().toPath());

            // 1. Existing add(PostingList) baseline matches addRaw byte-for-byte
            IndexComponents.ForWrite plComps = newWriteComponents(ctx);
            try (V10IndexOutputs outputs = new V10IndexOutputs(plComps);
                 V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, withFreqs, 0, null, Integer.MAX_VALUE, terms.length))
            {
                if (withFreqs)
                    writer.setEncodedDocLengths(encodedNorms);
                for (int t = 0; t < terms.length; t++)
                    writer.add(terms[t], 0, terms[t].length, arrayPostingList(allRows[t], allFreqs[t]));
                writer.complete();
                outputs.finish();
            }
            assertComponentsEqual(rawComps, plComps, expectedTerms, expectedPostings, expectedCrc);

            // 2. Plain one-shot addTerm on V10DictionaryWriter + setEncodedDocLengths matches byte-for-byte
            IndexComponents.ForWrite bulkComps = newWriteComponents(ctx);
            try (V10IndexOutputs outputs = new V10IndexOutputs(bulkComps);
                 V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, withFreqs, 0, null, Integer.MAX_VALUE, terms.length))
            {
                if (withFreqs)
                    writer.setEncodedDocLengths(encodedNorms);
                for (int t = 0; t < terms.length; t++)
                    writer.addTerm(terms[t], 0, terms[t].length, allRows[t], withFreqs ? allFreqs[t] : null, allRows[t].length);
                writer.complete();
                outputs.finish();
            }
            assertComponentsEqual(rawComps, bulkComps, expectedTerms, expectedPostings, expectedCrc);

            // 3. Chunked streaming across every chunk size pattern (including 0-length chunks and mixed sizes)
            for (int pattern = 0; pattern < chunkSizes.length + 1; pattern++)
            {
                IndexComponents.ForWrite chunkComps = newWriteComponents(ctx);
                try (V10IndexOutputs outputs = new V10IndexOutputs(chunkComps);
                     V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, withFreqs, 0, null, Integer.MAX_VALUE, terms.length))
                {
                    if (withFreqs)
                        writer.setEncodedDocLengths(encodedNorms);
                    byte[] termCopy = new byte[64];
                    for (int t = 0; t < terms.length; t++)
                    {
                        System.arraycopy(terms[t], 0, termCopy, 4, terms[t].length);
                        writer.startTerm(termCopy, 4, terms[t].length);
                        // Mutate caller buffer immediately after startTerm to verify writer copied the key
                        Arrays.fill(termCopy, (byte) 'X');
                        int[] rows = allRows[t];
                        int[] freqs = withFreqs ? allFreqs[t] : null;
                        writer.addTermRows(rows, freqs, 0, 0);
                        int pos = 0;
                        int stepIdx = 0;
                        while (pos < rows.length)
                        {
                            int cs = pattern < chunkSizes.length ? chunkSizes[pattern] : chunkSizes[stepIdx % chunkSizes.length];
                            stepIdx++;
                            if (cs == 0)
                            {
                                writer.addTermRows(rows, freqs, pos, 0);
                                if (pattern < chunkSizes.length)
                                    cs = 1;
                                else
                                    continue;
                            }
                            int take = Math.min(cs, rows.length - pos);
                            writer.addTermRows(rows, freqs, pos, take);
                            pos += take;
                        }
                        writer.addTermRows(rows, freqs, rows.length, 0);
                        writer.finishTerm();
                    }
                    writer.complete();
                    outputs.finish();
                }
                assertComponentsEqual(rawComps, chunkComps, expectedTerms, expectedPostings, expectedCrc);
            }

            // 4. V10LiteralIndexWriter one-shot addTerm and chunked startTerm/addTermRows/finishTerm + finish()
            IndexComponents.ForWrite litComps = newWriteComponents(ctx);
            SegmentMetadata.ComponentMetadataMap litMetas;
            try (V10IndexOutputs outputs = new V10IndexOutputs(litComps);
                 V10LiteralIndexWriter writer = new V10LiteralIndexWriter(outputs, withFreqs, null, terms.length))
            {
                if (withFreqs)
                {
                    assertThatThrownBy(writer::finish).isInstanceOf(IllegalStateException.class);
                    writer.setEncodedDocLengths(encodedNorms);
                }
                for (int t = 0; t < terms.length; t++)
                {
                    if ((t & 1) == 0)
                    {
                        writer.addTerm(terms[t], 0, terms[t].length, allRows[t], withFreqs ? allFreqs[t] : null, allRows[t].length);
                    }
                    else
                    {
                        writer.startTerm(terms[t], 0, terms[t].length);
                        int[] rows = allRows[t];
                        int[] freqs = withFreqs ? allFreqs[t] : null;
                        for (int pos = 0; pos < rows.length; )
                        {
                            int take = Math.min(127, rows.length - pos);
                            writer.addTermRows(rows, freqs, pos, take);
                            pos += take;
                        }
                        writer.finishTerm();
                    }
                }
                litMetas = writer.finish();
                outputs.finish();
            }
            assertComponentsEqual(rawComps, litComps, expectedTerms, expectedPostings, expectedCrc);

            // Round-trip the actual chunked V10LiteralIndexWriter segment (dictionary and 1-byte DOC_LENGTHS)
            try (V10DictionaryReader reader = openReader(ctx, litComps, litMetas, false))
            {
                assertThat(reader.exactMatch(terms[0], 0, terms[0].length, withFreqs, null)).isNull();
                for (int t = 1; t < terms.length; t++)
                {
                    try (PostingList pl = reader.exactMatch(terms[t], 0, terms[t].length, withFreqs, null))
                    {
                        assertThat(pl).isNotNull();
                        for (int i = 0; i < allRows[t].length; i++)
                        {
                            assertThat(pl.nextPosting()).isEqualTo(allRows[t][i]);
                            if (withFreqs)
                                assertThat(pl.frequency()).isEqualTo(allFreqs[t][i]);
                        }
                        assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                    }
                }
            }
            if (withFreqs)
            {
                SegmentMetadata.ComponentMetadata dlMeta = litMetas.get(IndexComponentType.DOC_LENGTHS);
                assertThat(dlMeta).isNotNull();
                try (FileHandle dlHandle = litComps.get(IndexComponentType.DOC_LENGTHS).createFileHandle();
                     DocLengthsReader dlReader = new DocLengthsReader(dlHandle, dlMeta, Version.JA))
                {
                    for (Int2IntHashMap.EntryIterator it = docLengths.entrySet().iterator(); it.hasNext(); )
                    {
                        it.next();
                        assertThat(dlReader.get(it.getIntKey()))
                            .isEqualTo(V10Bm25Impacts.decodeNorm(encodedNorms[it.getIntKey()]));
                    }
                    assertThat(dlReader.get(maxRowId + 1)).isEqualTo(0);
                }
            }
        }
    }

    @Test
    public void testConfigurableMaxInlineRowsAndLastListEndOffset() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("max_inline_idx", UTF8Type.instance);
        int[] rowCounts = new int[]{ 1, 50, 128, 129, 200, 300 };
        byte[][] terms = new byte[rowCounts.length][];
        int[][] allRows = new int[rowCounts.length][];
        int[][] allFreqs = new int[rowCounts.length][];
        byte[] norms = new byte[4096];
        Arrays.fill(norms, V10Bm25Impacts.encodeNorm(32));

        for (int t = 0; t < rowCounts.length; t++)
        {
            terms[t] = String.format("k_%02d", t).getBytes(StandardCharsets.UTF_8);
            allRows[t] = new int[rowCounts[t]];
            allFreqs[t] = new int[rowCounts[t]];
            for (int i = 0; i < rowCounts[t]; i++)
            {
                allRows[t][i] = i * 2 + 1;
                allFreqs[t][i] = (i % 7 == 0) ? 2 : 1;
            }
        }

        // Write with maxInlineRows = 128 using chunked streaming
        IndexComponents.ForWrite chunkComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap chunkMetas;
        long endAfter128;
        long endAfter129;
        long endAfter200;
        long endAfter300;
        try (V10IndexOutputs outputs = new V10IndexOutputs(chunkComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, terms.length))
        {
            writer.setMaxInlineRows(128);
            assertThat(writer.maxInlineRows()).isEqualTo(128);
            writer.setEncodedDocLengths(norms);
            long[] ends = new long[terms.length];
            for (int t = 0; t < terms.length; t++)
            {
                writer.startTerm(terms[t], 0, terms[t].length);
                int pos = 0;
                while (pos < allRows[t].length)
                {
                    int take = Math.min(7, allRows[t].length - pos);
                    writer.addTermRows(allRows[t], allFreqs[t], pos, take);
                    pos += take;
                }
                writer.finishTerm();
                ends[t] = writer.lastListEndOffset();
            }
            endAfter128 = ends[2];
            endAfter129 = ends[3];
            endAfter200 = ends[4];
            endAfter300 = ends[5];
            chunkMetas = writer.complete();
            outputs.finish();
        }

        // 128 rows stayed inline (no external list written yet), 129/200/300 went external with strictly advancing end offsets
        assertThat(endAfter128).isEqualTo(-1L);
        assertThat(endAfter129).isGreaterThan(0L);
        assertThat(endAfter200).isGreaterThan(endAfter129);
        assertThat(endAfter300).isGreaterThan(endAfter200);

        // Compare byte-for-byte with addRaw configured via setMaxInlineRows(128)
        IndexComponents.ForWrite rawComps = newWriteComponents(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(rawComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, terms.length))
        {
            writer.setMaxInlineRows(128);
            writer.setEncodedDocLengths(norms);
            for (int t = 0; t < terms.length; t++)
                writer.addRaw(terms[t], 0, terms[t].length, allRows[t], allFreqs[t], allRows[t].length);
            writer.complete();
            outputs.finish();
        }
        assertComponentsEqual(chunkComps,
                              rawComps,
                              Files.readAllBytes(chunkComps.get(IndexComponentType.TERMS_DATA).file().toPath()),
                              Files.readAllBytes(chunkComps.get(IndexComponentType.POSTING_LISTS).file().toPath()),
                              Files.readAllBytes(chunkComps.get(IndexComponentType.PAGE_CHECKSUMS).file().toPath()));

        // Verify V10PostingsWriter.lastListEndOffset() matches exact file pointer on 1-block and multi-block lists
        IndexComponents.ForWrite postComps = newWriteComponents(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(postComps);
             V10PostingsWriter pw = new V10PostingsWriter(outputs.postingsOutput(), outputs.version(), true))
        {
            pw.setEncodedDocLengths(norms);
            pw.startList();
            pw.addRows(allRows[1], allFreqs[1], 0, 10);
            pw.addRows(allRows[1], allFreqs[1], 10, 0);
            pw.addRows(allRows[1], allFreqs[1], 10, 40);
            assertThat(pw.finishList()).isTrue();
            assertThat(pw.lastListEndOffset()).isEqualTo(pw.getFilePointer());
            assertThat(pw.lastListEndOffset()).isEqualTo(pw.lastFooterOffset());

            pw.startList();
            pw.addRows(allRows[5], allFreqs[5], 0, 127);
            pw.addRows(allRows[5], allFreqs[5], 127, 2);
            pw.addRows(allRows[5], allFreqs[5], 129, 171);
            assertThat(pw.finishList()).isTrue();
            long endBeforeEmpty = pw.lastListEndOffset();
            assertThat(endBeforeEmpty).isEqualTo(pw.getFilePointer());
            assertThat(endBeforeEmpty).isGreaterThan(pw.lastFooterOffset());

            // Starting and finishing an empty list retains the previous completed list's end offset
            pw.startList();
            assertThat(pw.finishList()).isFalse();
            assertThat(pw.lastListEndOffset()).isEqualTo(endBeforeEmpty);

            pw.complete();
            outputs.finish();
        }

        // Verify reader reads every term cleanly
        try (V10DictionaryReader reader = openReader(ctx, chunkComps, chunkMetas, false))
        {
            for (int t = 0; t < terms.length; t++)
            {
                try (PostingList pl = reader.exactMatch(terms[t], 0, terms[t].length, true, null))
                {
                    assertThat(pl).isNotNull();
                    for (int i = 0; i < allRows[t].length; i++)
                    {
                        assertThat(pl.nextPosting()).isEqualTo(allRows[t][i]);
                        assertThat(pl.frequency()).isEqualTo(allFreqs[t][i]);
                    }
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }
            }
        }
    }

    @Test
    public void testMaxInlineRowsZeroForcesSingletonsExternal() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("zero_inline_idx", UTF8Type.instance);
        byte[][] terms = new byte[][]
        {
            "a".getBytes(StandardCharsets.UTF_8),
            "b".getBytes(StandardCharsets.UTF_8),
            "c".getBytes(StandardCharsets.UTF_8)
        };
        int[][] allRows = new int[][]{ { 7 }, { 1, 5, 9 }, { 2, 4 } };
        int[][] allFreqs = new int[][]{ { 1 }, { 1, 3, 1 }, { 2, 1 } };

        IndexComponents.ForWrite chunkComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap chunkMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(chunkComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, terms.length))
        {
            writer.setMaxInlineRows(0);
            assertThat(writer.lastListEndOffset()).isEqualTo(-1L);
            long prevEnd = -1L;
            for (int t = 0; t < terms.length; t++)
            {
                writer.startTerm(terms[t], 0, terms[t].length);
                writer.addTermRows(allRows[t], allFreqs[t], 0, allRows[t].length);
                writer.finishTerm();
                long end = writer.lastListEndOffset();
                assertThat(end).isGreaterThan(prevEnd);
                prevEnd = end;
            }
            chunkMetas = writer.complete();
            outputs.finish();
        }

        byte[] expectedTerms = Files.readAllBytes(chunkComps.get(IndexComponentType.TERMS_DATA).file().toPath());
        byte[] expectedPostings = Files.readAllBytes(chunkComps.get(IndexComponentType.POSTING_LISTS).file().toPath());
        byte[] expectedCrc = Files.readAllBytes(chunkComps.get(IndexComponentType.PAGE_CHECKSUMS).file().toPath());

        IndexComponents.ForWrite rawComps = newWriteComponents(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(rawComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, terms.length))
        {
            writer.setMaxInlineRows(0);
            for (int t = 0; t < terms.length; t++)
                writer.addRaw(terms[t], 0, terms[t].length, allRows[t], allFreqs[t], allRows[t].length);
            writer.complete();
            outputs.finish();
        }
        assertComponentsEqual(chunkComps, rawComps, expectedTerms, expectedPostings, expectedCrc);

        IndexComponents.ForWrite plComps = newWriteComponents(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(plComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, terms.length))
        {
            writer.setMaxInlineRows(0);
            for (int t = 0; t < terms.length; t++)
                writer.add(terms[t], 0, terms[t].length, arrayPostingList(allRows[t], allFreqs[t]));
            writer.complete();
            outputs.finish();
        }
        assertComponentsEqual(chunkComps, plComps, expectedTerms, expectedPostings, expectedCrc);

        try (V10DictionaryReader reader = openReader(ctx, chunkComps, chunkMetas, false))
        {
            for (int t = 0; t < terms.length; t++)
            {
                try (PostingList pl = reader.exactMatch(terms[t], 0, terms[t].length, true, null))
                {
                    assertThat(pl).isNotNull();
                    for (int i = 0; i < allRows[t].length; i++)
                    {
                        assertThat(pl.nextPosting()).isEqualTo(allRows[t][i]);
                        assertThat(pl.frequency()).isEqualTo(allFreqs[t][i]);
                    }
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }
            }
        }
    }

    @Test
    public void testChunkedNumericWritesWithAuxPyramid() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("num_chunk_idx", Int32Type.instance);
        int numKeys = 16_000;
        byte[] keyBuf = new byte[Integer.BYTES];
        int[] smallRows = new int[16];
        int[] bigRows = new int[300];

        IndexComponents.ForWrite rawComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap rawMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(rawComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, true, false, Integer.BYTES, null, 8, numKeys))
        {
            for (int k = 0; k < numKeys; k++)
            {
                ByteArrayUtil.putInt(keyBuf, 0, k ^ 0x80000000);
                if (k % 200 == 0)
                {
                    for (int r = 0; r < bigRows.length; r++)
                        bigRows[r] = k + r * 3;
                    writer.addRaw(keyBuf, 0, Integer.BYTES, bigRows, null, bigRows.length);
                }
                else
                {
                    for (int i = 0; i < smallRows.length; i++)
                        smallRows[i] = k * 300 + i * 17;
                    writer.addRaw(keyBuf, 0, Integer.BYTES, smallRows, null, smallRows.length);
                }
            }
            rawMetas = writer.complete();
            outputs.finish();
        }

        IndexComponents.ForWrite chunkComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap chunkMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(chunkComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, true, false, Integer.BYTES, null, 8, numKeys))
        {
            for (int k = 0; k < numKeys; k++)
            {
                ByteArrayUtil.putInt(keyBuf, 0, k ^ 0x80000000);
                writer.startTerm(keyBuf, 0, Integer.BYTES);
                if (k % 200 == 0)
                {
                    for (int r = 0; r < bigRows.length; r++)
                        bigRows[r] = k + r * 3;
                    writer.addTermRows(bigRows, null, 0, 127);
                    writer.addTermRows(bigRows, null, 127, 0);
                    writer.addTermRows(bigRows, null, 127, 130);
                    writer.addTermRows(bigRows, null, 257, 43);
                }
                else
                {
                    for (int i = 0; i < smallRows.length; i++)
                        smallRows[i] = k * 300 + i * 17;
                    writer.addTermRows(smallRows, null, 0, 5);
                    writer.addTermRows(smallRows, null, 5, 11);
                }
                writer.finishTerm();
            }
            chunkMetas = writer.complete();
            outputs.finish();
        }

        assertComponentsEqual(rawComps,
                              chunkComps,
                              Files.readAllBytes(rawComps.get(IndexComponentType.TERMS_DATA).file().toPath()),
                              Files.readAllBytes(rawComps.get(IndexComponentType.POSTING_LISTS).file().toPath()),
                              Files.readAllBytes(rawComps.get(IndexComponentType.PAGE_CHECKSUMS).file().toPath()));
        try (V10DictionaryReader reader = openReader(ctx, chunkComps, chunkMetas, false))
        {
            assertThat(reader.meta().hasAuxPyramid()).isTrue();
            assertThat(reader.meta().postingCount).isEqualTo(rawMetas.get(IndexComponentType.TERMS_DATA).attributes.get("posting_count") != null
                                                             ? Long.parseLong(rawMetas.get(IndexComponentType.TERMS_DATA).attributes.get("posting_count"))
                                                             : -1L);
        }
    }

    @Test
    public void testChunkedTermWriterValidation() throws IOException
    {
        IndexContext ctx = SAITester.createIndexContext("val_idx", UTF8Type.instance);
        IndexComponents.ForWrite writeComps = newWriteComponents(ctx);
        byte[] termA = "a".getBytes(StandardCharsets.UTF_8);
        byte[] termB = "b".getBytes(StandardCharsets.UTF_8);
        byte[] termC = "c".getBytes(StandardCharsets.UTF_8);
        int[] firstChunk = new int[300];
        int[] firstFreqs = new int[300];
        for (int i = 0; i < firstChunk.length; i++)
        {
            firstChunk[i] = i * 2 + 1;
            firstFreqs[i] = (i % 5) + 1;
        }

        SegmentMetadata.ComponentMetadataMap metas;
        long postingsWritten;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, 10))
        {
            assertThatThrownBy(() -> writer.setMaxInlineRows(-1)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.setMaxInlineRows(V10PostingsWriter.MAX_INLINE_ROWS + 1)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addTermRows(new int[]{ 1 }, new int[]{ 1 }, 0, 1)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(writer::finishTerm).isInstanceOf(IllegalStateException.class);

            // Unsorted rows, reserved Integer.MAX_VALUE, and non-positive freqs across buffered chunks
            writer.startTerm(termA, 0, 1);
            assertThatThrownBy(() -> writer.startTerm(termB, 0, 1)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(writer::complete).isInstanceOf(IllegalStateException.class);
            writer.addTermRows(new int[]{ 5, 10 }, new int[]{ 1, 2 }, 0, 2);
            assertThatThrownBy(() -> writer.addTermRows(new int[]{ 10, 12 }, new int[]{ 1, 1 }, 0, 2)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addTermRows(new int[]{ -1 }, new int[]{ 1 }, 0, 1)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addTermRows(new int[]{ Integer.MAX_VALUE }, new int[]{ 1 }, 0, 1)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addTermRows(new int[]{ 11, 12 }, new int[]{ 1, 0 }, 0, 2)).isInstanceOf(IllegalArgumentException.class);
            writer.finishTerm();

            assertThatThrownBy(() -> writer.setMaxInlineRows(64)).isInstanceOf(IllegalStateException.class);

            // Multi-element invalid external chunks must fail atomically before mutating postingCount or rows
            writer.startTerm(termB, 0, 1);
            writer.addTermRows(firstChunk, firstFreqs, 0, firstChunk.length);
            int last = firstChunk[firstChunk.length - 1];
            assertThatThrownBy(() -> writer.addTermRows(new int[]{ last }, new int[]{ 1 }, 0, 1))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addTermRows(new int[]{ 1000, 1000 }, new int[]{ 1, 1 }, 0, 2))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addTermRows(new int[]{ 1000, Integer.MAX_VALUE }, new int[]{ 1, 1 }, 0, 2))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addTermRows(new int[]{ 1000, 1001 }, new int[]{ 1, 0 }, 0, 2))
                .isInstanceOf(IllegalArgumentException.class);
            writer.finishTerm();

            // Rejected one-shot addTerm leaves the writer usable for a subsequent valid addTerm
            assertThatThrownBy(() -> writer.addTerm(termC, 0, 1, new int[]{ 5, 5 }, new int[]{ 1, 1 }, 2))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.addTerm(termC, 0, 1, new int[]{ 1 }, new int[]{ 0 }, 1))
                .isInstanceOf(IllegalArgumentException.class);
            writer.addTerm(termC, 0, 1, new int[]{ 42 }, new int[]{ 3 }, 1);
            postingsWritten = writer.getPostingCount();
            metas = writer.complete();
            outputs.finish();
        }

        // Exact postingCount: 2 (termA) + 300 (termB) + 1 (termC) = 303
        assertThat(postingsWritten).isEqualTo(303L);
        try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, false))
        {
            assertThat(reader.meta().postingCount).isEqualTo(303L);
            try (PostingList pl = reader.exactMatch(termB, 0, 1, true, null))
            {
                assertThat(pl).isNotNull();
                for (int i = 0; i < firstChunk.length; i++)
                {
                    assertThat(pl.nextPosting()).isEqualTo(firstChunk[i]);
                    assertThat(pl.frequency()).isEqualTo(firstFreqs[i]);
                }
                assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
            }
            try (PostingList pl = reader.exactMatch(termC, 0, 1, true, null))
            {
                assertThat(pl).isNotNull();
                assertThat(pl.nextPosting()).isEqualTo(42);
                assertThat(pl.frequency()).isEqualTo(3);
                assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
            }
        }
    }

    private static void assertComponentsEqual(IndexComponents.ForWrite expectedComps,
                                              IndexComponents.ForWrite actualComps,
                                              byte[] expectedTerms,
                                              byte[] expectedPostings,
                                              byte[] expectedCrc) throws IOException
    {
        assertThat(Files.readAllBytes(actualComps.get(IndexComponentType.TERMS_DATA).file().toPath())).isEqualTo(expectedTerms);
        assertThat(Files.readAllBytes(actualComps.get(IndexComponentType.POSTING_LISTS).file().toPath())).isEqualTo(expectedPostings);
        byte[] actualCrc = Files.readAllBytes(actualComps.get(IndexComponentType.PAGE_CHECKSUMS).file().toPath());
        if (actualComps.has(IndexComponentType.DOC_LENGTHS))
        {
            // those of the document lengths, which only one of the writers has, come after the others
            long bytes = expectedTerms.length + expectedPostings.length;
            if (actualComps.has(IndexComponentType.POSTING_POSITIONS))
                bytes += actualComps.get(IndexComponentType.POSTING_POSITIONS).file().length();
            int common = Math.toIntExact(PageChecksums.pageCount(bytes)) * Integer.BYTES;
            assertThat(common).isLessThan(PageChecksums.SELF_CHECKSUM_OFFSET);
            actualCrc = Arrays.copyOf(actualCrc, common);
            expectedCrc = Arrays.copyOf(expectedCrc, common);
        }
        assertThat(actualCrc).isEqualTo(expectedCrc);
        assertThat(expectedComps.get(IndexComponentType.TERMS_DATA).file().length())
            .isEqualTo(actualComps.get(IndexComponentType.TERMS_DATA).file().length());
    }

    private static PostingList arrayPostingList(int[] rows, int[] freqs)
    {
        return new PostingList()
        {
            private int idx = 0;

            @Override
            public int nextPosting()
            {
                return idx < rows.length ? rows[idx++] : END_OF_STREAM;
            }

            @Override
            public int frequency()
            {
                return freqs[idx - 1];
            }

            @Override
            public int size()
            {
                return rows.length;
            }

            @Override
            public int advance(int targetRowID)
            {
                while (idx < rows.length && rows[idx] < targetRowID)
                    idx++;
                return idx < rows.length ? rows[idx++] : END_OF_STREAM;
            }
        };
    }

    @Test
    public void testMalformedSplitSlotCountsRejected()
    {
        // Construct a split-slot Section B where header counts declare 0 for a tag referenced in the tag bitmap.
        for (int badTag : new int[]{ V10SectionB.TAG_SINGLETON_FREQ1, V10SectionB.TAG_INLINE_LIST, V10SectionB.TAG_EXTERNAL_LIST })
        {
            int entryCount = 2;
            int singCnt = badTag == V10SectionB.TAG_SINGLETON_FREQ1 ? 0 : 1;
            int inlCnt = badTag == V10SectionB.TAG_INLINE_LIST ? 0 : 1;
            int extCnt = entryCount - singCnt - inlCnt;
            int flags = V10BlockCodec.FLAG_SPLIT_SLOTS;

            ByteBuffer buf = ByteBuffer.allocate(64);
            // Tag bitmap: entry 0 and entry 1 both carry badTag while its split-slot count is 0.
            buf.put((byte) ((badTag & 3) | ((badTag & 3) << 2)));
            buf.put((byte) 0); // singW=1, inlW=1
            buf.putShort((short) singCnt);
            buf.putShort((short) inlCnt);
            buf.putShort((short) extCnt);
            for (int i = 0; i < singCnt; i++)
                buf.put((byte) 1);
            for (int i = 0; i < inlCnt; i++)
                buf.put((byte) 0);
            for (int i = 0; i < extCnt; i++)
            {
                buf.putLong(0L);
                buf.putLong(8L);
                buf.putInt(1);
                buf.putInt(0);
            }
            buf.put((byte) 1); // minimal inline pool byte
            int len = buf.position();
            buf.flip();

            V10SectionB.BlockCursor cursor = new V10SectionB.BlockCursor();
            V10SectionB.EntryDescriptor entry = new V10SectionB.EntryDescriptor();
            assertThatThrownBy(() -> {
                cursor.reset(buf, 0, len, entryCount, flags, "malformed");
                cursor.readEntry(entryCount - 1, entry);
            }).isInstanceOf(CorruptIndexException.class);
        }
    }

    private static void assertFilteredOrderedMatchesOracle(V10DictionaryReader reader,
                                                           byte[] lo,
                                                           boolean loInc,
                                                           byte[] hi,
                                                           boolean hiInc,
                                                           CompiledAutomaton auto,
                                                           boolean asc,
                                                           byte[] resumeTerm,
                                                           int resumeRow,
                                                           BitSet matchingRows) throws IOException
    {
        List<Integer> expectedRows = new ArrayList<>();
        List<byte[]> expectedTerms = new ArrayList<>();
        try (CloseableIterator<RowIdWithByteComparable> it = reader.orderedPostings(lo, loInc, hi, hiInc, auto, asc, queryContext(), resumeTerm, resumeRow))
        {
            while (it.hasNext())
            {
                RowIdWithByteComparable item = it.next();
                int rowId = item.getSegmentRowId();
                if (rowId >= 0 && rowId < matchingRows.length() && matchingRows.get(rowId))
                {
                    expectedRows.add(rowId);
                    expectedTerms.add(ByteSourceInverse.readBytes(item.term().asComparableBytes(ByteComparable.Version.OSS50)));
                }
            }
        }

        List<Integer> actualRows = new ArrayList<>();
        List<byte[]> actualTerms = new ArrayList<>();
        try (CloseableIterator<RowIdWithByteComparable> it = reader.orderedPostings(lo, loInc, hi, hiInc, auto, asc, queryContext(), resumeTerm, resumeRow, matchingRows))
        {
            while (it.hasNext())
            {
                RowIdWithByteComparable item = it.next();
                actualRows.add(item.getSegmentRowId());
                actualTerms.add(ByteSourceInverse.readBytes(item.term().asComparableBytes(ByteComparable.Version.OSS50)));
            }
        }

        assertThat(actualRows).isEqualTo(expectedRows);
        assertThat(actualTerms).hasSameSizeAs(expectedTerms);
        for (int i = 0; i < expectedTerms.size(); i++)
            assertThat(actualTerms.get(i)).isEqualTo(expectedTerms.get(i));
    }

    @Test
    public void testBatchedExactMatchAndCountMany() throws IOException
    {
        CompressionParams[] modes = new CompressionParams[]{ null, CompressionParams.zstd(4096) };
        for (int modeIdx = 0; modeIdx < modes.length; modeIdx++)
        {
            CompressionParams comp = modes[modeIdx];
            IndexContext ctx = SAITester.createIndexContext("batch_idx_" + modeIdx, UTF8Type.instance);
            IndexComponents.ForWrite writeComps = newWriteComponents(ctx);
            SegmentMetadata.ComponentMetadataMap metas;
            int totalTerms = 600;
            try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
                 V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, false, 0, comp, Integer.MAX_VALUE, totalTerms))
            {
                for (int i = 0; i < totalTerms; i++)
                {
                    byte[] k = String.format("term_%04d", i).getBytes(StandardCharsets.UTF_8);
                    int count = (i % 5) + 1;
                    int[] rows = new int[count];
                    for (int r = 0; r < count; r++)
                        rows[r] = i * 10 + r;
                    writer.addRaw(k, 0, k.length, rows, null, count);
                }
                metas = writer.complete();
                outputs.finish();
            }

            try (V10DictionaryReader reader = openReader(ctx, writeComps, metas, false))
            {
                assertThat(reader.meta().numBlocks).isGreaterThan(1);
                assertThat(reader.exactMatchMany(Collections.emptyList(), queryContext(), null)).isEmpty();
                assertThat(reader.exactCountMany(Collections.emptyList(), queryContext())).isEmpty();

                // Mix hits across multiple blocks, duplicate terms, and misses
                List<byte[]> probeTerms = new ArrayList<>();
                Set<Integer> expectedRows = new TreeSet<>();
                List<Long> expectedCounts = new ArrayList<>();
                for (int i = 0; i < totalTerms; i += 3)
                {
                    byte[] hit = String.format("term_%04d", i).getBytes(StandardCharsets.UTF_8);
                    long cnt = (i % 5) + 1;
                    probeTerms.add(hit);
                    expectedCounts.add(cnt);
                    if (i % 9 == 0)
                    {
                        probeTerms.add(hit);
                        expectedCounts.add(cnt);
                    }
                    for (int r = 0; r < cnt; r++)
                        expectedRows.add(i * 10 + r);

                    byte[] miss = String.format("term_%04d_miss", i).getBytes(StandardCharsets.UTF_8);
                    probeTerms.add(miss);
                    expectedCounts.add(0L);
                }

                long[] counts = reader.exactCountMany(probeTerms, queryContext());
                assertThat(counts).hasSize(expectedCounts.size());
                for (int i = 0; i < counts.length; i++)
                    assertThat(counts[i]).isEqualTo(expectedCounts.get(i));

                List<PostingList> postings = reader.exactMatchMany(probeTerms, queryContext(), null);
                Set<Integer> actualRows = new TreeSet<>();
                try
                {
                    for (PostingList pl : postings)
                        actualRows.addAll(drain(pl));
                }
                finally
                {
                    FileUtils.closeQuietly(postings);
                }
                assertThat(actualRows).isEqualTo(expectedRows);

                // All misses
                List<byte[]> misses = Arrays.asList("zzz_1".getBytes(StandardCharsets.UTF_8),
                                                    "zzz_2".getBytes(StandardCharsets.UTF_8));
                assertThat(reader.exactMatchMany(misses, queryContext(), null)).isEmpty();
                assertThat(reader.exactCountMany(misses, queryContext())).containsExactly(0L, 0L);
            }
            ChunksInUse.assertNone();
        }
    }

    @Test
    public void testSeparatePositionsMixedDictionaryAndOptionalPositionsFile() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        IndexContext ctx = SAITester.createIndexContext("mixed_pos_idx", UTF8Type.instance);

        // 1. Freq-1 singleton-only positions dictionary (including pos 0, large positions, and mixed
        //    entries without positions) creates no POSTING_POSITIONS file.
        int leafTerms = 140;
        byte[][] leafKeys = new byte[leafTerms][];
        int[][] leafRows = new int[leafTerms][];
        int[][] leafFreqs = new int[leafTerms][];
        int[][][] leafPositions = new int[leafTerms][][];
        for (int t = 0; t < leafTerms; t++)
        {
            leafKeys[t] = String.format("leaf_%04d", t).getBytes(StandardCharsets.UTF_8);
            leafRows[t] = new int[]{ t * 10 + 1 };
            leafFreqs[t] = new int[]{ 1 };
            int posVal;
            if (t == 0)
                posVal = 0;
            else if (t == 1)
                posVal = 30_000_000;
            else if (t == 2)
                posVal = Integer.MAX_VALUE;
            else
                posVal = (t * 7) % 500;
            leafPositions[t] = new int[][]{ new int[]{ posVal } };
        }

        IndexComponents.ForWrite leafComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap leafMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(leafComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, leafTerms);
             DataOutputBuffer enc = new DataOutputBuffer(32))
        {
            for (int t = 0; t < leafTerms; t++)
            {
                boolean withPos = (t % 4 != 3); // Mix entries with and without positions in the same leaves
                if (!withPos)
                {
                    writer.addTerm(leafKeys[t], 0, leafKeys[t].length, leafRows[t], leafFreqs[t], 1);
                }
                else
                {
                    enc.clear();
                    int pLen = V10PositionsCodec.encodePositions(leafPositions[t][0], 0, 1, enc);
                    writer.addTerm(leafKeys[t], 0, leafKeys[t].length, leafRows[t], leafFreqs[t], 1,
                                   enc.getData(), new int[]{ 0 }, new int[]{ pLen });
                }
            }
            leafMetas = writer.complete();
            outputs.finish();
            assertThat(outputs.hasPositionsOutput()).isFalse();
            assertThat(outputs.positionsLength()).isZero();
        }
        assertThat(leafComps.has(IndexComponentType.POSTING_POSITIONS)).isFalse();
        assertThat(leafMetas.getOptional(IndexComponentType.POSTING_POSITIONS)).isNull();

        try (V10DictionaryReader reader = openReader(ctx, leafComps, leafMetas, false))
        {
            assertThat(reader.meta().hasExternalPositions()).isFalse();
            long[] posRange = new long[2];
            for (int t = 0; t < leafTerms; t++)
            {
                boolean withPos = (t % 4 != 3);
                // Non-phrase read ignores positions cleanly
                try (PostingList pl = reader.exactMatch(leafKeys[t], 0, leafKeys[t].length, true, false, null))
                {
                    assertThat(pl).isNotNull();
                    assertThat(pl.nextPosting()).isEqualTo(leafRows[t][0]);
                    assertThat(pl.frequency()).isEqualTo(1);
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }
                if (withPos)
                {
                    try (PostingList pl = reader.exactMatch(leafKeys[t], 0, leafKeys[t].length, true, true, null))
                    {
                        assertThat(pl).isInstanceOf(V10PostingList.class);
                        V10PostingList vpl = (V10PostingList) pl;
                        assertThat(vpl.positionBlockRange(posRange)).isFalse();
                        assertThat(vpl.nextPosting()).isEqualTo(leafRows[t][0]);
                        assertThat(vpl.positionBlockRange(posRange)).isFalse();
                        assertThat(vpl.positions()).containsExactly(leafPositions[t][0]);
                        assertThat(vpl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                    }
                }
                else
                {
                    int idx = t;
                    assertThatThrownBy(() -> reader.exactMatch(leafKeys[idx], 0, leafKeys[idx].length, true, true, null))
                        .isInstanceOf(CorruptIndexException.class);
                }
            }
        }

        // 2. Mixed dictionary in the same leaves with freq-1 singletons (pos 0 and large), df=1 freq>1 inline,
        //    multi-row inline (>256 pos bytes, staying inline with external position pointers), mixed entries
        //    without positions, and external lists interleaved before later inline lists.
        int[] counts = new int[]{ 1, 1, 1, 1, 4, 10, 128, 300, 5, 1100 };
        boolean[] hasPos = new boolean[]{ true, true, false, true, true, true, false, true, true, true };
        byte[][] keys = new byte[counts.length][];
        int[][] rows = new int[counts.length][];
        int[][] freqs = new int[counts.length][];
        byte[][] encPosBytes = new byte[counts.length][];
        int[][] encPosOffs = new int[counts.length][];
        int[][] encPosLens = new int[counts.length][];
        int[][][] rawPos = new int[counts.length][][];
        byte[] norms = new byte[5000];
        Arrays.fill(norms, V10Bm25Impacts.encodeNorm(64));

        try (DataOutputBuffer enc = new DataOutputBuffer(4096))
        {
            for (int t = 0; t < counts.length; t++)
            {
                keys[t] = String.format("mix_%02d", t).getBytes(StandardCharsets.UTF_8);
                int n = counts[t];
                rows[t] = new int[n];
                freqs[t] = new int[n];
                rawPos[t] = new int[n][];
                enc.clear();
                encPosOffs[t] = new int[n];
                encPosLens[t] = new int[n];
                for (int i = 0; i < n; i++)
                {
                    rows[t][i] = i * 3 + 1;
                    // Term 0 is freq-1 singleton at pos 0, term 1 is freq-1 at pos 30M, term 3 is df=1 freq=4 inline,
                    // term 5 has 10 rows x 40 positions (>400 pos bytes) staying inline with external position pointer,
                    // term 8 is inline after external term 7 in the same leaf.
                    int f;
                    if (t == 0 || t == 1 || t == 2)
                        f = 1;
                    else if (t == 3)
                        f = 4;
                    else if (t == 5)
                        f = 40;
                    else
                        f = 1 + (i % 4);
                    freqs[t][i] = f;
                    rawPos[t][i] = new int[f];
                    if (t == 0)
                        rawPos[t][i][0] = 0;
                    else if (t == 1)
                        rawPos[t][i][0] = 30_000_000;
                    else
                    {
                        for (int k = 0; k < f; k++)
                            rawPos[t][i][k] = k == 1 ? rawPos[t][i][0] : (k * 10 + (i % 5));
                    }
                    if (hasPos[t])
                    {
                        encPosOffs[t][i] = enc.getLength();
                        encPosLens[t][i] = V10PositionsCodec.encodePositions(rawPos[t][i], 0, f, enc);
                    }
                }
                encPosBytes[t] = Arrays.copyOf(enc.getData(), enc.getLength());
            }
        }

        IndexComponents.ForWrite bulkComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap bulkMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(bulkComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, counts.length))
        {
            writer.setEncodedDocLengths(norms);
            for (int t = 0; t < counts.length; t++)
            {
                if (hasPos[t])
                    writer.addTerm(keys[t], 0, keys[t].length, rows[t], freqs[t], counts[t], encPosBytes[t], encPosOffs[t], encPosLens[t]);
                else
                    writer.addTerm(keys[t], 0, keys[t].length, rows[t], freqs[t], counts[t]);
            }
            bulkMetas = writer.complete();
            outputs.finish();
        }
        assertThat(bulkComps.has(IndexComponentType.POSTING_POSITIONS)).isTrue();
        assertThat(bulkMetas.getOptional(IndexComponentType.POSTING_POSITIONS)).isNotNull();

        byte[] expectedTerms = Files.readAllBytes(bulkComps.get(IndexComponentType.TERMS_DATA).file().toPath());
        byte[] expectedPostings = Files.readAllBytes(bulkComps.get(IndexComponentType.POSTING_LISTS).file().toPath());
        byte[] expectedPositions = Files.readAllBytes(bulkComps.get(IndexComponentType.POSTING_POSITIONS).file().toPath());
        byte[] expectedCrc = Files.readAllBytes(bulkComps.get(IndexComponentType.PAGE_CHECKSUMS).file().toPath());

        // Chunked streaming with arbitrary non-128 chunk sizes + V10LiteralIndexWriter must be byte-for-byte identical.
        IndexComponents.ForWrite chunkComps = newWriteComponents(ctx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(chunkComps);
             V10LiteralIndexWriter writer = new V10LiteralIndexWriter(outputs, true, null, counts.length))
        {
            writer.setEncodedDocLengths(norms);
            int[] chunkSteps = new int[]{ 0, 1, 7, 127, 129, 3 };
            for (int t = 0; t < counts.length; t++)
            {
                writer.startTerm(keys[t], 0, keys[t].length, hasPos[t]);
                int pos = 0;
                int step = 0;
                while (pos < counts[t])
                {
                    int take = Math.min(chunkSteps[step++ % chunkSteps.length], counts[t] - pos);
                    if (hasPos[t])
                        writer.addTermRowsWithPositions(rows[t], freqs[t], pos, take, encPosBytes[t], encPosOffs[t], encPosLens[t]);
                    else
                        writer.addTermRows(rows[t], freqs[t], pos, take);
                    pos += take;
                }
                writer.finishTerm();
            }
            writer.finish();
            outputs.finish();
        }
        assertComponentsEqual(bulkComps, chunkComps, expectedTerms, expectedPostings, expectedCrc);
        assertThat(Files.readAllBytes(chunkComps.get(IndexComponentType.POSTING_POSITIONS).file().toPath())).isEqualTo(expectedPositions);

        // Verify reader round-trip, inline vs external placement, and positionBlockRange without touching POSTING_POSITIONS.
        try (V10DictionaryReader reader = openReader(ctx, bulkComps, bulkMetas, false))
        {
            assertThat(reader.meta().hasExternalPositions()).isTrue();
            long[] posRange = new long[2];
            for (int t = 0; t < counts.length; t++)
            {
                try (PostingList pl = reader.exactMatch(keys[t], 0, keys[t].length, true, hasPos[t], null))
                {
                    assertThat(pl).isNotNull();
                    if (hasPos[t])
                    {
                        assertThat(pl).isInstanceOf(V10PostingList.class);
                        V10PostingList vpl = (V10PostingList) pl;
                        boolean isSingletonFreq1 = (t == 0 || t == 1);
                        boolean isExternal = (t == 7 || t == 9);
                        if (isExternal)
                            assertThat(vpl.blocksStart()).isGreaterThanOrEqualTo(0L);
                        else
                            assertThat(vpl.blocksStart()).isLessThan(0L);

                        if (isSingletonFreq1)
                            assertThat(vpl.positionBlockRange(posRange)).isFalse();
                        else if (!isExternal)
                        {
                            assertThat(vpl.positionBlockRange(posRange)).isTrue();
                            assertThat(posRange[1] - posRange[0]).isEqualTo(encPosBytes[t].length);
                        }
                    }
                    int[] buf = new int[64];
                    for (int i = 0; i < counts[t]; i++)
                    {
                        assertThat(pl.nextPosting()).isEqualTo(rows[t][i]);
                        assertThat(pl.frequency()).isEqualTo(freqs[t][i]);
                        if (hasPos[t])
                        {
                            int n = pl.readPositions(buf);
                            assertThat(n).isEqualTo(freqs[t][i]);
                            assertThat(Arrays.copyOf(buf, n)).containsExactly(rawPos[t][i]);
                        }
                    }
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }
            }
        }

        // Verify inline-rows + external-positions throws CorruptIndexException naming POSTING_POSITIONS when truncated.
        File posFile = bulkComps.get(IndexComponentType.POSTING_POSITIONS).file();
        File truncPosFile = new File(tempFolder.newFile("truncated_pos.db"));
        Files.write(truncPosFile.toPath(), Arrays.copyOf(expectedPositions, 16));
        try (FileHandle truncHandle = new FileHandle.Builder(truncPosFile).complete())
        {
            long termsPages = bulkComps.get(IndexComponentType.TERMS_DATA).file().length() >>> PageChecksums.PAGE_SHIFT;
            File crcFile = bulkComps.get(IndexComponentType.PAGE_CHECKSUMS).file();
            try (V10DictionaryReader reader = new V10DictionaryReader(ctx,
                                                                      openChecked(bulkComps.get(IndexComponentType.TERMS_DATA).file(), crcFile, 0L, false),
                                                                      openChecked(bulkComps.get(IndexComponentType.POSTING_LISTS).file(), crcFile, termsPages, false),
                                                                      truncHandle.sharedCopy(),
                                                                      bulkMetas.get(IndexComponentType.TERMS_DATA),
                                                                      truncPosFile.path(),
                                                                      ByteComparable.Version.OSS50))
            {
                assertThatThrownBy(() -> reader.exactMatch(keys[5], 0, keys[5].length, true, true, null))
                    .isInstanceOf(CorruptIndexException.class)
                    .hasMessageContaining(truncPosFile.path());
            }
        }

        // Missing POSTING_POSITIONS when segment metadata hasExternalPositions=true must throw naming the file.
        String expectedMissingPath = posFile.path();
        long termsPages = bulkComps.get(IndexComponentType.TERMS_DATA).file().length() >>> PageChecksums.PAGE_SHIFT;
        File crcFile = bulkComps.get(IndexComponentType.PAGE_CHECKSUMS).file();
        assertThatThrownBy(() -> new V10DictionaryReader(ctx,
                                                         openChecked(bulkComps.get(IndexComponentType.TERMS_DATA).file(), crcFile, 0L, false),
                                                         openChecked(bulkComps.get(IndexComponentType.POSTING_LISTS).file(), crcFile, termsPages, false),
                                                         null,
                                                         bulkMetas.get(IndexComponentType.TERMS_DATA),
                                                         expectedMissingPath,
                                                         ByteComparable.Version.OSS50))
            .isInstanceOf(CorruptIndexException.class)
            .hasMessageContaining(expectedMissingPath);
    }

    @Test
    public void testPositionsPrefixLikePointerTrailerAndCorruptionChecks() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        IndexContext ctx = SAITester.createIndexContext("pos_leaf_edge_idx", UTF8Type.instance);

        // 1. Mixed leaves with freq-1 singletons, multi-occurrence inline lists, and interleaved external lists
        //    plus prefix/automaton walks (collectRange + BlockCursor).
        int numTerms = 40;
        byte[][] keys = new byte[numTerms][];
        int[][] rows = new int[numTerms][];
        int[][] freqs = new int[numTerms][];
        int[][][] pos = new int[numTerms][][];
        for (int t = 0; t < numTerms; t++)
        {
            String prefix = (t < 20) ? "alpha_" : "beta_";
            keys[t] = String.format("%s%03d", prefix, t).getBytes(StandardCharsets.UTF_8);
            int cnt;
            int f;
            if (t < 16)
            {
                cnt = 4;
                f = 6;
            }
            else if (t < 25)
            {
                cnt = 1;
                f = 1;
            }
            else if (t == 30)
            {
                cnt = 300; // external list interleaved inside a leaf with inline position pointers
                f = 2;
            }
            else
            {
                cnt = 12;
                f = 14;
            }
            rows[t] = new int[cnt];
            freqs[t] = new int[cnt];
            pos[t] = new int[cnt][];
            for (int i = 0; i < cnt; i++)
            {
                rows[t][i] = t * 50 + i * 2 + 1;
                freqs[t][i] = f;
                pos[t][i] = new int[f];
                for (int k = 0; k < f; k++)
                    pos[t][i][k] = 200 + k * 5;
            }
        }

        IndexComponents.ForWrite comps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap metas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(comps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, numTerms);
             DataOutputBuffer enc = new DataOutputBuffer(1024))
        {
            for (int t = 0; t < numTerms; t++)
            {
                boolean withPos = (t != 18 && t != 21); // Mix entries without positions inside same leaves
                if (!withPos)
                {
                    writer.addTerm(keys[t], 0, keys[t].length, rows[t], freqs[t], rows[t].length);
                }
                else
                {
                    enc.clear();
                    int[] posOffs = new int[rows[t].length];
                    int[] posLens = new int[rows[t].length];
                    for (int i = 0; i < rows[t].length; i++)
                    {
                        posOffs[i] = enc.getLength();
                        posLens[i] = V10PositionsCodec.encodePositions(pos[t][i], 0, pos[t][i].length, enc);
                    }
                    writer.addTerm(keys[t], 0, keys[t].length, rows[t], freqs[t], rows[t].length,
                                   enc.getData(), posOffs, posLens);
                }
            }
            metas = writer.complete();
            outputs.finish();
            assertThat(outputs.hasPositionsOutput()).isTrue();
        }

        try (V10DictionaryReader reader = openReader(ctx, comps, metas, false))
        {
            for (int t = 0; t < numTerms; t++)
            {
                boolean withPos = (t != 18 && t != 21);
                try (PostingList pl = reader.exactMatch(keys[t], 0, keys[t].length, true, withPos, null))
                {
                    assertThat(pl).isNotNull();
                    for (int i = 0; i < rows[t].length; i++)
                    {
                        assertThat(pl.nextPosting()).isEqualTo(rows[t][i]);
                        assertThat(pl.frequency()).isEqualTo(freqs[t][i]);
                        if (withPos)
                            assertThat(pl.positions()).containsExactly(pos[t][i]);
                    }
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }
            }

            // Prefix rangeMatch ("alpha_") exercises V10SectionB.collectRange over leaves with FLAG_HAS_LEAF_POSITIONS.
            byte[] lo = "alpha_".getBytes(StandardCharsets.UTF_8);
            byte[] hi = AutomatonQueries.prefixUpperBound(lo);
            List<Integer> expectedAlphaRows = new ArrayList<>();
            for (int t = 0; t < 20; t++)
                for (int r : rows[t])
                    expectedAlphaRows.add(r);
            Collections.sort(expectedAlphaRows);

            List<Integer> actualAlphaRows = new ArrayList<>();
            try (PostingList pl = reader.rangeMatch(lo, true, hi, false, null, queryContext(),
                                                    bounds(0, 5000), null, null))
            {
                int r;
                while ((r = pl.nextPosting()) != PostingList.END_OF_STREAM)
                    actualAlphaRows.add(r);
            }
            assertThat(actualAlphaRows).isEqualTo(expectedAlphaRows);

            // Automaton LIKE ("*_01*") exercises BlockCursor + scanAutomatonTerms over positions-bearing leaves.
            CompiledAutomaton likeAuto = LikePatterns.forPatternOperator(Operator.LIKE_CONTAINS,
                                                                         ByteBufferUtil.bytes("_01"), "c");
            List<Integer> expectedLikeRows = new ArrayList<>();
            for (int t = 10; t <= 19; t++)
                for (int r : rows[t])
                    expectedLikeRows.add(r);
            Collections.sort(expectedLikeRows);

            List<Integer> actualLikeRows = new ArrayList<>();
            try (PostingList pl = reader.rangeMatch(null, true, null, true, likeAuto, queryContext(),
                                                    bounds(0, 5000), null, null))
            {
                int r;
                while ((r = pl.nextPosting()) != PostingList.END_OF_STREAM)
                    actualLikeRows.add(r);
            }
            assertThat(actualLikeRows).isEqualTo(expectedLikeRows);

            // Ordered postings over the same prefix verifies BlockCursor on leaves with FLAG_HAS_LEAF_POSITIONS.
            List<Integer> orderedAlpha = drainOrdered(reader.orderedPostings(lo, true, hi, false, null, true,
                                                                             queryContext(), null, -1));
            assertThat(orderedAlpha).containsExactlyInAnyOrderElementsOf(expectedAlphaRows);

            // Sequential TermsCursor with shared postings/positions cursors and one-pass leaf-trailer decoding.
            try (V10DictionaryReader.TermsCursor tc = reader.terms())
            {
                for (int t = 0; t < numTerms; t++)
                {
                    assertThat(tc.next()).isTrue();
                    assertThat(tc.term()).isEqualTo(keys[t]);
                    boolean withPos = (t != 18 && t != 21);
                    PostingList pl = tc.postings(true, withPos);
                    for (int i = 0; i < rows[t].length; i++)
                    {
                        assertThat(pl.nextPosting()).isEqualTo(rows[t][i]);
                        assertThat(pl.frequency()).isEqualTo(freqs[t][i]);
                        if (withPos)
                            assertThat(pl.positions()).containsExactly(pos[t][i]);
                    }
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }
                assertThat(tc.next()).isFalse();
            }

            // Sequential TermsCursor without positions does not require POSTING_POSITIONS.
            try (V10DictionaryReader.TermsCursor tc = reader.terms())
            {
                for (int t = 0; t < numTerms; t++)
                {
                    assertThat(tc.next()).isTrue();
                    PostingList pl = tc.postings(true);
                    for (int i = 0; i < rows[t].length; i++)
                    {
                        assertThat(pl.nextPosting()).isEqualTo(rows[t][i]);
                        assertThat(pl.frequency()).isEqualTo(freqs[t][i]);
                    }
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }
                assertThat(tc.next()).isFalse();
            }
        }

        // 2. Reject corrupt leaf trailers (missing FLAG_HAS_FREQUENCIES, non-zero trailing bitset bits,
        //    non-zero basePosStart on all-singletons, and external entry bit set in posBitset).
        int singFlags = V10BlockCodec.FLAG_ALL_SINGLETONS | V10BlockCodec.FLAG_HAS_FREQUENCIES | V10BlockCodec.FLAG_HAS_LEAF_POSITIONS;
        int noFreqLeafPosFlags = V10BlockCodec.FLAG_ALL_SINGLETONS | V10BlockCodec.FLAG_HAS_LEAF_POSITIONS;
        ByteBuffer noFreqBuf = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
        noFreqBuf.put((byte) 7);
        noFreqBuf.put((byte) 0x01);
        noFreqBuf.put((byte) 0);
        noFreqBuf.put((byte) 5);
        noFreqBuf.putShort((short) 3);
        int noFreqLen = noFreqBuf.position();
        noFreqBuf.flip();
        assertThatThrownBy(() -> V10SectionB.readPostingAt(noFreqBuf, 0, noFreqLen, 1, noFreqLeafPosFlags, 0,
                                                           false, false, null, null, null, null, "no_freq_leaf_pos"))
            .isInstanceOf(CorruptIndexException.class)
            .hasMessageContaining("Leaf token positions require term frequencies");
        assertThatThrownBy(() -> new V10SectionB.BlockCursor().reset(noFreqBuf, 0, noFreqLen, 1, noFreqLeafPosFlags, "no_freq_leaf_pos"))
            .isInstanceOf(CorruptIndexException.class)
            .hasMessageContaining("Leaf token positions require term frequencies");

        ByteBuffer badBitset = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
        badBitset.put((byte) 7); // singleton row 7 (width 1)
        badBitset.put((byte) 0x81); // bit 0 set plus invalid trailing bit 7 for entryCount=1
        badBitset.put((byte) 0); // basePosStart=0
        badBitset.put((byte) 5); // pos=5
        badBitset.putShort((short) 3); // posSectionLen
        int badBitsetLen = badBitset.position();
        badBitset.flip();
        assertThatThrownBy(() -> V10SectionB.readPostingAt(badBitset, 0, badBitsetLen, 1, singFlags, 0,
                                                           true, true, null, null, null, null, "bad_bitset"))
            .isInstanceOf(CorruptIndexException.class);

        ByteBuffer badBase = ByteBuffer.allocate(32).order(ByteOrder.BIG_ENDIAN);
        badBase.put((byte) 7);
        badBase.put((byte) 0x01); // bit 0 set
        badBase.put((byte) 12); // non-zero basePosStart on all-singletons leaf
        badBase.put((byte) 5);
        badBase.putShort((short) 3);
        int badBaseLen = badBase.position();
        badBase.flip();
        assertThatThrownBy(() -> V10SectionB.readPostingAt(badBase, 0, badBaseLen, 1, singFlags, 0,
                                                           true, true, null, null, null, null, "bad_base"))
            .isInstanceOf(CorruptIndexException.class);

        int extLeafPosFlags = V10BlockCodec.FLAG_HAS_FREQUENCIES | V10BlockCodec.FLAG_HAS_LEAF_POSITIONS;
        ByteBuffer badExtBit = ByteBuffer.allocate(64).order(ByteOrder.BIG_ENDIAN);
        badExtBit.put((byte) ((V10SectionB.TAG_SINGLETON_FREQ1) | (V10SectionB.TAG_EXTERNAL_LIST << 2))); // entry 0 sing, entry 1 ext
        badExtBit.put((byte) 7); // entry 0 singleton row=7
        badExtBit.put((byte) 0); // entry 1 ext slot=0
        badExtBit.putInt(1); // extCount=1
        badExtBit.putLong(0L); // blocksStart
        badExtBit.putLong(16L); // footerOffset
        badExtBit.putInt(10); // totalCount
        badExtBit.putInt(0); // dirLen
        badExtBit.put((byte) 0x03); // posBitset: bits 0 and 1 set (external entry 1 illegally flagged)
        badExtBit.put((byte) 0); // basePosStart=0
        badExtBit.put((byte) 5); // entry 0 pos=5
        badExtBit.put((byte) 3); // bogus entry 1 val
        badExtBit.putShort((short) 4); // posSectionLen
        int badExtBitLen = badExtBit.position();
        badExtBit.flip();
        assertThatThrownBy(() -> V10SectionB.readPostingAt(badExtBit, 0, badExtBitLen, 2, extLeafPosFlags, 0,
                                                           true, true, null, null, null, null, "bad_ext_bit"))
            .isInstanceOf(CorruptIndexException.class)
            .hasMessageContaining("External entry 1 has leaf position bit set");
        assertThatThrownBy(() -> {
            V10SectionB.BlockCursor bc = new V10SectionB.BlockCursor();
            bc.reset(badExtBit, 0, badExtBitLen, 2, extLeafPosFlags, "bad_ext_bit");
            bc.openPostingAt(0, true, true, null, null, null, null, null, null, null, false);
        }).isInstanceOf(CorruptIndexException.class)
          .hasMessageContaining("External entry 1 has leaf position bit set");

        // 3. Reject negative on-disk dirLen in Section B (uniform-slot external entry).
        ByteBuffer badSecB = ByteBuffer.allocate(64).order(ByteOrder.BIG_ENDIAN);
        badSecB.put((byte) (V10SectionB.TAG_EXTERNAL_LIST)); // 1 entry, tag=2
        badSecB.put((byte) 0); // slot=0 (width 1)
        badSecB.putInt(1); // extCount=1
        badSecB.putLong(0L); // blocksStart
        badSecB.putLong(16L); // footerOffset
        badSecB.putInt(10); // totalCount
        badSecB.putInt(-5); // negative dirLen
        int badLen = badSecB.position();
        badSecB.flip();
        int badFlags = 0; // rowIdWidth=1 (code 0), uniform slots, no frequencies
        V10SectionB.BlockCursor cursor = new V10SectionB.BlockCursor();
        V10SectionB.EntryDescriptor entry = new V10SectionB.EntryDescriptor();
        assertThatThrownBy(() -> {
            cursor.reset(badSecB, 0, badLen, 1, badFlags, "bad_dirlen");
            cursor.readEntry(0, entry);
        }).isInstanceOf(CorruptIndexException.class);
        assertThatThrownBy(() -> V10SectionB.collectRange(badSecB, 0, badLen, 1, badFlags, 0, 1, new V10SectionB.RowCollector()
        {
            @Override public void addRowId(int rowId) {}
            @Override public void addExternalList(long s, long f, int c, int d, boolean hf, boolean hp) {}
        }, "bad_dirlen")).isInstanceOf(CorruptIndexException.class);

        // 4. Failed add(PostingList) with bad positions after external spill latches failed state on V10DictionaryWriter.
        Map<String, String> posOpts = new HashMap<>();
        posOpts.put("index_analyzer", "standard");
        posOpts.put("positions", "true");
        IndexContext posCtx = new IndexContext("test_ks",
                                               "test_cf",
                                               TableId.generate(),
                                               UTF8Type.instance,
                                               new ClusteringComparator(),
                                               ColumnMetadata.regularColumn("sai", "internal", "pos_fail_idx", UTF8Type.instance),
                                               IndexTarget.Type.SIMPLE,
                                               IndexMetadata.fromSchemaMetadata("pos_fail_idx", IndexMetadata.Kind.CUSTOM, posOpts),
                                               MockSchema.newCFS("test_ks"));
        IndexComponents.ForWrite failComps = newWriteComponents(posCtx);
        try (V10IndexOutputs outputs = new V10IndexOutputs(failComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, 4))
        {
            PostingList badList = new PostingList()
            {
                private int idx = 0;

                @Override
                public int nextPosting()
                {
                    return idx < 300 ? idx++ : END_OF_STREAM;
                }

                @Override
                public int frequency()
                {
                    return idx == 270 ? 2 : 1;
                }

                @Override
                public int[] positions()
                {
                    return idx == 270 ? new int[]{ 5 } : new int[]{ 1 }; // mismatch after transitioning to external
                }

                @Override
                public int size()
                {
                    return 300;
                }

                @Override
                public int advance(int targetRowID)
                {
                    throw new UnsupportedOperationException();
                }
            };
            byte[] termA = "a".getBytes(StandardCharsets.UTF_8);
            byte[] termB = "b".getBytes(StandardCharsets.UTF_8);
            assertThatThrownBy(() -> writer.add(termA, 0, termA.length, badList))
                .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> writer.startTerm(termB, 0, termB.length, true))
                .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(writer::complete)
                .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    public void testInlinePositionsMissingTruncatedEarlyFlushAndSingletonGuard() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        IndexContext ctx = SAITester.createIndexContext("inline_pos_edge_idx", UTF8Type.instance);

        // 1. Missing and truncated POSTING_POSITIONS on multi-occurrence inline lists.
        ByteBuffer inlineSecB = ByteBuffer.allocate(64).order(ByteOrder.BIG_ENDIAN);
        inlineSecB.put((byte) V10SectionB.TAG_INLINE_LIST); // 1 entry, tag=1
        inlineSecB.put((byte) 0); // slot=0
        inlineSecB.putInt(0); // extCount=0
        inlineSecB.put((byte) 4); // count=2, hasFreq=0 -> (2<<1)=4
        inlineSecB.put((byte) 3); // row 3
        inlineSecB.put((byte) 4); // delta-1=4 -> row 8
        inlineSecB.put((byte) 0x01); // posBitset bit 0
        inlineSecB.put((byte) 0); // basePosStart=0
        inlineSecB.put((byte) 20); // posLen=20
        inlineSecB.putShort((short) 3); // posSectionLen=3
        int inlineSecBLen = inlineSecB.position();
        inlineSecB.flip();
        int inlFlags = V10BlockCodec.FLAG_HAS_FREQUENCIES | V10BlockCodec.FLAG_HAS_LEAF_POSITIONS;

        String expectedMissing = "/missing/inline-PostingPositions.db";
        assertThatThrownBy(() -> V10SectionB.readPostingAt(inlineSecB, 0, inlineSecBLen, 1, inlFlags, 0,
                                                           true, true, null, null, expectedMissing, null, "inline_missing"))
            .isInstanceOf(CorruptIndexException.class)
            .hasMessageContaining(expectedMissing);

        // Truncated POSTING_POSITIONS (file length < posStart + posLen) fails naming the positions file.
        java.nio.file.Path shortPosPath = Files.createTempFile("short_pos", ".db");
        try
        {
            Files.write(shortPosPath, new byte[8]);
            File shortPosFile = new File(shortPosPath.toFile());
            try (FileHandle shortPosHandle = new FileHandle.Builder(shortPosFile).bufferSize(4096).complete())
            {
                assertThatThrownBy(() -> V10SectionB.readPostingAt(inlineSecB, 0, inlineSecBLen, 1, inlFlags, 0,
                                                                   true, true, null, shortPosHandle, shortPosFile.path(),
                                                                   null, "inline_trunc"))
                    .isInstanceOf(CorruptIndexException.class)
                    .hasMessageContaining(shortPosFile.path());
            }
        }
        finally
        {
            Files.deleteIfExists(shortPosPath);
        }

        // 2. MAX_BUFFERED_LEAF_POS_BYTES triggers an early leaf flush when inline positions exceed 1 MiB.
        int termCount = 64;
        int rowsPerTerm = 10;
        int freqPerRow = 2000; // 20 KiB per term -> 1.28 MiB total (> 1 MiB cap) with ~2 KiB leaf payload
        byte[][] keys = new byte[termCount][];
        int[][] rows = new int[termCount][];
        int[][] freqs = new int[termCount][];
        int[] rowPositions = new int[freqPerRow];
        for (int k = 0; k < freqPerRow; k++)
            rowPositions[k] = k * 2;

        IndexComponents.ForWrite flushComps = newWriteComponents(ctx);
        SegmentMetadata.ComponentMetadataMap flushMetas;
        try (V10IndexOutputs outputs = new V10IndexOutputs(flushComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, termCount);
             DataOutputBuffer enc = new DataOutputBuffer(4096))
        {
            int singleRowLen = V10PositionsCodec.encodePositions(rowPositions, 0, freqPerRow, enc);
            byte[] singleRowBytes = Arrays.copyOf(enc.getData(), singleRowLen);
            int[] pOffs = new int[rowsPerTerm];
            int[] pLens = new int[rowsPerTerm];
            Arrays.fill(pOffs, 0);
            Arrays.fill(pLens, singleRowLen);
            for (int t = 0; t < termCount; t++)
            {
                keys[t] = String.format("bigpos_%02d", t).getBytes(StandardCharsets.UTF_8);
                rows[t] = new int[rowsPerTerm];
                freqs[t] = new int[rowsPerTerm];
                for (int i = 0; i < rowsPerTerm; i++)
                {
                    rows[t][i] = t * 100 + i;
                    freqs[t][i] = freqPerRow;
                }
                writer.addTerm(keys[t], 0, keys[t].length, rows[t], freqs[t], rowsPerTerm, singleRowBytes, pOffs, pLens);
            }
            flushMetas = writer.complete();
            outputs.finish();
            assertThat(outputs.hasPositionsOutput()).isTrue();
        }

        try (V10DictionaryReader reader = openReader(ctx, flushComps, flushMetas, false))
        {
            assertThat(reader.meta().numBlocks).isGreaterThanOrEqualTo(2);
            int[] posDst = new int[freqPerRow];
            try (V10DictionaryReader.TermsCursor tc = reader.terms())
            {
                for (int t = 0; t < termCount; t++)
                {
                    assertThat(tc.next()).isTrue();
                    assertThat(tc.term()).isEqualTo(keys[t]);
                    PostingList pl = tc.postings(true, true);
                    for (int i = 0; i < rowsPerTerm; i++)
                    {
                        assertThat(pl.nextPosting()).isEqualTo(rows[t][i]);
                        assertThat(pl.frequency()).isEqualTo(freqPerRow);
                        assertThat(pl.readPositions(posDst)).isEqualTo(freqPerRow);
                        assertThat(posDst[0]).isEqualTo(0);
                        assertThat(posDst[freqPerRow - 1]).isEqualTo((freqPerRow - 1) * 2);
                    }
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }
                assertThat(tc.next()).isFalse();
            }
        }

        // 3. Freq-1 singleton positions() guard after readPositions/nextPosition consumed the row.
        try (V10PostingList sing = V10PostingList.singletonWithPosition(42, 17, null, "sing_guard"))
        {
            assertThat(sing.nextPosting()).isEqualTo(42);
            int[] dst = new int[1];
            assertThat(sing.readPositions(dst)).isEqualTo(1);
            assertThat(dst[0]).isEqualTo(17);
            assertThatThrownBy(sing::positions).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> sing.readPositions(dst)).isInstanceOf(IllegalStateException.class);

            sing.reset();
            assertThat(sing.nextPosting()).isEqualTo(42);
            assertThat(sing.positions()).containsExactly(17);
            assertThat(sing.positions()).containsExactly(17); // idempotent when cached by positions()
            assertThatThrownBy(() -> sing.readPositions(dst)).isInstanceOf(IllegalStateException.class);

            sing.reset();
            assertThat(sing.nextPosting()).isEqualTo(42);
            assertThat(sing.nextPosition()).isEqualTo(17);
            assertThat(sing.nextPosition()).isEqualTo(-1);
            assertThatThrownBy(sing::positions).isInstanceOf(IllegalStateException.class);
        }
    }

    /** In-memory 4 KiB page-oriented {@link V10PageSource} for standalone writer and walk tests. */
    private static final class ArrayPageSource implements V10PageSource
    {
        private final byte[] bytes;
        private final String path;
        private final int pageSize;
        private final AtomicInteger pageLoads;
        private ByteBuffer loadedPage;
        private long loadedPageStart = -1L;

        ArrayPageSource(byte[] bytes, String path, int pageSize, AtomicInteger pageLoads)
        {
            this.bytes = bytes;
            this.path = path;
            this.pageSize = pageSize;
            this.pageLoads = pageLoads;
        }

        @Override
        public int pageSize()
        {
            return pageSize;
        }

        @Override
        public int loadedOffset(long place, int length)
        {
            if (loadedPage == null || place < loadedPageStart)
                return -1;
            long end = loadedPageStart + loadedPage.limit();
            if (place + length > end)
                return -1;
            return (int) (place - loadedPageStart);
        }

        @Override
        public int contiguousOffset(long place, int length) throws IOException
        {
            if (place < 0L || length < 0 || place + length > bytes.length)
                throw new IOException("Read past EOF at " + place);
            long pageStart = (place / pageSize) * pageSize;
            int pageLen = (int) Math.min(pageSize, bytes.length - pageStart);
            if (loadedPage == null || loadedPageStart != pageStart)
            {
                pageLoads.incrementAndGet();
                loadedPage = ByteBuffer.wrap(bytes, (int) pageStart, pageLen).slice().order(ByteOrder.BIG_ENDIAN);
                loadedPageStart = pageStart;
            }
            int rel = (int) (place - pageStart);
            return rel + length <= pageLen ? rel : -1;
        }

        @Override
        public ByteBuffer bigEndianPage()
        {
            return loadedPage;
        }

        @Override
        public int pageRemaining(long place)
        {
            if (loadedPage == null || place < loadedPageStart)
                return 0;
            return Math.max(0, loadedPage.limit() - (int) (place - loadedPageStart));
        }

        @Override
        public long length()
        {
            return bytes.length;
        }

        @Override
        public String filePath()
        {
            return path;
        }

        @Override
        public void readBytes(long place, byte[] dst, int dstOff, int length) throws IOException
        {
            if (place < 0L || length < 0 || place + length > bytes.length)
                throw new IOException("Read past EOF at " + place);
            long pos = place;
            int rem = length;
            int off = dstOff;
            while (rem > 0)
            {
                int rel = contiguousOffset(pos, 1);
                int take = Math.min(rem, pageRemaining(pos));
                System.arraycopy(bytes, (int) (loadedPageStart + rel), dst, off, take);
                pos += take;
                off += take;
                rem -= take;
            }
        }

        @Override
        public V10PageSource clone()
        {
            return new ArrayPageSource(bytes, path, pageSize, pageLoads);
        }

        @Override
        public void release()
        {
            loadedPage = null;
            loadedPageStart = -1L;
        }
    }

    private static byte[] pathKey(int path, String word)
    {
        byte[] w = word.getBytes(StandardCharsets.UTF_8);
        byte[] k = new byte[2 + w.length];
        k[0] = (byte) (path >>> 8);
        k[1] = (byte) path;
        System.arraycopy(w, 0, k, 2, w.length);
        return k;
    }

    @Test
    public void testStandaloneOutputsFinishBlocksMixedPathsAndReaderLimits() throws IOException
    {
        // Only freq-1 singletons carry positions alongside non-position terms, so the positions supplier stays unused.
        ByteBuffersDataOutput singWordsBuf = new ByteBuffersDataOutput();
        ByteBuffersDataOutput singRowsBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput singWordsOut = new ByteBuffersIndexOutput(singWordsBuf, "sing.words", "sing.words");
        ByteBuffersIndexOutput singRowsOut = new ByteBuffersIndexOutput(singRowsBuf, "sing.rows", "sing.rows");
        singWordsOut.writeLong(0L);
        singWordsOut.writeLong(0L);
        singRowsOut.writeLong(0L);
        singRowsOut.writeLong(0L);
        AtomicInteger posSupplierCalls = new AtomicInteger();

        V10DictionaryWriter.StandaloneResult singResult;
        try (V10DictionaryWriter writer = V10DictionaryWriter.forOutputs(singWordsOut, singRowsOut, () -> {
            posSupplierCalls.incrementAndGet();
            return new ByteBuffersIndexOutput(new ByteBuffersDataOutput(), "sing.pos", "sing.pos");
        }, true))
        {
            writer.setMaxInlineRows(128);
            byte[] k0 = pathKey(0, "alpha");
            writer.addTerm(k0, 0, k0.length, new int[]{ 7 }, new int[]{ 1 }, 1);
            byte[] k1 = pathKey(1, "beta");
            byte[] p0 = new byte[1];
            V10PositionsCodec.writeLeb128(0, p0, 0);
            writer.addTerm(k1, 0, k1.length, new int[]{ 11 }, new int[]{ 1 }, 1, p0, new int[]{ 0 }, new int[]{ 1 });
            byte[] k2 = pathKey(1, "gamma");
            byte[] pBig = new byte[5];
            int pBigLen = V10PositionsCodec.writeLeb128(25_000_000, pBig, 0);
            writer.addTerm(k2, 0, k2.length, new int[]{ 19 }, new int[]{ 1 }, 1, pBig, new int[]{ 0 }, new int[]{ pBigLen });
            // slices that overlap, with a byte that belongs to none
            byte[] k3 = pathKey(1, "zeta");
            assertThatThrownBy(() -> writer.addRawWithPositions(k3, 0, k3.length, new int[]{ 0, 1, 2 }, new int[]{ 1, 1, 1 }, 3, new byte[]{ 5, -1, 7 }, new int[]{ 0, 0, 2 }, new int[]{ 1, 1, 1 }))
                .isInstanceOf(IllegalArgumentException.class);
            // complete() must be refused on standalone writers.
            assertThatThrownBy(writer::complete).isInstanceOf(IllegalStateException.class);
            singResult = writer.finishBlocks();
        }
        assertThat(posSupplierCalls.get()).isZero();
        assertThat(singResult.hasExternalPositions).isFalse();
        assertThat(singResult.blocksStart).isEqualTo(16L);
        assertThat(singResult.numBlocks).isEqualTo(1);
        assertThat(singResult.termCount).isEqualTo(3L);

        ArrayPageSource singWordsSrc = new ArrayPageSource(singWordsBuf.toArrayCopy(), "sing.words", 4096, new AtomicInteger());
        ArrayPageSource singRowsSrc = new ArrayPageSource(singRowsBuf.toArrayCopy(), "sing.rows", 4096, new AtomicInteger());
        V10PageCursor singCursor = new V10PageCursor(singWordsSrc);
        try (V10BlockCodec.BlockView view = new V10BlockCodec.BlockView())
        {
            // maxLeafEntries < actual entryCount must fail before array sizing.
            assertThatThrownBy(() -> V10BlockCodec.readSectionAOnly(singCursor, singResult.blocksStart, singResult.blocksEnd, null, 2, view))
                .isInstanceOf(CorruptIndexException.class);

            V10BlockCodec.readSectionAOnly(singCursor, singResult.blocksStart, singResult.blocksEnd, null, 128, view);
            V10BlockCodec.ensureSectionBLoaded(singCursor, singResult.blocksStart, view);
            V10SectionB.Entry e0 = V10SectionB.readEntry(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, 0, 128, "sing.words");
            V10SectionB.Entry e1 = V10SectionB.readEntry(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, 1, 128, "sing.words");
            V10SectionB.Entry e2 = V10SectionB.readEntry(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, 2, 128, "sing.words");
            assertThat(e0.hasPositions).isFalse();
            assertThat(e1.hasPositions).isTrue();
            assertThat(e1.singletonPosition).isZero();
            assertThat(e2.hasPositions).isTrue();
            assertThat(e2.singletonPosition).isEqualTo(25_000_000);
            try (V10PostingList pl1 = V10PostingList.open(e1, singRowsSrc, true);
                 V10PostingList pl2 = V10PostingList.open(e2, singRowsSrc, true))
            {
                assertThat(pl1.nextPosting()).isEqualTo(11);
                assertThat(pl1.positions()).containsExactly(0);
                assertThat(pl2.nextPosting()).isEqualTo(19);
                assertThat(pl2.positions()).containsExactly(25_000_000);
            }
        }

        // Multi-block standalone dictionary with mixed-path positions (path 0 without positions and path 1 with
        // freq-1 singletons, inline df=12, and external df=300), caller headers, separate tree output, and reader helpers.
        ByteBuffersDataOutput wordsBuf = new ByteBuffersDataOutput();
        ByteBuffersDataOutput rowsBuf = new ByteBuffersDataOutput();
        ByteBuffersDataOutput posBuf = new ByteBuffersDataOutput();
        ByteBuffersDataOutput treeBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput wordsOut = new ByteBuffersIndexOutput(wordsBuf, "mix.words", "mix.words");
        ByteBuffersIndexOutput rowsOut = new ByteBuffersIndexOutput(rowsBuf, "mix.rows", "mix.rows");
        ByteBuffersIndexOutput treeOut = new ByteBuffersIndexOutput(treeBuf, "mix.tree", "mix.tree");
        wordsOut.writeLong(0x54584A4100000001L);
        wordsOut.writeLong(0L);
        rowsOut.writeLong(0x54584A4100000001L);
        rowsOut.writeLong(0L);

        byte[] norms = new byte[4096];
        Arrays.fill(norms, V10Bm25Impacts.encodeNorm(32));
        AtomicInteger extPosOpens = new AtomicInteger();

        int numTermsPerPath = 180;
        List<byte[]> allKeys = new ArrayList<>();
        V10DictionaryWriter.StandaloneResult res;
        try (V10DictionaryWriter writer = V10DictionaryWriter.forOutputs(wordsOut, rowsOut, () -> {
            extPosOpens.incrementAndGet();
            ByteBuffersIndexOutput out = new ByteBuffersIndexOutput(posBuf, "mix.pos", "mix.pos");
            out.writeLong(0x54584A4100000001L);
            out.writeLong(0L);
            return out;
        }, true);
             DataOutputBuffer enc = new DataOutputBuffer(1024))
        {
            writer.setMaxInlineRows(128);
            writer.setEncodedDocLengths(norms);
            for (int path = 0; path < 2; path++)
            {
                boolean withPos = (path == 1);
                for (int i = 0; i < numTermsPerPath; i++)
                {
                    byte[] k = pathKey(path, String.format("term_%04d", i));
                    allKeys.add(k);
                    int count = (i % 60 == 0) ? 300 : ((i % 5 == 0) ? 12 : 1);
                    int[] r = new int[count];
                    int[] f = new int[count];
                    int[] pOff = new int[count];
                    int[] pLen = new int[count];
                    enc.clear();
                    for (int j = 0; j < count; j++)
                    {
                        r[j] = j * 3 + (i & 1);
                        f[j] = (count == 1) ? 1 : (1 + (j % 3));
                        if (withPos)
                        {
                            int[] positions = new int[f[j]];
                            for (int p = 0; p < f[j]; p++)
                                positions[p] = p * 7 + (i % 13);
                            pOff[j] = enc.getLength();
                            pLen[j] = V10PositionsCodec.encodePositions(positions, 0, f[j], enc);
                        }
                    }
                    if (withPos && count <= 128 && i % 2 == 0)
                        writer.addRawWithPositions(k, 0, k.length, r, f, count, enc.getData(), pOff, pLen);
                    else if (withPos)
                        writer.addTerm(k, 0, k.length, r, f, count, enc.getData(), pOff, pLen);
                    else
                        writer.addTerm(k, 0, k.length, r, f, count);
                }
            }
            res = writer.finishBlocks(treeOut);
        }
        assertThat(extPosOpens.get()).isEqualTo(1);
        assertThat(res.hasExternalPositions).isTrue();
        assertThat(res.numBlocks).isGreaterThan(1);
        assertThat(res.trieRoot).isGreaterThanOrEqualTo(0L);
        assertThat(res.positionsStartOffset).isEqualTo(16L);
        assertThat(res.positionsLength).isGreaterThan(0L);

        ArrayPageSource wordsSrc = new ArrayPageSource(wordsBuf.toArrayCopy(), "mix.words", 4096, new AtomicInteger());
        ArrayPageSource rowsSrc = new ArrayPageSource(rowsBuf.toArrayCopy(), "mix.rows", 4096, new AtomicInteger());
        ArrayPageSource posSrc = new ArrayPageSource(posBuf.toArrayCopy(), "mix.pos", 4096, new AtomicInteger());
        ArrayPageSource treeSrc = new ArrayPageSource(treeBuf.toArrayCopy(), "mix.tree", 4096, new AtomicInteger());

        V10PageCursor treeCursor = new V10PageCursor(treeSrc);
        V10UpperTrie.BlockLocation loc = new V10UpperTrie.BlockLocation();
        V10PageCursor wordsCursor = new V10PageCursor(wordsSrc);
        V10StringLeafBlock.BlockBounds bounds = new V10StringLeafBlock.BlockBounds();
        V10StringLeafBlock.TermCursor termCursor = new V10StringLeafBlock.TermCursor();

        try (V10BlockCodec.BlockView view = new V10BlockCodec.BlockView())
        {
            // Verify static V10UpperTrie.floor, readBounds, search, readDocFreq, readEntry, mayMatch, and non-phrase vs phrase reads.
            for (int path = 0; path < 2; path++)
            {
                for (int i : new int[]{ 0, 5, 17, 60, 120, 179 })
                {
                    byte[] k = pathKey(path, String.format("term_%04d", i));
                    V10UpperTrie.floor(treeCursor, res.trieRoot, false, k, 0, k.length, loc);
                    long blockStart = loc.relOffset;
                    V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, res.blocksEnd, null, 128, view);
                    V10StringLeafBlock.readBounds(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags, bounds, "mix.words");
                    assertThat(Arrays.compareUnsigned(bounds.firstKey, 0, bounds.firstKeyLen, k, 0, k.length)).isLessThanOrEqualTo(0);
                    assertThat(Arrays.compareUnsigned(bounds.lastKey, 0, bounds.lastKeyLen, k, 0, k.length)).isGreaterThanOrEqualTo(0);

                    int idx = V10StringLeafBlock.search(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags, k, 0, k.length, "mix.words");
                    assertThat(idx).isGreaterThanOrEqualTo(0);
                    V10BlockCodec.ensureSectionBLoaded(wordsCursor, blockStart, view);

                    int expectedCount = (i % 60 == 0) ? 300 : ((i % 5 == 0) ? 12 : 1);
                    assertThat(V10SectionB.readDocFreq(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, idx, 128, "mix.words"))
                        .isEqualTo(expectedCount);
                    if (expectedCount == 12)
                    {
                        // Reader maxInlineRows limit rejects inline lists exceeding the cap before allocating.
                        assertThatThrownBy(() -> V10SectionB.readEntry(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, idx, 8, "mix.words"))
                            .isInstanceOf(CorruptIndexException.class);
                    }
                    V10SectionB.Entry entry = V10SectionB.readEntry(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, idx, 128, "mix.words");
                    assertThat(entry.docFreq).isEqualTo(expectedCount);
                    assertThat(entry.hasPositions).isEqualTo(path == 1);

                    FixedBitSet matchBit = new FixedBitSet(1000);
                    matchBit.set((i & 1));
                    assertThat(entry.mayMatch(matchBit, "mix.words")).isTrue();

                    // Non-phrase open WITHOUT positionsSource succeeds even on position-bearing external & inline entries.
                    V10SectionB.Entry withoutPositions = V10SectionB.readEntryWithoutPositions(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, idx, 128, "mix.words");
                    assertThat(withoutPositions.docFreq).isEqualTo(expectedCount);
                    for (V10SectionB.Entry opened : List.of(entry, withoutPositions))
                    {
                        try (V10PostingList noPosList = V10PostingList.open(opened, rowsSrc, true))
                        {
                            for (int j = 0; j < expectedCount; j++)
                            {
                                assertThat(noPosList.nextPosting()).isEqualTo(j * 3 + (i & 1));
                                assertThat(noPosList.frequencyChecked()).isEqualTo(expectedCount == 1 ? 1 : (1 + (j % 3)));
                            }
                            assertThat(noPosList.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                        }
                    }

                    // Phrase open WITH positionsSource reads exact positions and exposes positionBlockRange for multi-occ entries.
                    if (path == 1)
                    {
                        try (V10PostingList posList = V10PostingList.open(entry, rowsSrc, posSrc, "mix.pos", true, 128))
                        {
                            long[] range = new long[2];
                            for (int j = 0; j < expectedCount; j++)
                            {
                                assertThat(posList.nextPosting()).isEqualTo(j * 3 + (i & 1));
                                if (j == 0)
                                    assertThat(posList.positionBlockRange(range)).isEqualTo(expectedCount > 1);
                                int f = expectedCount == 1 ? 1 : (1 + (j % 3));
                                int[] got = posList.positions();
                                assertThat(got).hasSize(f);
                                for (int p = 0; p < f; p++)
                                    assertThat(got[p]).isEqualTo(p * 7 + (i % 13));
                            }
                        }
                    }
                }
            }

            // Verify zero-allocation forward TermCursor walks every key across all leaf blocks in exact order.
            int seen = 0;
            long blk = res.blocksStart;
            while (blk < res.blocksEnd)
            {
                V10BlockCodec.readSectionAOnly(wordsCursor, blk, res.blocksEnd, null, 128, view);
                termCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags, 0, "mix.words");
                while (termCursor.hasCurrent())
                {
                    byte[] expected = allKeys.get(seen++);
                    assertThat(Arrays.copyOf(termCursor.currentBuffer(), termCursor.currentLength())).isEqualTo(expected);
                    if (!termCursor.next())
                        break;
                }
                termCursor.clear();
                blk = view.nextBlockStart;
            }
            assertThat(seen).isEqualTo(allKeys.size());
        }
        treeCursor.release();
    }

    @Test
    public void testStepLimitedPathAutomatonWalkAndLeafScan() throws IOException
    {
        ByteBuffersDataOutput wordsBuf = new ByteBuffersDataOutput();
        ByteBuffersDataOutput rowsBuf = new ByteBuffersDataOutput();
        ByteBuffersDataOutput treeBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput wordsOut = new ByteBuffersIndexOutput(wordsBuf, "pat.words", "pat.words");
        ByteBuffersIndexOutput rowsOut = new ByteBuffersIndexOutput(rowsBuf, "pat.rows", "pat.rows");
        ByteBuffersIndexOutput treeOut = new ByteBuffersIndexOutput(treeBuf, "pat.tree", "pat.tree");

        List<String> path1Words = new ArrayList<>();
        V10DictionaryWriter.StandaloneResult res;
        try (V10DictionaryWriter writer = V10DictionaryWriter.forOutputs(wordsOut, rowsOut, null, true))
        {
            writer.setMaxInlineRows(128);
            for (int path = 0; path < 3; path++)
            {
                for (int i = 0; i < 600; i++)
                {
                    String w = String.format("w%02d_%03d_%s", i / 20, i, (i % 7 == 0) ? "cat" : "dog");
                    if (path == 1)
                        path1Words.add(w);
                    byte[] k = pathKey(path, w);
                    writer.addTerm(k, 0, k.length, new int[]{ i }, new int[]{ 1 }, 1);
                }
            }
            res = writer.finishBlocks(treeOut);
        }
        assertThat(res.numBlocks).isGreaterThan(10);

        AtomicInteger treeLoads = new AtomicInteger();
        ArrayPageSource wordsSrc = new ArrayPageSource(wordsBuf.toArrayCopy(), "pat.words", 4096, new AtomicInteger());
        ArrayPageSource treeSrc = new ArrayPageSource(treeBuf.toArrayCopy(), "pat.tree", 4096, treeLoads);

        ByteRunAutomaton dfa = new ByteRunAutomaton(Operations.determinize(new RegExp("w0[12]_.*cat").toAutomaton(), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT));
        V10UpperTrie.DfaLiveTable table = V10UpperTrie.DfaLiveTable.forAutomaton(dfa);
        assertThat(table).isNotNull();
        assertThat(table.isStartLive()).isTrue();

        V10UpperTrie.BlockOffsetCollector blocks = new V10UpperTrie.BlockOffsetCollector();
        boolean completed = V10UpperTrie.collectAutomatonBlocks(treeSrc.clone(), res.trieRoot, res.blocksEnd, res.numBlocks,
                                                                1, new byte[]{ 'w', '0' }, table, nodes -> true, blocks);
        assertThat(completed).isTrue();
        assertThat(blocks.count).isGreaterThan(0);

        // Scan collected blocks via both array-backed and direct ByteBuffer paths and compare against brute force.
        List<String> expected = new ArrayList<>();
        for (String w : path1Words)
        {
            byte[] wb = w.getBytes(StandardCharsets.UTF_8);
            if (dfa.run(wb, 0, wb.length))
                expected.add(w);
        }
        assertThat(expected).isNotEmpty();

        V10StringLeafBlock.ScanState scanState = new V10StringLeafBlock.ScanState();
        V10PageCursor wordsCursor = new V10PageCursor(wordsSrc);
        for (boolean directBuf : new boolean[]{ false, true })
        {
            List<String> found = new ArrayList<>();
            try (V10BlockCodec.BlockView view = new V10BlockCodec.BlockView())
            {
                for (int b = 0; b < blocks.count; b++)
                {
                    V10BlockCodec.readSectionAOnly(wordsCursor, blocks.offsets[b], res.blocksEnd, null, 128, view);
                    ByteBuffer secA = view.secABuf;
                    int secAOff = view.secAOff;
                    if (directBuf)
                    {
                        ByteBuffer direct = ByteBuffer.allocateDirect(view.secALen).order(ByteOrder.BIG_ENDIAN);
                        ByteBuffer dup = secA.duplicate();
                        dup.position(secAOff).limit(secAOff + view.secALen);
                        direct.put(dup);
                        direct.flip();
                        secA = direct;
                        secAOff = 0;
                    }
                    V10StringLeafBlock.scanPathAutomaton(secA, secAOff, view.secALen, view.entryCount, view.flags,
                                                         (byte) 0, (byte) 1, table, scanState,
                                                         (termBuf, termLen, entryIdx) -> found.add(new String(termBuf, 2, termLen - 2, StandardCharsets.UTF_8)),
                                                         "pat.words");
                }
            }
            assertThat(found).isEqualTo(expected);
        }

        // Multi-page upper trie (1500 separators -> multiple 4 KiB pages & >256-node spendNodes checks).
        int multiBlocks = 1500;
        List<byte[]> multiSeps = new ArrayList<>(multiBlocks);
        long[] multiStarts = new long[multiBlocks];
        for (int i = 0; i < multiBlocks; i++)
        {
            multiSeps.add(i == 0 ? new byte[0] : pathKey(1, String.format("k_%04d_word_%04d", i, i)));
            multiStarts[i] = (long) i * 128L;
        }
        long multiBlocksEnd = (long) multiBlocks * 128L;
        ByteBuffersDataOutput multiTreeBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput multiTreeOut = new ByteBuffersIndexOutput(multiTreeBuf, "multi.tree", "multi.tree");
        long multiRoot = V10UpperTrie.write(multiTreeOut, multiSeps, multiStarts, multiBlocks);
        byte[] multiTreeBytes = multiTreeBuf.toArrayCopy();
        assertThat(multiTreeBytes.length).isGreaterThan(4096 * 3);

        ByteRunAutomaton wideDfa = new ByteRunAutomaton(Operations.determinize(new RegExp(".*").toAutomaton(), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT));
        V10UpperTrie.DfaLiveTable wideTable = V10UpperTrie.DfaLiveTable.forAutomaton(wideDfa);

        // Stop on the 2nd spendNodes check -> partial results emitted before stop and 0 page loads afterward.
        AtomicInteger multiLoads = new AtomicInteger();
        ArrayPageSource multiTreeSrc = new ArrayPageSource(multiTreeBytes, "multi.tree", 4096, multiLoads);
        AtomicInteger spendCalls = new AtomicInteger();
        AtomicInteger loadsAtStop = new AtomicInteger(-1);
        V10UpperTrie.BlockOffsetCollector multiCollector = new V10UpperTrie.BlockOffsetCollector();
        boolean stoppedMid = V10UpperTrie.collectAutomatonBlocks(multiTreeSrc.clone(), multiRoot, multiBlocksEnd, multiBlocks,
                                                                 1, null, wideTable, nodes -> {
                                                                     if (spendCalls.incrementAndGet() >= 2)
                                                                     {
                                                                         loadsAtStop.set(multiLoads.get());
                                                                         return false;
                                                                     }
                                                                     return true;
                                                                 }, multiCollector);
        assertThat(stoppedMid).isFalse();
        assertThat(spendCalls.get()).isEqualTo(2);
        assertThat(multiCollector.count).isGreaterThan(0).isLessThan(multiBlocks);
        assertThat(loadsAtStop.get()).isGreaterThan(0);
        assertThat(multiLoads.get()).isEqualTo(loadsAtStop.get());

        // Stop inside floorRel (deep 300-byte common prefix hits the 256-node spend check during floorRel).
        byte[] deepPfx = new byte[300];
        Arrays.fill(deepPfx, (byte) 'a');
        List<byte[]> deepSeps = new ArrayList<>(2);
        byte[] deep0 = new byte[2 + deepPfx.length + 1];
        deep0[1] = 1;
        System.arraycopy(deepPfx, 0, deep0, 2, deepPfx.length);
        deep0[deep0.length - 1] = 'b';
        byte[] deep1 = Arrays.copyOf(deep0, deep0.length);
        deep1[deep1.length - 1] = 'c';
        deepSeps.add(new byte[0]);
        deepSeps.add(deep0);
        deepSeps.add(deep1);
        long[] deepStarts = new long[]{ 0L, 128L, 256L };
        ByteBuffersDataOutput deepTreeBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput deepTreeOut = new ByteBuffersIndexOutput(deepTreeBuf, "deep.tree", "deep.tree");
        long deepRoot = V10UpperTrie.write(deepTreeOut, deepSeps, deepStarts, 3);
        AtomicInteger deepLoads = new AtomicInteger();
        AtomicInteger deepLoadsAtStop = new AtomicInteger(-1);
        ArrayPageSource deepTreeSrc = new ArrayPageSource(deepTreeBuf.toArrayCopy(), "deep.tree", 4096, deepLoads);
        V10UpperTrie.BlockOffsetCollector deepCollector = new V10UpperTrie.BlockOffsetCollector();
        boolean stoppedFloor = V10UpperTrie.collectAutomatonBlocks(deepTreeSrc.clone(), deepRoot, 512L, 3,
                                                                   1, deepPfx, wideTable, nodes -> {
                                                                       deepLoadsAtStop.set(deepLoads.get());
                                                                       return false;
                                                                   }, deepCollector);
        assertThat(stoppedFloor).isFalse();
        assertThat(deepCollector.count).isZero();
        assertThat(deepLoadsAtStop.get()).isGreaterThan(0);
        assertThat(deepLoads.get()).isEqualTo(deepLoadsAtStop.get());

        // Exceeding MAX_OFFSETS (4096) triggers fallbackSequential cleanly.
        int fallbackBlocks = 4150;
        List<byte[]> fbSeps = new ArrayList<>(fallbackBlocks);
        long[] fbStarts = new long[fallbackBlocks];
        for (int i = 0; i < fallbackBlocks; i++)
        {
            fbSeps.add(i == 0 ? new byte[0] : pathKey(1, String.format("fb_%05d", i)));
            fbStarts[i] = (long) i * 64L;
        }
        ByteBuffersDataOutput fbTreeBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput fbTreeOut = new ByteBuffersIndexOutput(fbTreeBuf, "fb.tree", "fb.tree");
        long fbRoot = V10UpperTrie.write(fbTreeOut, fbSeps, fbStarts, fallbackBlocks);
        ArrayPageSource fbTreeSrc = new ArrayPageSource(fbTreeBuf.toArrayCopy(), "fb.tree", 4096, new AtomicInteger());
        V10UpperTrie.BlockOffsetCollector fbCollector = new V10UpperTrie.BlockOffsetCollector();
        boolean fbCompleted = V10UpperTrie.collectAutomatonBlocks(fbTreeSrc.clone(), fbRoot, (long) fallbackBlocks * 64L, fallbackBlocks,
                                                                  1, null, wideTable, nodes -> true, fbCollector);
        assertThat(fbCompleted).isTrue();
        assertThat(fbCollector.fallbackSequential).isTrue();
        assertThat(fbCollector.count).isGreaterThan(0).isLessThan(fallbackBlocks);
        assertThat(fbCollector.startRel).isLessThanOrEqualTo(fbCollector.endRel);

        // Corrupt upper trie with reversed offsets (maxRel < minRel) throws CorruptIndexException.
        List<byte[]> revSeps = Arrays.asList(new byte[0], pathKey(1, "a"), pathKey(1, "az"));
        long[] revStarts = new long[]{ 0L, 512L, 128L };
        ByteBuffersDataOutput revTreeBuf = new ByteBuffersDataOutput();
        ByteBuffersIndexOutput revTreeOut = new ByteBuffersIndexOutput(revTreeBuf, "rev.tree", "rev.tree");
        long revRoot = V10UpperTrie.write(revTreeOut, revSeps, revStarts, 3);
        ArrayPageSource revTreeSrc = new ArrayPageSource(revTreeBuf.toArrayCopy(), "rev.tree", 4096, new AtomicInteger());
        assertThatThrownBy(() -> V10UpperTrie.collectAutomatonBlocks(revTreeSrc.clone(), revRoot, 1024L, 3,
                                                                     1, new byte[]{ 'a' }, wideTable, nodes -> true,
                                                                     new V10UpperTrie.BlockOffsetCollector()))
            .isInstanceOf(CorruptIndexException.class)
            .hasMessageContaining("Invalid upper trie block offsets");
    }

    private static List<Integer> drainOrdered(CloseableIterator<RowIdWithByteComparable> it)
    {
        List<Integer> out = new ArrayList<>();
        try (CloseableIterator<RowIdWithByteComparable> closeable = it)
        {
            while (closeable.hasNext())
                out.add(closeable.next().getSegmentRowId());
        }
        return out;
    }
}
