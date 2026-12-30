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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;

import org.agrona.collections.Int2IntHashMap;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.cache.ChunksInUse;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.filter.BM25Options;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.DocLengthsReader;
import org.apache.cassandra.index.sai.disk.v1.MetadataWriter;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadataBuilder;
import org.apache.cassandra.index.sai.disk.v1.kdtree.KDTreeIndexBuilder;
import org.apache.cassandra.index.sai.disk.v1.postings.LazyMergePostingList;
import org.apache.cassandra.index.sai.disk.v1.trie.DocLengthsWriter;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryWriter;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.BM25Utils;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithScore;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.MockSchema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.util.SmallFloat;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.apache.lucene.util.automaton.LevenshteinAutomata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for SAI format JA Pareto BM25 impacts, factor-8 multi-level skip trees, Block-Max WAND / Block-Max AND
 * scoring parity, lazy refills, and automaton and prefix ranges over analyzed terms.
 */
public class V10Bm25WandTest
{
    @Rule
    public final TemporaryFolder tempFolder = new TemporaryFolder();

    @BeforeClass
    public static void initClass()
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        StorageService.instance.setPartitionerUnsafe(Murmur3Partitioner.instance);
    }

    @After
    public void tearDown()
    {
        SAIUtil.resetCurrentVersion();
        if (ChunkCache.instance != null)
            ChunkCache.instance.clear();
    }

    @Test
    public void testParetoImpactsSoundnessAndCapping() throws IOException
    {
        // Verify SmallFloat norm encoding is exact on 0..8, idempotent on all 256 codes, and strictly monotonic floor
        for (int v = 0; v <= 8; v++)
            assertThat(V10Bm25Impacts.decodeNorm(V10Bm25Impacts.encodeNorm(v))).isEqualTo(v);
        for (int b = 0; b < 256; b++)
            assertThat(V10Bm25Impacts.encodeNorm(V10Bm25Impacts.decodeNorm((byte) b)) & 0xFF).isEqualTo(b);
        int prevNorm = -1;
        for (int v = 0; v <= 600_000; v++)
        {
            byte norm = V10Bm25Impacts.encodeNorm(v);
            int uNorm = norm & 0xFF;
            assertThat(uNorm).isGreaterThanOrEqualTo(prevNorm);
            prevNorm = uNorm;
            int decoded = V10Bm25Impacts.decodeNormUnsigned(uNorm);
            assertThat(decoded).isBetween(0, v);
        }
        for (int v : new int[]{ 1_000_000, 10_000_000, 100_000_000, Integer.MAX_VALUE })
        {
            int decoded = V10Bm25Impacts.decodeNormUnsigned(V10Bm25Impacts.encodeNorm(v) & 0xFF);
            assertThat(decoded).isBetween(0, v);
        }

        // Verify Pareto skyline dominance, capping (> MAX_PARETO_PAIRS), encode/decode, and minUnsignedNormForFreq
        Random rng = new Random(12345L);
        V10Bm25Impacts.ParetoBuilder pb = new V10Bm25Impacts.ParetoBuilder();
        DataOutputBuffer out = new DataOutputBuffer(128);
        int[] decFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
        byte[] decNorms = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];

        for (int trial = 0; trial < 200; trial++)
        {
            pb.reset();
            int n = 1 + rng.nextInt(150);
            int[] sampleFreqs = new int[n];
            int[] sampleLens = new int[n];
            for (int i = 0; i < n; i++)
            {
                sampleFreqs[i] = 1 + rng.nextInt(trial % 5 == 0 ? 500 : 25);
                sampleLens[i] = 1 + rng.nextInt(20_000);
                pb.add(sampleFreqs[i], V10Bm25Impacts.encodeNorm(sampleLens[i]));
            }
            out.clear();
            pb.writeTo(out);
            ByteBuffer buf = ByteBuffer.wrap(out.getData(), 0, out.getLength());
            int count = V10Bm25Impacts.readFromBuffer(buf, 0, out.getLength(), decFreqs, decNorms, "test");
            assertThat(V10Bm25Impacts.skipInBuffer(buf, 0, out.getLength(), "test")).isEqualTo(out.getLength());
            assertThat(count).isBetween(1, V10Bm25Impacts.MAX_PARETO_PAIRS);
            for (int i = 1; i < count; i++)
            {
                assertThat(decFreqs[i]).isGreaterThan(decFreqs[i - 1]);
                assertThat(decNorms[i] & 0xFF).isGreaterThan(decNorms[i - 1] & 0xFF);
            }

            for (int i = 0; i < n; i++)
            {
                int f = sampleFreqs[i];
                int uNorm = V10Bm25Impacts.encodeNorm(sampleLens[i]) & 0xFF;
                boolean dominated = false;
                for (int p = 0; p < count; p++)
                {
                    if (decFreqs[p] >= f && (decNorms[p] & 0xFF) <= uNorm)
                    {
                        dominated = true;
                        break;
                    }
                }
                assertThat(dominated).as("Sample (%d, %d) must be dominated by Pareto skyline", f, uNorm).isTrue();
                int minNormBound = V10Bm25Impacts.minUnsignedNormForFreq(decFreqs, decNorms, count, f);
                assertThat(minNormBound).isLessThanOrEqualTo(uNorm);
                double actualScore = BM25Utils.termScore(f, V10Bm25Impacts.decodeNormUnsigned(uNorm), 150.0, 2.5);
                double boundScore = BM25Utils.termScore(f, V10Bm25Impacts.decodeNormUnsigned(minNormBound), 150.0, 2.5);
                assertThat(actualScore).isLessThanOrEqualTo(boundScore);
            }
        }
    }

    @Test
    public void testDocLengthsOneByteOnJAAndFourBytesOnGA() throws IOException
    {
        IndexContext ctx = createAnalyzedContext("dl_size_idx");
        Int2IntHashMap lengths = new Int2IntHashMap(Integer.MIN_VALUE);
        int[] samples = new int[]{ 0, 1, 2, 3, 4, 5, 6, 7, 8, 25, 73, 199, 1_234, 12_345, 50_000 };
        int maxRow = 500;
        for (int i = 0; i < samples.length; i++)
            lengths.put(i * 3, samples[i]);
        lengths.put(maxRow, 33_333);

        long gaLength;
        long jaLength;
        byte[] jaFromMapBytes;

        // Pre-JA (Version.GA) writes exact 4-byte ints
        SAIUtil.setCurrentVersion(Version.GA);
        Descriptor gaDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(10));
        IndexComponents.ForWrite gaComps = IndexDescriptor.empty(gaDesc, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        SegmentMetadata.ComponentMetadata gaMeta;
        try (DocLengthsWriter writer = new DocLengthsWriter(gaComps))
        {
            long start = writer.getStartOffset();
            assertThatThrownBy(() -> writer.writeEncodedDocLengths(new byte[1], 1)).isInstanceOf(IllegalStateException.class);
            writer.writeDocLengths(lengths);
            gaLength = writer.getFilePointer() - start;
            SegmentMetadata.ComponentMetadataMap map = new SegmentMetadata.ComponentMetadataMap();
            map.put(IndexComponentType.DOC_LENGTHS, -1L, start, gaLength);
            gaMeta = map.get(IndexComponentType.DOC_LENGTHS);
        }
        try (FileHandle fh = gaComps.get(IndexComponentType.DOC_LENGTHS).createFileHandle();
             DocLengthsReader reader = new DocLengthsReader(fh, gaMeta, Version.GA))
        {
            for (int i = 0; i < samples.length; i++)
                assertThat(reader.get(i * 3)).isEqualTo(samples[i]);
            assertThat(reader.get(1)).isEqualTo(0);
            assertThat(reader.get(maxRow)).isEqualTo(33_333);
            assertThat(reader.get(maxRow + 1)).isEqualTo(0);
            assertThat(reader.get(maxRow + 50)).isEqualTo(0);
        }

        // Format JA writes 1-byte SmallFloat norms (4x smaller payload than GA)
        SAIUtil.setCurrentVersion(Version.JA);
        Descriptor jaDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(11));
        IndexComponents.ForWrite jaComps = IndexDescriptor.empty(jaDesc, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        SegmentMetadata.ComponentMetadata jaMeta;
        try (DocLengthsWriter writer = new DocLengthsWriter(jaComps))
        {
            long start = writer.getStartOffset();
            writer.writeDocLengths(lengths);
            jaLength = writer.getFilePointer() - start;
            SegmentMetadata.ComponentMetadataMap map = new SegmentMetadata.ComponentMetadataMap();
            map.put(IndexComponentType.DOC_LENGTHS, -1L, start, jaLength);
            jaMeta = map.get(IndexComponentType.DOC_LENGTHS);
        }
        jaFromMapBytes = Files.readAllBytes(jaComps.get(IndexComponentType.DOC_LENGTHS).file().toPath());

        int framingBytes = SAICodecUtils.headerSize() + CodecUtil.footerLength();
        assertThat(gaLength - framingBytes).isEqualTo((long) (maxRow + 1) * Integer.BYTES);
        assertThat(jaLength - framingBytes).isEqualTo(maxRow + 1L);
        assertThat((jaLength - framingBytes) * 4L).isEqualTo(gaLength - framingBytes);

        try (FileHandle fh = jaComps.get(IndexComponentType.DOC_LENGTHS).createFileHandle();
             DocLengthsReader reader = new DocLengthsReader(fh, jaMeta, Version.JA))
        {
            for (int i = 0; i < samples.length; i++)
            {
                int expected = samples[i] == 0 ? 0 : SmallFloat.byte4ToInt(SmallFloat.intToByte4(samples[i]));
                assertThat(reader.get(i * 3)).isEqualTo(expected);
            }
            assertThat(reader.get(1)).isEqualTo(0);
            assertThat(reader.get(maxRow)).isEqualTo(SmallFloat.byte4ToInt(SmallFloat.intToByte4(33_333)));
            assertThat(reader.get(maxRow + 1)).isEqualTo(0);
            assertThat(reader.get(maxRow + 50)).isEqualTo(0);
        }

        // Pre-encoded byte[] writeEncodedDocLengths produces byte-for-byte identical output
        byte[] encoded = V10PostingsWriter.tryEncodeDenseDocLengths(lengths);
        assertThat(encoded).isNotNull();
        Descriptor jaEncDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(12));
        IndexComponents.ForWrite jaEncComps = IndexDescriptor.empty(jaEncDesc, SAITester.EMPTY_COMPARATOR).newPerIndexComponentsForWrite(ctx);
        try (DocLengthsWriter writer = new DocLengthsWriter(jaEncComps))
        {
            writer.writeEncodedDocLengths(encoded, encoded.length);
        }
        assertThat(Files.readAllBytes(jaEncComps.get(IndexComponentType.DOC_LENGTHS).file().toPath())).isEqualTo(jaFromMapBytes);
    }

    @Test
    public void testImpactDirectoryRoundtripMultiLevelAndCorruption() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        IndexContext ctx = SAITester.createIndexContext("impacts_idx", UTF8Type.instance);
        Descriptor sstableDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexDescriptor desc = IndexDescriptor.empty(sstableDesc, SAITester.EMPTY_COMPARATOR);
        IndexComponents.ForWrite writeComps = desc.newPerIndexComponentsForWrite(ctx);

        int nSmall = 5 * 128 + 17;  // 6 blocks, Level 0 only
        int nLarge = 74 * 128 + 53; // 75 blocks, L0 + L1 (10 nodes) + L2 (2 nodes) + L3 (1 node)
        int[] smallRows = new int[nSmall];
        int[] smallFreqs = new int[nSmall];
        int[] largeRows = new int[nLarge];
        int[] largeFreqs = new int[nLarge];
        Int2IntHashMap docLengths = new Int2IntHashMap(Integer.MIN_VALUE);
        Random rng = new Random(99L);

        int r = 0;
        for (int i = 0; i < nSmall; i++)
        {
            r += 1 + rng.nextInt(3);
            smallRows[i] = r;
            smallFreqs[i] = 1 + rng.nextInt(40);
            docLengths.put(r, 1 + rng.nextInt(500));
        }
        r = 0;
        for (int i = 0; i < nLarge; i++)
        {
            r += 1 + rng.nextInt(5);
            largeRows[i] = r;
            largeFreqs[i] = (i % 257 == 0) ? (50 + rng.nextInt(200)) : (1 + rng.nextInt(5));
            docLengths.put(r, (i % 199 == 0) ? (1 + rng.nextInt(4)) : (30 + rng.nextInt(5000)));
        }

        long smallStart, smallFooter, largeStart, largeFooter;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs.version(), true))
        {
            writer.setDocLengths(docLengths);
            assertThat(writer.write(smallRows, smallFreqs, nSmall)).isTrue();
            smallStart = writer.lastBlocksStart();
            smallFooter = writer.lastFooterOffset();

            assertThat(writer.write(largeRows, largeFreqs, nLarge)).isTrue();
            largeStart = writer.lastBlocksStart();
            largeFooter = writer.lastFooterOffset();
            writer.complete();
            outputs.finish();
        }
        File postFile = writeComps.get(IndexComponentType.POSTING_LISTS).file();
        File crcFile = writeComps.get(IndexComponentType.PAGE_CHECKSUMS).file();

        for (boolean mmapped : new boolean[]{ true, false })
        {
            if (!mmapped && ChunkCache.instance != null)
                ChunkCache.instance.clear();
            try (FileHandle fh = openChecked(postFile, crcFile, 0L, mmapped, 4096))
            {
                try (V10PostingList pl = V10PostingList.openExternal(fh, smallStart, smallFooter, nSmall, true, true, null))
                {
                    assertThat(pl.hasBlockImpacts()).isTrue();
                    assertThat(pl.coarseLevelCount()).isEqualTo(0);
                    verifyParetoSoundness(pl, smallRows, smallFreqs, docLengths);
                }
                try (V10PostingList pl = V10PostingList.openExternal(fh, largeStart, largeFooter, nLarge, true, true, null))
                {
                    assertThat(pl.hasBlockImpacts()).isTrue();
                    assertThat(pl.coarseLevelCount()).isEqualTo(3);
                    verifyParetoSoundness(pl, largeRows, largeFreqs, docLengths);

                    for (int idx : new int[]{ 0, 127, 128, 1023, 1024, 8192, nLarge - 1 })
                        assertThat(pl.findBlock(0, largeRows[idx])).isEqualTo(idx / 128);
                    assertThat(pl.findBlock(0, largeRows[nLarge - 1] + 1)).isEqualTo(pl.blockCount());

                    pl.reset();
                    for (int i = 0; i < nLarge; i++)
                    {
                        assertThat(pl.nextPosting()).isEqualTo(largeRows[i]);
                        assertThat(pl.frequency()).isEqualTo(largeFreqs[i]);
                    }
                    assertThat(pl.nextPosting()).isEqualTo(PostingList.END_OF_STREAM);
                }
            }
            if (!mmapped)
                ChunksInUse.assertNone();
        }

        // Corrupt flags: multi-level bit on 6-block list (below MIN_BLOCKS_FOR_MULTI_LEVEL)
        byte[] raw = Files.readAllBytes(postFile.toPath());
        raw[(int) smallFooter] = (byte) (V10PostingsWriter.DIR_FLAG_HAS_IMPACTS | V10PostingsWriter.DIR_FLAG_HAS_MULTI_LEVEL);
        Path corruptPath = tempFolder.newFile("corrupt_flags.db").toPath();
        Files.write(corruptPath, raw);
        try (FileHandle fh = new FileHandle.Builder(new File(corruptPath)).order(ByteOrder.BIG_ENDIAN).mmapped(true).complete();
             V10PostingList pl = V10PostingList.openExternal(fh, smallStart, smallFooter, nSmall, true, true, null))
        {
            assertThatThrownBy(pl::hasBlockImpacts).isInstanceOf(CorruptIndexException.class);
        }

        // Corrupt flags: unknown bit
        raw[(int) smallFooter] = (byte) (V10PostingsWriter.DIR_FLAG_HAS_IMPACTS | 1 << 4);
        Path unknownFlagPath = tempFolder.newFile("unknown_flag.db").toPath();
        Files.write(unknownFlagPath, raw);
        try (FileHandle fh = new FileHandle.Builder(new File(unknownFlagPath)).order(ByteOrder.BIG_ENDIAN).mmapped(true).complete();
             V10PostingList pl = V10PostingList.openExternal(fh, smallStart, smallFooter, nSmall, true, true, null))
        {
            assertThatThrownBy(pl::hasBlockImpacts).isInstanceOf(CorruptIndexException.class);
        }
    }

    @Test
    public void testDisjunctiveBlockSkippingAndRefill() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 4096;
        String[] vocab = { "alpha", "beta", "gamma", "rare" };
        int[] query = { 0, 1, 2, 3 };
        int[] lengths = new int[numDocs];
        List<Integer>[] rows = newLists(vocab.length);
        List<Integer>[] frequencies = newLists(vocab.length);
        Random random = new Random(8123L);
        for (int row = 0; row < numDocs; row++)
        {
            lengths[row] = row < 32 ? 12 : 80 + random.nextInt(120);
            for (int term : query)
            {
                if (term == 3 ? row % 601 != 0 : row >= 32 && random.nextInt(4) <= term)
                    continue;
                rows[term].add(row);
                frequencies[term].add(row < 32 ? 3 : 1 + random.nextInt(2));
            }
        }
        long total = Arrays.stream(lengths).asLongStream().sum();
        withSearcher(vocab, rows, frequencies, lengths, CompressionParams.lz4(4096), (ctx, searcher) -> {
            for (int minimum = 1; minimum <= 3; minimum++)
            {
                BM25Options options = BM25Options.fromMap(Map.of("minimum_should_match", Integer.toString(minimum)));
                Orderer orderer = buildOrderer(ctx, vocab, query, rows, numDocs, total, options);
                List<ScoredRow> expected = computeExactOracle(query, rows, frequencies, lengths, numDocs, total, minimum);
                V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
                try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), 7, stats))
                {
                    assertScores(iter, expected.subList(0, 7));
                    assertThat(stats.blocksSkipped()).isPositive();
                    assertScores(iter, expected.subList(7, expected.size()));
                    assertThat(iter.hasNext()).isFalse();
                }
                assertFilteredScores(searcher, orderer, expected, numDocs);
            }
        });
    }

    @Test
    public void testDisjunctiveMissingTermsAndSuperblockSkipping() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 8192;
        String[] vocab = { "alpha", "beta", "missing", "absent" };
        int[] lengths = new int[numDocs];
        List<Integer>[] rows = newLists(vocab.length);
        List<Integer>[] frequencies = newLists(vocab.length);
        for (int row = 0; row < numDocs; row++)
        {
            lengths[row] = row < 64 ? 8 : 200 + row % 50;
            for (int term = 0; term < 2; term++)
            {
                if (term == 1 && row >= 64 && row % 2 != 0)
                    continue;
                rows[term].add(row);
                frequencies[term].add(row < 64 ? 4 : 1);
            }
        }
        long total = Arrays.stream(lengths).asLongStream().sum();
        // the segment has postings for the first two terms only
        withSearcher(Arrays.copyOf(vocab, 2), rows, frequencies, lengths, null, (ctx, searcher) -> {
            for (int[] query : new int[][]{ { 0, 1 }, { 0, 1, 2 }, { 2, 0, 3 }, { 2, 3 } })
            {
                for (int minimum = 1; minimum <= query.length; minimum++)
                {
                    BM25Options options = BM25Options.fromMap(Map.of("minimum_should_match", Integer.toString(minimum)));
                    Orderer orderer = buildOrderer(ctx, vocab, query, rows, numDocs, total, options);
                    List<ScoredRow> expected = computeExactOracle(query, rows, frequencies, lengths, numDocs, total, minimum);
                    V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
                    try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), 7, stats))
                    {
                        assertScores(iter, expected.subList(0, Math.min(7, expected.size())));
                        if (minimum == 1 && !expected.isEmpty())
                            assertThat(stats.superblocksSkipped).isPositive();
                        assertScores(iter, expected.subList(Math.min(7, expected.size()), expected.size()));
                        assertThat(iter.hasNext()).isFalse();
                    }
                }
            }
        });
    }

    @Test
    public void testZipfianDisjunctionMaxScoreParityAndSkipping() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 16_384;
        String[] vocab = {
            "stop0", "stop1", "stop2", "stop3", "stop4",
            "med0", "med1", "med2", "med3",
            "rare0", "rare1", "rare_inline", "rare_single"
        };
        int[] stopProbs = { 700, 620, 560, 510, 460 };
        int[] medProbs = { 180, 120, 80, 50 };
        int[] lengths = new int[numDocs];
        List<Integer>[] rows = newLists(vocab.length);
        List<Integer>[] frequencies = newLists(vocab.length);
        Random random = new Random(20261229L);

        // Place moderate matches early, rising matches mid-segment, and the highest-scoring rows at the end
        // to exercise threshold growth, repartitioning, and superblock-cache invalidation.
        for (int row = 0; row < numDocs; row++)
        {
            boolean earlyStrong = row < 20;
            boolean midStrong = row % 2048 == 17;
            boolean lateElite = row >= numDocs - 20;
            boolean boosted = earlyStrong || midStrong || lateElite;
            int len;
            if (lateElite)
                len = 8 + (row % 7);
            else if (midStrong)
                len = 20 + (row / 2048);
            else if (earlyStrong)
                len = 40 + random.nextInt(15);
            else if (row % 199 == 0)
                len = 1_500 + random.nextInt(2_500);
            else
                len = 70 + random.nextInt(220);
            lengths[row] = len;

            for (int t = 0; t < stopProbs.length; t++)
            {
                if (boosted || random.nextInt(1000) < stopProbs[t])
                {
                    rows[t].add(row);
                    int tf = lateElite ? 4 : (boosted ? 2 : (random.nextInt(16) == 0 ? 2 : 1));
                    frequencies[t].add(tf);
                }
            }
            for (int m = 0; m < medProbs.length; m++)
            {
                int t = stopProbs.length + m;
                if (boosted || random.nextInt(1000) < medProbs[m])
                {
                    rows[t].add(row);
                    int tf = lateElite ? 4 : (boosted ? 2 : 1);
                    frequencies[t].add(tf);
                }
            }
            if (boosted || row % 41 == 3)
            {
                rows[9].add(row);
                frequencies[9].add(lateElite ? 4 : (boosted ? 2 : 1));
            }
            if (boosted || row % 103 == 5)
            {
                rows[10].add(row);
                frequencies[10].add(lateElite ? 4 : (boosted ? 2 : 1));
            }
            if (boosted || row % 613 == 11)
            {
                rows[11].add(row);
                frequencies[11].add(lateElite ? 3 : (boosted ? 2 : 1));
            }
            if (row == 12_345)
            {
                rows[12].add(row);
                frequencies[12].add(4);
            }
        }

        long total = Arrays.stream(lengths).asLongStream().sum();
        int[] query12 = { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11 };
        int[] query13 = { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };

        IntPredicate inFilter = row -> row % 100 == 7 || row == 12_345
                                       || (row < 20 && row % 2 == 0)
                                       || (row >= numDocs - 20 && row % 2 == 0);
        List<PrimaryKey> onePercentKeys = new ArrayList<>();
        for (int row = 0; row < numDocs; row++)
        {
            if (inFilter.test(row))
                onePercentKeys.add(KDTreeIndexBuilder.TEST_PRIMARY_KEY_MAP.primaryKeyFromRowId(row));
        }

        withSearcher(vocab, rows, frequencies, lengths, CompressionParams.lz4(4096), (ctx, searcher) -> {
            for (int[] query : new int[][]{ query12, query13 })
            {
                for (int minimum = 1; minimum <= 3; minimum++)
                {
                    BM25Options options = BM25Options.fromMap(Map.of("minimum_should_match", Integer.toString(minimum)));
                    Orderer orderer = buildOrderer(ctx, vocab, query, rows, numDocs, total, options);
                    List<ScoredRow> expected = computeExactOracle(query, rows, frequencies, lengths, numDocs, total, minimum);
                    assertThat(expected.size()).isGreaterThan(100);
                    assertThat(expected.get(0).rowId).isGreaterThanOrEqualTo(numDocs - 20);

                    V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
                    try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), 10, stats))
                    {
                        assertScores(iter, expected.subList(0, 10));
                        assertThat(stats.passes).isEqualTo(1);
                        assertThat(stats.totalBlocks).isGreaterThan(400L);
                        assertThat(stats.blocksDecoded)
                            .as("MaxScore should skip most stopword blocks (minimum=%d, decoded=%d, total=%d)",
                                minimum, stats.blocksDecoded, stats.totalBlocks)
                            .isLessThan(stats.totalBlocks / 4);
                        assertThat(stats.docLenReads)
                            .as("MaxScore should avoid docLen reads on non-competitive rows (minimum=%d, docLenReads=%d)",
                                minimum, stats.docLenReads)
                            .isLessThan(numDocs / 8);

                        // Refill past top-10 and verify exact parity across all remaining rows.
                        assertScores(iter, expected.subList(10, expected.size()));
                        assertThat(iter.hasNext()).isFalse();
                        assertThat(stats.passes).isGreaterThan(1);
                    }

                    // Verify sparse 1% filter parity and block skipping.
                    List<ScoredRow> filteredExpected = new ArrayList<>();
                    for (ScoredRow sr : expected)
                    {
                        if (inFilter.test(sr.rowId))
                            filteredExpected.add(sr);
                    }
                    V10Bm25Scorer.Stats filterStats = new V10Bm25Scorer.Stats();
                    try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), 10, onePercentKeys, filterStats))
                    {
                        int top = Math.min(10, filteredExpected.size());
                        assertScores(iter, filteredExpected.subList(0, top));
                        assertThat(filterStats.blocksDecoded)
                            .as("Filtered MaxScore should skip most blocks (minimum=%d, decoded=%d, total=%d)",
                                minimum, filterStats.blocksDecoded, filterStats.totalBlocks)
                            .isLessThan(filterStats.totalBlocks / 4);
                        assertScores(iter, filteredExpected.subList(top, filteredExpected.size()));
                        assertThat(iter.hasNext()).isFalse();
                        assertThat(filterStats.docLenReads).isLessThanOrEqualTo((long) filteredExpected.size() * filterStats.passes);
                    }

                    // Also verify exact parity when limit exceeds the high-scoring filtered subset.
                    try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), 20, onePercentKeys, null))
                    {
                        assertScores(iter, filteredExpected);
                        assertThat(iter.hasNext()).isFalse();
                    }
                }
            }
        });
    }

    @Test
    public void testDisjunctiveCancellationDuringRefill() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 8192;
        String[] vocab = { "alpha", "beta" };
        int[] query = { 0, 1 };
        int[] lengths = new int[numDocs];
        List<Integer>[] rows = newLists(vocab.length);
        List<Integer>[] frequencies = newLists(vocab.length);
        for (int row = 0; row < numDocs; row++)
        {
            lengths[row] = row < 16 ? 10 : 120 + (row % 30);
            rows[0].add(row);
            frequencies[0].add(row < 16 ? 3 : 1);
            rows[1].add(row);
            frequencies[1].add(row < 16 ? 3 : 1);
        }
        long total = Arrays.stream(lengths).asLongStream().sum();
        List<PrimaryKey> sparseKeys = new ArrayList<>();
        for (int row = 0; row < numDocs; row++)
        {
            if (row < 10 || row % 128 == 5)
                sparseKeys.add(KDTreeIndexBuilder.TEST_PRIMARY_KEY_MAP.primaryKeyFromRowId(row));
        }

        withSearcher(vocab, rows, frequencies, lengths, null, (ctx, searcher) -> {
            BM25Options options = BM25Options.fromMap(Map.of("operator", "OR"));
            Orderer orderer = buildOrderer(ctx, vocab, query, rows, numDocs, total, options);

            for (List<PrimaryKey> filterKeys : Arrays.asList(null, sparseKeys))
            {
                AtomicBoolean armed = new AtomicBoolean(false);
                AtomicInteger checkpointsAfterArm = new AtomicInteger(0);
                QueryContext abortingContext = new QueryContext()
                {
                    @Override
                    public void checkpoint()
                    {
                        if (armed.get() && checkpointsAfterArm.incrementAndGet() >= 3)
                            throw new AbortedOperationException();
                    }
                };
                V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
                try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, abortingContext, 5, filterKeys, stats))
                {
                    for (int i = 0; i < 5; i++)
                    {
                        assertThat(iter.hasNext()).isTrue();
                        iter.next();
                    }
                    long decodedAfterPass1 = stats.blocksDecoded;
                    armed.set(true);
                    assertThatThrownBy(iter::hasNext).isInstanceOf(AbortedOperationException.class);
                    assertThat(checkpointsAfterArm.get()).isEqualTo(3);
                    assertThat(stats.blocksDecoded - decodedAfterPass1).isLessThan(16L);
                }
            }
        });
    }

    @Test
    public void testScorerExactParityBlockSkippingAndFullDrainRefill() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 12_000;
        Random rng = new Random(20261227L);

        String[] vocab = new String[]{ "alpha", "beta", "gamma", "delta", "epsilon", "rare_inline" };
        int[] docLens = new int[numDocs];
        List<Integer>[] termRows = newLists(vocab.length);
        List<Integer>[] termFreqs = newLists(vocab.length);

        for (int row = 0; row < numDocs; row++)
        {
            int len;
            int bucket = rng.nextInt(1000);
            if (bucket < 2 && (row % 2048 < 128))
                len = 2 + rng.nextInt(4);          // rare short docs clustered away from most superblocks
            else if (bucket < 950)
                len = 60 + rng.nextInt(200);       // typical doc
            else
                len = 2_000 + rng.nextInt(8_000);  // very long 2,000..10,000 word doc
            docLens[row] = len;

            // alpha: ~65% df (~7,800 rows -> 61 blocks, L0+L1+L2); cluster 20 outliers in first 256 rows and sparse thereafter
            if (rng.nextInt(100) < 65)
            {
                int tf = (row < 256 && row % 12 == 0) || (row % 3072 == 7) ? (15 + rng.nextInt(40)) : 1;
                termRows[0].add(row);
                termFreqs[0].add(Math.min(tf, len));
            }
            // beta: ~55% df (~6,600 rows -> 52 blocks)
            if (rng.nextInt(100) < 55)
            {
                int tf = (row < 256 && row % 12 == 0) || (row % 2560 == 13) ? (10 + rng.nextInt(30)) : 1;
                termRows[1].add(row);
                termFreqs[1].add(Math.min(tf, len));
            }
            // gamma: ~40% df
            if (rng.nextInt(100) < 40)
            {
                int tf = (row % 1024 == 5) ? (6 + rng.nextInt(20)) : 1;
                termRows[2].add(row);
                termFreqs[2].add(Math.min(tf, len));
            }
            // delta: ~30% df
            if (rng.nextInt(100) < 30)
            {
                int tf = (row % 768 == 3) ? (5 + rng.nextInt(15)) : 1;
                termRows[3].add(row);
                termFreqs[3].add(Math.min(tf, len));
            }
            // epsilon: ~25% df
            if (rng.nextInt(100) < 25)
            {
                int tf = (row % 512 == 1) ? (4 + rng.nextInt(12)) : 1;
                termRows[4].add(row);
                termFreqs[4].add(Math.min(tf, len));
            }
            // rare_inline: ~120 rows (inline posting list mixed with external lists)
            if (row % 100 == 0)
            {
                int tf = (row % 500 == 0) ? 5 : 1;
                termRows[5].add(row);
                termFreqs[5].add(Math.min(tf, len));
            }
        }

        long totalTerms = Arrays.stream(docLens).asLongStream().sum();
        for (CompressionParams compression : new CompressionParams[]{ null, CompressionParams.lz4(4096) })
        {
            withSearcher(vocab, termRows, termFreqs, docLens, compression, (ctx, searcher) -> {
                int[][] queries = new int[][]
                {
                    { 0 },
                    { 0, 1 },
                    { 0, 2 },
                    { 0, 1, 2 },
                    { 0, 1, 2, 3, 4 },
                    { 0, 5 }
                };

                for (int[] qTerms : queries)
                {
                    List<ScoredRow> expected = computeExactOracle(qTerms, termRows, termFreqs, docLens, numDocs, totalTerms);
                    assertThat(expected).isNotEmpty();

                    Orderer filteredOrderer = buildOrderer(ctx, vocab, qTerms, termRows, numDocs, totalTerms);
                    assertFilteredScores(searcher, filteredOrderer, expected, numDocs);

                    for (int limit : new int[]{ 1, 5, 10, 50 })
                    {
                        Orderer orderer = buildOrderer(ctx, vocab, qTerms, termRows, numDocs, totalTerms);
                        V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
                        QueryContext qc = new QueryContext();
                        try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, qc, limit, stats))
                        {
                            int checkTop = Math.min(limit, expected.size());
                            for (int i = 0; i < checkTop; i++)
                            {
                                assertThat(iter.hasNext()).as("Missing top-%d row %d", limit, i).isTrue();
                                PrimaryKeyWithScore pks = (PrimaryKeyWithScore) iter.next();
                                long actualRow = pks.primaryKey().token().getLongValue();
                                ScoredRow exp = expected.get(i);
                                assertThat(pks.indexScore).isEqualTo(exp.score);
                                assertThat(actualRow).isEqualTo(exp.rowId);
                            }

                            if (qTerms.length == 1 && limit <= 10)
                            {
                                assertThat(stats.blocksSkipped()).as("Expected single-term block skips").isGreaterThan(15L);
                                assertThat(stats.superblocksSkipped).as("Expected single-term superblock skips").isGreaterThan(0L);
                                assertThat(stats.docLenReadsAvoided).as("Expected docLen reads avoided").isGreaterThan(0L);
                                assertThat(stats.passes).isEqualTo(1);
                            }
                            else if (qTerms.length == 2 && qTerms[1] == 1 && limit <= 10)
                            {
                                assertThat(stats.blocksSkipped()).as("Expected 2-term block skips").isGreaterThan(5L);
                                assertThat(stats.passes).isEqualTo(1);
                            }

                            if (limit == 10)
                            {
                                for (int i = checkTop; i < expected.size(); i++)
                                {
                                    assertThat(iter.hasNext()).as("Missing refilled row %d of %d", i, expected.size()).isTrue();
                                    PrimaryKeyWithScore pks = (PrimaryKeyWithScore) iter.next();
                                    long actualRow = pks.primaryKey().token().getLongValue();
                                    ScoredRow exp = expected.get(i);
                                    assertThat(pks.indexScore).isEqualTo(exp.score);
                                    assertThat(actualRow).isEqualTo(exp.rowId);
                                }
                                assertThat(iter.hasNext()).isFalse();
                                if (expected.size() > limit)
                                    assertThat(stats.passes).isGreaterThan(1);
                            }
                        }
                    }
                }
            });
        }
    }

    private static void assertFilteredScores(V10LiteralIndexSearcher searcher, Orderer orderer, List<ScoredRow> expected, int numDocs) throws IOException
    {
        List<PrimaryKey> keys = new ArrayList<>();
        for (int row = 0; row < numDocs; row++)
            if (row % 1000 < 40)
                keys.add(KDTreeIndexBuilder.TEST_PRIMARY_KEY_MAP.primaryKeyFromRowId(row));

        V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
        try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), 3, keys, stats))
        {
            int matches = 0;
            for (ScoredRow row : expected)
            {
                if (row.rowId % 1000 >= 40)
                    continue;
                PrimaryKeyWithScore actual = (PrimaryKeyWithScore) iter.next();
                assertThat(actual.primaryKey().token().getLongValue()).isEqualTo(row.rowId);
                assertThat(actual.indexScore).isEqualTo(row.score);
                matches++;
            }
            assertThat(iter.hasNext()).isFalse();
            assertThat(stats.docLenReads).isLessThanOrEqualTo((long) matches * stats.passes);
            assertThat(stats.blocksSkipped()).isPositive();
        }
    }

    @Test
    public void testFourAndFiveTermExactParityWithImpactBypass() throws Exception
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 12_000;
        String[] vocab = new String[]{ "t0", "t1", "t2", "t3", "t4", "t5" };
        Random rng = new Random(20261227L);
        int[] docLens = new int[numDocs];
        List<Integer>[] termRows = newLists(vocab.length);
        List<Integer>[] termFreqs = newLists(vocab.length);
        for (int r = 0; r < numDocs; r++)
        {
            int len = 10 + rng.nextInt(400);
            docLens[r] = len;
            boolean joint = (r % 13 == 0);
            for (int t = 0; t < vocab.length; t++)
            {
                boolean hit = joint || rng.nextDouble() < (t < 3 ? 0.55 : 0.35);
                if (hit)
                {
                    termRows[t].add(r);
                    termFreqs[t].add(1 + (rng.nextInt(10) == 0 ? 1 + rng.nextInt(6) : 0));
                }
            }
        }

        long totalTerms = Arrays.stream(docLens).asLongStream().sum();
        int[][] queries = new int[][]{ { 0, 1, 2, 3 }, { 0, 1, 2, 3, 4 }, { 1, 2, 3, 4, 5 } };
        withSearcher(vocab, termRows, termFreqs, docLens, null, (ctx, searcher) -> {
            for (int[] qTerms : queries)
            {
                List<ScoredRow> expected = computeExactOracle(qTerms, termRows, termFreqs, docLens, numDocs, totalTerms);
                assertThat(expected.size()).isGreaterThan(50);

                for (int limit : new int[]{ 1, 5, 10, 50 })
                {
                    Orderer orderer = buildOrderer(ctx, vocab, qTerms, termRows, numDocs, totalTerms);
                    V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
                    try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), limit, stats))
                    {
                        int checkTop = Math.min(limit, expected.size());
                        for (int i = 0; i < checkTop; i++)
                        {
                            assertThat(iter.hasNext()).isTrue();
                            PrimaryKeyWithScore pks = (PrimaryKeyWithScore) iter.next();
                            ScoredRow exp = expected.get(i);
                            assertThat(pks.indexScore).isEqualTo(exp.score);
                            assertThat((int) pks.primaryKey().token().getLongValue()).isEqualTo(exp.rowId);
                        }
                        assertThat(stats.impactsDecoded).isZero();
                        assertThat(stats.superblocksSkipped).isZero();
                        assertThat(stats.docLenReadsAvoided).isZero();

                        if (limit == 10)
                        {
                            for (int i = checkTop; i < expected.size(); i++)
                            {
                                assertThat(iter.hasNext()).isTrue();
                                PrimaryKeyWithScore pks = (PrimaryKeyWithScore) iter.next();
                                ScoredRow exp = expected.get(i);
                                assertThat(pks.indexScore).isEqualTo(exp.score);
                                assertThat((int) pks.primaryKey().token().getLongValue()).isEqualTo(exp.rowId);
                            }
                            assertThat(iter.hasNext()).isFalse();
                        }
                    }
                }
            }
        });
    }

    /**
     * Impacts that skip few of the first blocks aren't decoded for the others, also if the last of the first ones is
     * skipped.
     */
    @Test
    public void testImpactsThatSkipFewBlocksAreBypassed() throws Exception
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int blocks = 64;
        int skippedBlock = 15;
        int numDocs = blocks * 128;
        String[] vocab = new String[]{ "t0", "t1", "t2" };
        int[] docLens = new int[numDocs];
        List<Integer>[] termRows = newLists(vocab.length);
        List<Integer>[] termFreqs = newLists(vocab.length);
        for (int row = 0; row < numDocs; row++)
        {
            boolean isSkipped = row / 128 == skippedBlock;
            docLens[row] = isSkipped ? 5000 : 200;
            for (int t = 0; t < vocab.length; t++)
            {
                termRows[t].add(row);
                // each term has a high frequency in another document of the block, so no document reaches the block's bound
                termFreqs[t].add(!isSkipped && row % 128 == t ? 50 : 1);
            }
        }

        int[] qTerms = { 0, 1, 2 };
        withSearcher(vocab, termRows, termFreqs, docLens, null, (ctx, searcher) -> {
            long totalTerms = Arrays.stream(docLens).asLongStream().sum();
            List<ScoredRow> expected = computeExactOracle(qTerms, termRows, termFreqs, docLens, numDocs, totalTerms);
            Orderer orderer = buildOrderer(ctx, vocab, qTerms, termRows, numDocs, totalTerms);
            V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
            try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), 10, stats))
            {
                assertScores(iter, expected.subList(0, 10));
            }
            assertThat(stats.impactsDecoded).isPositive().isLessThan(stats.totalBlocks / 2);
        });
    }

    @Test
    public void testLimitFarAboveMatches() throws Exception
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 2_000;
        String[] vocab = new String[]{ "t0", "t1" };
        int[] docLens = new int[numDocs];
        List<Integer>[] termRows = newLists(vocab.length);
        List<Integer>[] termFreqs = newLists(vocab.length);
        for (int row = 0; row < numDocs; row++)
        {
            docLens[row] = 10 + row % 300;
            termRows[0].add(row);
            termFreqs[0].add(1 + row % 3);
            if (row % 3 == 0)
            {
                termRows[1].add(row);
                termFreqs[1].add(1 + row % 2);
            }
        }

        withSearcher(vocab, termRows, termFreqs, docLens, null, (ctx, searcher) -> {
            long totalTerms = Arrays.stream(docLens).asLongStream().sum();
            for (int[] qTerms : new int[][]{ { 0 }, { 0, 1 } })
            {
                Orderer orderer = buildOrderer(ctx, vocab, qTerms, termRows, numDocs, totalTerms);
                try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), Integer.MAX_VALUE - 1, null))
                {
                    assertScores(iter, computeExactOracle(qTerms, termRows, termFreqs, docLens, numDocs, totalTerms));
                    assertThat(iter.hasNext()).isFalse();
                }
            }
        });
    }

    @Test
    public void testConjunctionLeadFloorAndThreeTermParity() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 4_096;
        int[] docLens = new int[numDocs];
        Arrays.fill(docLens, 100);

        String[] vocab = new String[]{ "lead", "other", "third" };
        List<Integer>[] termRows = newLists(vocab.length);
        List<Integer>[] termFreqs = newLists(vocab.length);
        int[] leadHighCycle = new int[]{ 2, 3, 4, 5, 6, 12 };

        // Lead blocks 1..7 keep tf=1 across the first half (overlapping one full block of other/third)
        // and mix exact boundary/high frequencies in the second half.
        for (int i = 0; i < 1_024; i++)
        {
            int row = i * 4;
            termRows[0].add(row);
            int slot = i % 128;
            int tf;
            if (i < 10)
                tf = 5;
            else if (i < 128 || slot < 64)
                tf = 1;
            else
                tf = leadHighCycle[(slot - 64) % leadHighCycle.length];
            termFreqs[0].add(tf);
        }
        for (int i = 0; i < 2_048; i++)
        {
            int row = i * 2;
            termRows[1].add(row);
            int tf = (i < 20 || i % 128 == 127) ? 6 : 1;
            termFreqs[1].add(tf);
        }
        for (int row = 0; row < numDocs; row++)
        {
            if (row % 4 == 0)
            {
                int idx = row / 4;
                termRows[2].add(row);
                termFreqs[2].add((idx < 10 || idx % 64 == 63) ? 5 : 1);
            }
            else if (row % 2 == 1 && termRows[2].size() < 2_560)
            {
                termRows[2].add(row);
                termFreqs[2].add(1);
            }
        }

        long totalTerms = Arrays.stream(docLens).asLongStream().sum();
        withSearcher(vocab, termRows, termFreqs, docLens, null, (ctx, searcher) -> {
            for (int[] qTerms : new int[][]{ { 0, 1 }, { 0, 1, 2 } })
            {
                List<ScoredRow> expected = computeExactOracle(qTerms, termRows, termFreqs, docLens, numDocs, totalTerms);
                assertThat(expected.size()).isGreaterThan(200);
                assertFilteredScores(searcher, buildOrderer(ctx, vocab, qTerms, termRows, numDocs, totalTerms), expected, numDocs);

                for (int limit : new int[]{ 1, 5, 10 })
                {
                    V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
                    Orderer orderer = buildOrderer(ctx, vocab, qTerms, termRows, numDocs, totalTerms);
                    try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), limit, stats))
                    {
                        assertScores(iter, expected.subList(0, limit));
                        if (limit == 5)
                        {
                            long maxDecoded = qTerms.length == 2 ? 20L : 34L;
                            assertThat(stats.blocksDecoded)
                                .as("Lead frequency floor should skip blocks overlapping only tf=1 lead rows for %d terms", qTerms.length)
                                .isLessThan(maxDecoded);
                        }
                        if (limit == 10)
                        {
                            assertScores(iter, expected.subList(limit, expected.size()));
                            assertThat(iter.hasNext()).isFalse();
                        }
                    }
                }
            }
        });
    }

    @Test
    public void testConjunctionDriverSwapAndConstantFreqBlock() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 4_096;
        int[] docLens = new int[numDocs];
        Arrays.fill(docLens, 100);

        String[] vocab = new String[]{ "rare", "common", "inline_rare" };
        List<Integer>[] termRows = newLists(vocab.length);
        List<Integer>[] termFreqs = newLists(vocab.length);

        // Rarer term has 5 blocks (640 rows), all tf=1 so minCompetitiveFreq stays 1 on cursors[0]
        // and swaps driver to cursors[1]: block 0 [0..254], blocks 1..3 [256..639], block 4 [1024..1151].
        for (int k = 0; k < 128; k++)
        {
            termRows[0].add(k * 2);
            termFreqs[0].add(1);
        }
        for (int row = 256; row < 640; row++)
        {
            termRows[0].add(row);
            termFreqs[0].add(1);
        }
        for (int row = 1_024; row < 1_152; row++)
        {
            termRows[0].add(row);
            termFreqs[0].add(1);
        }

        // More common term has 8 blocks (1_024 rows):
        // - Block 0 ([0..254]): 5 matches at tf=4 set pass-1 threshold so later tf>=5 blocks stay competitive.
        // - Block 1 ([256..671]): spans all three rare blocks 1..3 with tf=1 rows plus one tf=10 row at 671,
        //   so driverIdx=1 skips decoding rare blocks 1..3 completely.
        // - Block 2 ([1024..1151]): constant tf=6 (FREQ_MODE_CONSTANT) competitive on pass 1.
        // - Blocks 3..7 ([2000..2639]): filler rows so common is longer than rare.
        for (int k = 0; k < 128; k++)
        {
            termRows[1].add(k * 2);
            termFreqs[1].add(k < 5 ? 4 : 1);
        }
        for (int k = 0; k < 96; k++)
        {
            termRows[1].add(256 + k * 4);
            termFreqs[1].add(1);
        }
        for (int row = 640; row < 672; row++)
        {
            termRows[1].add(row);
            termFreqs[1].add(row == 671 ? 10 : 1);
        }
        for (int row = 1_024; row < 1_152; row++)
        {
            termRows[1].add(row);
            termFreqs[1].add(6);
        }
        for (int row = 2_000; row < 2_640; row++)
        {
            termRows[1].add(row);
            termFreqs[1].add(1);
        }

        // Inline in-memory list with all tf=1, 5 matches in block 0 (tf=4) and 5 in constant block 2 (tf=6).
        int[] inlineRows = new int[]{ 0, 2, 4, 6, 8, 1_024, 1_026, 1_028, 1_030, 1_032 };
        for (int row : inlineRows)
        {
            termRows[2].add(row);
            termFreqs[2].add(1);
        }

        long totalTerms = Arrays.stream(docLens).asLongStream().sum();
        withSearcher(vocab, termRows, termFreqs, docLens, null, (ctx, searcher) -> {
            int[] pair = new int[]{ 0, 1 };
            List<ScoredRow> expected = computeExactOracle(pair, termRows, termFreqs, docLens, numDocs, totalTerms);
            assertThat(expected.size()).isEqualTo(352);
            assertFilteredScores(searcher, buildOrderer(ctx, vocab, pair, termRows, numDocs, totalTerms), expected, numDocs);

            for (int limit : new int[]{ 1, 5, 10 })
            {
                V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
                Orderer orderer = buildOrderer(ctx, vocab, pair, termRows, numDocs, totalTerms);
                try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), limit, stats))
                {
                    assertScores(iter, expected.subList(0, limit));
                    if (limit == 5)
                    {
                        // Driver swap skips decoding rare blocks 1..3 (8 blocks decoded without swap vs 5 with swap).
                        assertThat(stats.blocksDecoded)
                            .as("Driver swap to common term should skip decoding rare blocks 1..3")
                            .isEqualTo(5L);
                    }
                    assertScores(iter, expected.subList(limit, expected.size()));
                    assertThat(iter.hasNext()).isFalse();
                }
            }

            // Filtered inline + external conjunction exercising in-memory cursor pre-advance with driver swap on pass 1.
            int[] inlinePair = new int[]{ 2, 1 };
            List<ScoredRow> inlineExpected = computeExactOracle(inlinePair, termRows, termFreqs, docLens, numDocs, totalTerms);
            List<PrimaryKey> filterKeys = new ArrayList<>();
            for (int row = 0; row < numDocs; row += 2)
                filterKeys.add(KDTreeIndexBuilder.TEST_PRIMARY_KEY_MAP.primaryKeyFromRowId(row));
            for (int limit : new int[]{ 1, 5 })
            {
                V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
                Orderer orderer = buildOrderer(ctx, vocab, inlinePair, termRows, numDocs, totalTerms);
                try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), limit, filterKeys, stats))
                {
                    assertScores(iter, inlineExpected.subList(0, limit));
                    if (limit == 5)
                    {
                        // In-memory pre-advance skips decoding common block 1 between row 8 and row 1024.
                        assertThat(stats.blocksDecoded)
                            .as("In-memory cursor pre-advance should decode only common blocks overlapping inline rows")
                            .isEqualTo(2L);
                    }
                    assertScores(iter, inlineExpected.subList(limit, inlineExpected.size()));
                    assertThat(iter.hasNext()).isFalse();
                }
            }
        });
    }

    @Test
    public void testConjunctionTiesAndSmallIdfHighFreqBinarySearch() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 6_144;
        int[] docLens = new int[numDocs];
        Arrays.fill(docLens, 100);
        long totalTerms = Arrays.stream(docLens).asLongStream().sum();

        // Cross-block identical scores verifying lowest rowId wins ties, refill emits every tied row,
        // and the lead frequency floor skips tie_b blocks overlapping only tf=1 rows of tie_a.
        String[] tieVocab = new String[]{ "tie_a", "tie_b" };
        List<Integer>[] tieRows = newLists(2);
        List<Integer>[] tieFreqs = newLists(2);
        for (int k = 0; k < 128; k++)
        {
            tieRows[0].add(k * 2);
            tieFreqs[0].add(k < 5 ? 8 : 1);
        }
        for (int b = 1; b < 6; b++)
        {
            int base = b * 1_024;
            for (int k = 0; k < 124; k++)
            {
                tieRows[0].add(base + k * 6);
                tieFreqs[0].add(1);
            }
            tieRows[0].add(base + 900);
            tieFreqs[0].add(8);
            tieRows[0].add(base + 950);
            tieFreqs[0].add(8);
            tieRows[0].add(base + 1_000);
            tieFreqs[0].add(8);
            tieRows[0].add(base + 1_011);
            tieFreqs[0].add(10);
        }
        for (int i = 0; i < 3_072; i++)
        {
            int row = i * 2;
            tieRows[1].add(row);
            boolean isTied = (row < 10) || (row >= 1_024 && (row % 1_024 == 900 || row % 1_024 == 950 || row % 1_024 == 1_000));
            tieFreqs[1].add((isTied || i % 128 == 127) ? 4 : 1);
        }
        withSearcher(tieVocab, tieRows, tieFreqs, docLens, null, (ctx, searcher) -> {
            int[] qTerms = new int[]{ 0, 1 };
            List<ScoredRow> expected = computeExactOracle(qTerms, tieRows, tieFreqs, docLens, numDocs, totalTerms);
            for (int limit : new int[]{ 1, 5 })
            {
                V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
                Orderer orderer = buildOrderer(ctx, tieVocab, qTerms, tieRows, numDocs, totalTerms);
                try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), limit, stats))
                {
                    assertScores(iter, expected.subList(0, limit));
                    if (limit == 5)
                    {
                        assertThat(stats.blocksDecoded)
                            .as("Lead frequency floor should skip tie_b blocks overlapping only tf=1 tie_a rows")
                            .isLessThan(20L);
                    }
                    assertScores(iter, expected.subList(limit, expected.size()));
                    assertThat(iter.hasNext()).isFalse();
                }
            }
        });

        // Small-IDF terms with maxFreq=100_000 exercising the bounded binary search in minCompetitiveFreq.
        int smallNumDocs = 4_096;
        int[] smallDocLens = new int[smallNumDocs];
        Arrays.fill(smallDocLens, 100);
        long smallTotalTerms = Arrays.stream(smallDocLens).asLongStream().sum();
        String[] smallIdfVocab = new String[]{ "common0", "common1" };
        List<Integer>[] smallRows = newLists(2);
        List<Integer>[] smallFreqs = newLists(2);
        int[] highCycle = new int[]{ 1, 2, 5, 50, 500, 10_000, 100_000 };
        for (int row = 0; row < 3_968; row++)
        {
            smallRows[0].add(row);
            int tf;
            if (row < 10)
                tf = 100_000;
            else if (row % 128 < highCycle.length)
                tf = highCycle[row % 128];
            else
                tf = 1;
            smallFreqs[0].add(tf);
        }
        for (int row = 0; row < 4_000; row++)
        {
            smallRows[1].add(row);
            int tf = (row < 10 || row % 128 == 127) ? 100_000 : 1;
            smallFreqs[1].add(tf);
        }
        withSearcher(smallIdfVocab, smallRows, smallFreqs, smallDocLens, null, (ctx, searcher) -> {
            int[] qTerms = new int[]{ 0, 1 };
            List<ScoredRow> expected = computeExactOracle(qTerms, smallRows, smallFreqs, smallDocLens, smallNumDocs, smallTotalTerms);
            for (int limit : new int[]{ 1, 5, 10 })
            {
                Orderer orderer = buildOrderer(ctx, smallIdfVocab, qTerms, smallRows, smallNumDocs, smallTotalTerms);
                try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), limit, null))
                {
                    assertScores(iter, limit == 10 ? expected.subList(0, 200) : expected.subList(0, limit));
                }
            }
        });
    }

    @Test
    public void testConjunctionSkipsBlocksViaLeadFreqFloorAndDecodedPreAdvance() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        int numDocs = 16_384;
        int[] docLens = new int[numDocs];
        Arrays.fill(docLens, 100);
        long totalTerms = Arrays.stream(docLens).asLongStream().sum();

        // Lead blocks have 127 tf=1 rows followed by one tf=20 row at the end, overlapping 8 blocks of other.
        String[] vocab = new String[]{ "lead", "other" };
        List<Integer>[] leadFloorRows = newLists(2);
        List<Integer>[] leadFloorFreqs = newLists(2);
        for (int i = 0; i < 128; i++)
        {
            leadFloorRows[0].add(i * 2);
            leadFloorFreqs[0].add(i < 10 ? 20 : 1);
        }
        for (int b = 1; b < 8; b++)
        {
            int base = b * 2_048;
            for (int k = 0; k < 127; k++)
            {
                leadFloorRows[0].add(base + k * 14);
                leadFloorFreqs[0].add(1);
            }
            leadFloorRows[0].add(base + 2_040);
            leadFloorFreqs[0].add(20);
        }
        for (int i = 0; i < 8_192; i++)
        {
            leadFloorRows[1].add(i * 2);
            int tf = (i < 20 || i % 128 == 127) ? 10 : 1;
            leadFloorFreqs[1].add(tf);
        }
        withSearcher(vocab, leadFloorRows, leadFloorFreqs, docLens, null, (ctx, searcher) -> {
            int[] qTerms = new int[]{ 0, 1 };
            List<ScoredRow> expected = computeExactOracle(qTerms, leadFloorRows, leadFloorFreqs, docLens, numDocs, totalTerms);
            V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
            Orderer orderer = buildOrderer(ctx, vocab, qTerms, leadFloorRows, numDocs, totalTerms);
            try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), 5, stats))
            {
                assertScores(iter, expected.subList(0, 5));
                assertThat(stats.blocksDecoded)
                    .as("Lead frequency floor should avoid decoding other blocks that only overlap tf=1 lead rows")
                    .isLessThan(35L);
                assertScores(iter, expected.subList(5, expected.size()));
                assertThat(iter.hasNext()).isFalse();
            }
        });

        // Already-decoded cursor matches row 127 at the end of block 0 (advancing target to 128) and then jumps
        // straight to 11_500 past lead blocks 1..5, so pre-advance skips decoding lead block 1 (2 decoded vs 3 without).
        List<Integer>[] preAdvRows = newLists(2);
        List<Integer>[] preAdvFreqs = newLists(2);
        for (int i = 0; i < 128; i++)
        {
            preAdvRows[0].add(i);
            preAdvFreqs[0].add(i < 10 ? 20 : 1);
        }
        for (int b = 1; b < 6; b++)
        {
            int base = b * 2_048;
            for (int k = 0; k < 128; k++)
            {
                preAdvRows[0].add(base + k);
                preAdvFreqs[0].add(k == 127 ? 20 : 1);
            }
        }
        for (int i = 0; i < 121; i++)
        {
            preAdvRows[1].add(i);
            preAdvFreqs[1].add(i < 10 ? 10 : 1);
        }
        preAdvRows[1].add(127);
        preAdvFreqs[1].add(1);
        for (int k = 0; k < 6; k++)
        {
            preAdvRows[1].add(11_500 + k);
            preAdvFreqs[1].add(k == 0 ? 10 : 1);
        }
        for (int i = 0; i < 1_152; i++)
        {
            preAdvRows[1].add(12_000 + i);
            preAdvFreqs[1].add(1);
        }
        withSearcher(vocab, preAdvRows, preAdvFreqs, docLens, null, (ctx, searcher) -> {
            int[] qTerms = new int[]{ 0, 1 };
            List<ScoredRow> expected = computeExactOracle(qTerms, preAdvRows, preAdvFreqs, docLens, numDocs, totalTerms);
            V10Bm25Scorer.Stats stats = new V10Bm25Scorer.Stats();
            Orderer orderer = buildOrderer(ctx, vocab, qTerms, preAdvRows, numDocs, totalTerms);
            try (CloseableIterator<PrimaryKeyWithSortKey> iter = searcher.orderByBM25(orderer, new QueryContext(), 5, stats))
            {
                assertScores(iter, expected.subList(0, 5));
                assertThat(stats.blocksDecoded)
                    .as("Pre-advancing already-decoded other cursor should decode only block 0 of each term")
                    .isEqualTo(2L);
                assertScores(iter, expected.subList(5, expected.size()));
                assertThat(iter.hasNext()).isFalse();
            }
        });
    }

    @Test
    public void testMultiBlockFuzzyAndPrefixRanges() throws IOException
    {
        SAIUtil.setCurrentVersion(Version.JA);
        Random rng = new Random(90210L);
        int numTerms = 2_400;
        List<String> words = new ArrayList<>(numTerms);
        String[] roots = { "alpha", "apply", "apple", "apricot", "banana", "binary", "buffer",
                           "cache", "cluster", "compact", "database", "decode", "delta", "engine",
                           "filter", "format", "index", "kernel", "lucene", "memory", "network",
                           "packet", "parser", "planet", "posting", "prefix", "query", "search",
                           "segment", "server", "storage", "stream", "string", "thread", "vector" };
        for (int i = 0; i < numTerms; i++)
        {
            String root = roots[i % roots.length];
            words.add(String.format(java.util.Locale.ROOT, "%s_%04d", root, i));
        }
        words.sort(String::compareTo);

        List<ByteComparable> terms = new ArrayList<>(numTerms);
        List<List<Integer>> rowsByTerm = new ArrayList<>(numTerms);
        List<List<Integer>> freqsByTerm = new ArrayList<>(numTerms);
        int numDocs = 4_000;
        Int2IntHashMap docLengths = new Int2IntHashMap(Integer.MIN_VALUE);
        for (int d = 0; d < numDocs; d++)
            docLengths.put(d, 10 + rng.nextInt(500));

        for (int i = 0; i < numTerms; i++)
        {
            byte[] key = words.get(i).getBytes(StandardCharsets.UTF_8);
            terms.add(ByteComparable.preencoded(ByteComparable.Version.OSS50, key));
            int kind = i % 5;
            List<Integer> rList = new ArrayList<>();
            List<Integer> fList = new ArrayList<>();
            if (kind == 0 || kind == 1)
            {
                // Singleton freq=1
                rList.add(i % numDocs);
                fList.add(1);
            }
            else if (kind == 2)
            {
                // Inline list with sparse freq > 1
                for (int j = 0; j < 12; j++)
                {
                    rList.add((i + j * 17) % numDocs);
                    fList.add(j == 5 ? 7 : 1);
                }
                rList.sort(Integer::compareTo);
                // Deduplicate strictly increasing rowIds
                List<Integer> dedupR = new ArrayList<>();
                List<Integer> dedupF = new ArrayList<>();
                for (int j = 0; j < rList.size(); j++)
                {
                    if (dedupR.isEmpty() || !dedupR.get(dedupR.size() - 1).equals(rList.get(j)))
                    {
                        dedupR.add(rList.get(j));
                        dedupF.add(fList.get(j));
                    }
                }
                rList = dedupR;
                fList = dedupF;
            }
            else if (kind == 3)
            {
                // Inline list all freq=1
                for (int j = 0; j < 8; j++)
                {
                    rList.add(j * 31 + (i % 29));
                    fList.add(1);
                }
            }
            else
            {
                // External posting list
                for (int j = 0; j < 150; j++)
                {
                    rList.add(j * 20 + (i % 19));
                    fList.add(j % 17 == 0 ? 4 : 1);
                }
            }
            rowsByTerm.add(rList);
            freqsByTerm.add(fList);
        }

        IndexContext ctx = createAnalyzedContext("fuzzy_split_idx");
        Descriptor sstableDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexDescriptor desc = IndexDescriptor.empty(sstableDesc, SAITester.EMPTY_COMPARATOR);
        IndexComponents.ForWrite writeComps = desc.newPerIndexComponentsForWrite(ctx);
        SegmentMetadata.ComponentMetadataMap compMap;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10DictionaryWriter writer = new V10DictionaryWriter(outputs, false, true, 0, null, Integer.MAX_VALUE, numTerms))
        {
            writer.setDocLengths(docLengths);
            for (int i = 0; i < numTerms; i++)
            {
                byte[] key = words.get(i).getBytes(StandardCharsets.UTF_8);
                List<Integer> rList = rowsByTerm.get(i);
                List<Integer> fList = freqsByTerm.get(i);
                int cnt = rList.size();
                int[] rArr = new int[cnt];
                int[] fArr = new int[cnt];
                for (int j = 0; j < cnt; j++)
                {
                    rArr[j] = rList.get(j);
                    fArr[j] = fList.get(j);
                }
                writer.addRaw(key, 0, key.length, rArr, fArr, cnt);
            }
            compMap = writer.complete();
            outputs.finish();
        }

        File termsFile = writeComps.get(IndexComponentType.TERMS_DATA).file();
        File postFile = writeComps.get(IndexComponentType.POSTING_LISTS).file();
        File crcFile = writeComps.get(IndexComponentType.PAGE_CHECKSUMS).file();
        long termsPages = termsFile.length() >>> PageChecksums.PAGE_SHIFT;

        String[] probes = { "aple_0002", "databse_0010", "planat_0023", "serch_0027", "vectr_0034" };
        for (boolean mmapped : new boolean[]{ true, false })
        {
            if (!mmapped && ChunkCache.instance != null)
                ChunkCache.instance.clear();
            try (FileHandle tfh = openChecked(termsFile, crcFile, 0L, mmapped, 4096);
                 FileHandle pfh = openChecked(postFile, crcFile, termsPages, mmapped, 4096);
                 V10DictionaryReader reader = new V10DictionaryReader(ctx, tfh, pfh, compMap.get(IndexComponentType.TERMS_DATA), ByteComparable.Version.OSS50))
            {
                assertThat(reader.meta().numBlocks).isGreaterThan(5);

                for (int ed : new int[]{ 1, 2 })
                {
                    for (String target : probes)
                    {
                        CompiledAutomaton auto = new CompiledAutomaton(new LevenshteinAutomata(target, false).toAutomaton(ed), false, true);
                        TreeSet<Integer> expected = new TreeSet<>();
                        for (int i = 0; i < numTerms; i++)
                        {
                            byte[] b = words.get(i).getBytes(StandardCharsets.UTF_8);
                            if (auto.runAutomaton.run(b, 0, b.length))
                                expected.addAll(rowsByTerm.get(i));
                        }
                        try (PostingList actual = reader.rangeMatch(null, true, null, true, auto, new QueryContext(), allRows(numDocs), null, null))
                        {
                            assertThat(drain(actual)).as("ed=%d target=%s mmapped=%s", ed, target, mmapped).containsExactlyElementsOf(expected);
                        }
                    }
                }

                TreeSet<Integer> expected = new TreeSet<>();
                for (int i = 0; i < numTerms; i++)
                {
                    if (words.get(i).startsWith("da"))
                        expected.addAll(rowsByTerm.get(i));
                }
                try (PostingList actual = reader.rangeMatch("da".getBytes(StandardCharsets.UTF_8), true, "db".getBytes(StandardCharsets.UTF_8), false,
                                                            null, new QueryContext(), allRows(numDocs), null, null))
                {
                    assertThat(drain(actual)).containsExactlyElementsOf(expected);
                }
            }
            if (!mmapped)
                ChunksInUse.assertNone();
        }
    }

    private static void verifyParetoSoundness(V10PostingList pl, int[] rows, int[] freqs, Int2IntHashMap docLengths) throws IOException
    {
        int blockCount = pl.blockCount();
        int[] impF = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
        byte[] impN = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
        for (int b = 0; b < blockCount; b++)
        {
            int start = b * 128;
            int end = Math.min(start + 128, rows.length);
            assertThat(pl.blockMaxRowId(b)).isEqualTo(rows[end - 1]);
            int cnt = pl.loadBlockImpacts(b, impF, impN);
            assertThat(cnt).isBetween(1, V10Bm25Impacts.MAX_PARETO_PAIRS);
            for (int i = start; i < end; i++)
            {
                int f = freqs[i];
                int uNorm = V10Bm25Impacts.encodeNorm(docLengths.get(rows[i])) & 0xFF;
                boolean dominated = false;
                for (int p = 0; p < cnt; p++)
                {
                    if (impF[p] >= f && (impN[p] & 0xFF) <= uNorm)
                    {
                        dominated = true;
                        break;
                    }
                }
                assertThat(dominated).as("Block %d row %d (f=%d, n=%d) must be dominated", b, rows[i], f, uNorm).isTrue();
            }
        }

        int cLevels = pl.coarseLevelCount();
        for (int c = 0; c < cLevels; c++)
        {
            int shift = (c + 1) * V10Bm25Impacts.SKIP_FANOUT_SHIFT;
            int span = 1 << shift;
            int nodes = (blockCount + span - 1) / span;
            for (int n = 0; n < nodes; n++)
            {
                int firstRowIdx = (n * span) * 128;
                int lastRowIdx = Math.min(((n + 1) * span) * 128, rows.length) - 1;
                assertThat(pl.coarseMaxRowId(c, n)).isEqualTo(rows[lastRowIdx]);
                int cnt = pl.loadCoarseImpacts(c, n, impF, impN);
                assertThat(cnt).isBetween(1, V10Bm25Impacts.MAX_PARETO_PAIRS);
                for (int i = firstRowIdx; i <= lastRowIdx; i++)
                {
                    int f = freqs[i];
                    int uNorm = V10Bm25Impacts.encodeNorm(docLengths.get(rows[i])) & 0xFF;
                    boolean dominated = false;
                    for (int p = 0; p < cnt; p++)
                    {
                        if (impF[p] >= f && (impN[p] & 0xFF) <= uNorm)
                        {
                            dominated = true;
                            break;
                        }
                    }
                    assertThat(dominated).as("Coarse level %d node %d row %d must be dominated", c + 1, n, rows[i]).isTrue();
                }
            }
        }
    }

    private interface SearcherTest
    {
        void run(IndexContext ctx, V10LiteralIndexSearcher searcher) throws IOException;
    }

    /**
     * Runs a test on a segment that has the given rows and frequencies for each term.
     */
    private void withSearcher(String[] vocab,
                              List<Integer>[] termRows,
                              List<Integer>[] termFreqs,
                              int[] docLens,
                              CompressionParams compression,
                              SearcherTest test) throws IOException
    {
        int numDocs = docLens.length;
        Int2IntHashMap docLenMap = new Int2IntHashMap(Integer.MIN_VALUE);
        for (int row = 0; row < numDocs; row++)
            docLenMap.put(row, docLens[row]);

        IndexContext ctx = createAnalyzedContext("bm25_wand_idx");
        Descriptor sstableDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexDescriptor desc = IndexDescriptor.empty(sstableDesc, SAITester.EMPTY_COMPARATOR);
        IndexComponents.ForWrite writeComps = desc.newPerIndexComponentsForWrite(ctx);

        TreeMap<String, Integer> sortedTerms = new TreeMap<>();
        for (int t = 0; t < vocab.length; t++)
            sortedTerms.put(vocab[t], t);

        List<ByteComparable> sortedBcs = new ArrayList<>();
        List<List<Integer>> sortedRows = new ArrayList<>();
        List<List<Integer>> sortedFreqs = new ArrayList<>();
        for (Map.Entry<String, Integer> e : sortedTerms.entrySet())
        {
            int t = e.getValue();
            ByteBuffer bb = ByteBuffer.wrap(e.getKey().getBytes(StandardCharsets.UTF_8));
            sortedBcs.add(Version.JA.onDiskFormat().encodeForTrie(bb, UTF8Type.instance));
            sortedRows.add(termRows[t]);
            sortedFreqs.add(termFreqs[t]);
        }

        SegmentMetadataBuilder metaBuilder = new SegmentMetadataBuilder(0L, writeComps);
        metaBuilder.setRowIdRange(0L, numDocs - 1L);
        metaBuilder.setKeyRange(SAITester.TEST_FACTORY.createTokenOnly(DatabaseDescriptor.getPartitioner().getMinimumToken()),
                                SAITester.TEST_FACTORY.createTokenOnly(DatabaseDescriptor.getPartitioner().getMaximumToken()));
        ByteBuffer minTermBb = ByteBuffer.wrap(sortedTerms.firstKey().getBytes(StandardCharsets.UTF_8));
        ByteBuffer maxTermBb = ByteBuffer.wrap(sortedTerms.lastKey().getBytes(StandardCharsets.UTF_8));
        metaBuilder.setTermRange(minTermBb, maxTermBb);

        long totalTerms = 0L;
        for (int l : docLens)
            totalTerms += l;
        metaBuilder.setNumRows(numDocs);
        metaBuilder.setTotalTermCount(totalTerms);

        SegmentMetadata.ComponentMetadataMap compMap;
        SegmentMetadata segmentMeta;
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps))
        {
            try (V10LiteralIndexWriter writer = new V10LiteralIndexWriter(outputs, true, compression, vocab.length))
            {
                TermsIterator termsIter = simpleTermsIterator(sortedBcs, sortedRows, sortedFreqs, minTermBb, maxTermBb);
                compMap = writer.writeAll(metaBuilder.intercept(termsIter), docLenMap);
            }
            outputs.finish();
            metaBuilder.setComponentsMetadata(compMap);
            segmentMeta = metaBuilder.build();
            try (MetadataWriter metadataWriter = new MetadataWriter(writeComps))
            {
                outputs.writeMetadata(metadataWriter);
            }
        }

        SSTableReader mockSstable = mock(SSTableReader.class);
        setFinalField(mockSstable, "descriptor", sstableDesc);
        SSTableContext sstableContext = mock(SSTableContext.class);
        when(sstableContext.primaryKeyMapFactory()).thenReturn(KDTreeIndexBuilder.TEST_PRIMARY_KEY_MAP_FACTORY);
        when(sstableContext.usedPerSSTableComponents()).thenReturn(desc.perSSTableComponents());
        setFinalField(sstableContext, "sstable", mockSstable);

        try (PerIndexFiles perIndexFiles = new PerIndexFiles(writeComps);
             V10LiteralIndexSearcher searcher = new V10LiteralIndexSearcher(sstableContext, perIndexFiles, segmentMeta, ctx))
        {
            test.run(ctx, searcher);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Integer>[] newLists(int count)
    {
        List<Integer>[] lists = new List[count];
        for (int i = 0; i < count; i++)
            lists[i] = new ArrayList<>();
        return lists;
    }

    private static void assertScores(CloseableIterator<PrimaryKeyWithSortKey> actual, List<ScoredRow> expected)
    {
        for (ScoredRow row : expected)
        {
            PrimaryKeyWithScore next = (PrimaryKeyWithScore) actual.next();
            assertThat(next.indexScore).isEqualTo(row.score);
            assertThat(next.primaryKey().token().getLongValue()).isEqualTo(row.rowId);
        }
    }

    private static List<Integer> drain(PostingList postings) throws IOException
    {
        List<Integer> rows = new ArrayList<>();
        for (int row = postings.nextPosting(); row != PostingList.END_OF_STREAM; row = postings.nextPosting())
            rows.add(row);
        return rows;
    }

    private static LazyMergePostingList.Rows allRows(int count)
    {
        return new LazyMergePostingList.Rows()
        {
            @Override
            public int firstRow()
            {
                return 0;
            }

            @Override
            public int lastRow()
            {
                return count - 1;
            }

            @Override
            public int lastSegmentRow()
            {
                return count - 1;
            }
        };
    }

    private static Orderer buildOrderer(IndexContext ctx,
                                        String[] vocab,
                                        int[] qTerms,
                                        List<Integer>[] termRows,
                                        int numDocs,
                                        long totalTerms)
    {
        return buildOrderer(ctx, vocab, qTerms, termRows, numDocs, totalTerms, BM25Options.NONE);
    }

    private static Orderer buildOrderer(IndexContext ctx,
                                        String[] vocab,
                                        int[] qTerms,
                                        List<Integer>[] termRows,
                                        int numDocs,
                                        long totalTerms,
                                        BM25Options options)
    {
        StringBuilder query = new StringBuilder();
        for (int i = 0; i < qTerms.length; i++)
        {
            if (i > 0)
                query.append(' ');
            query.append(vocab[qTerms[i]]);
        }
        Orderer orderer = new Orderer(ctx, Operator.BM25, UTF8Type.instance.decompose(query.toString()), null, options);
        List<Pair<ByteBuffer, org.apache.cassandra.index.sai.plan.Expression>> termExprs = new ArrayList<>();
        Map<ByteBuffer, Long> dfMap = new HashMap<>();
        for (int t : qTerms)
        {
            ByteBuffer tb = UTF8Type.instance.decompose(vocab[t]);
            dfMap.put(tb, (long) termRows[t].size());
            termExprs.add(Pair.create(tb, new org.apache.cassandra.index.sai.plan.Expression(ctx).add(Operator.ANALYZER_MATCHES, tb)));
        }
        orderer.bm25stats.add(numDocs, totalTerms, termExprs, expr -> dfMap.get(expr.lower.value.raw));
        return orderer;
    }

    private static List<ScoredRow> computeExactOracle(int[] qTerms,
                                                      List<Integer>[] termRows,
                                                      List<Integer>[] termFreqs,
                                                      int[] docLens,
                                                      int numDocs,
                                                      long totalTerms)
    {
        return computeExactOracle(qTerms, termRows, termFreqs, docLens, numDocs, totalTerms, qTerms.length);
    }

    private static List<ScoredRow> computeExactOracle(int[] qTerms,
                                                      List<Integer>[] termRows,
                                                      List<Integer>[] termFreqs,
                                                      int[] docLens,
                                                      int numDocs,
                                                      long totalTerms,
                                                      int minimum)
    {
        double avgDocLen = (double) totalTerms / numDocs;
        @SuppressWarnings("unchecked")
        Map<Integer, Integer>[] maps = new Map[qTerms.length];
        double[] idfs = new double[qTerms.length];
        for (int i = 0; i < qTerms.length; i++)
        {
            int t = qTerms[i];
            Map<Integer, Integer> m = new HashMap<>(termRows[t].size() * 2);
            for (int j = 0; j < termRows[t].size(); j++)
                m.put(termRows[t].get(j), termFreqs[t].get(j));
            maps[i] = m;
            double df = termRows[t].size();
            idfs[i] = Math.log(1 + (numDocs - df + 0.5) / (df + 0.5));
        }

        List<ScoredRow> result = new ArrayList<>();
        for (int row = 0; row < numDocs; row++)
        {
            double score = 0.0;
            int matches = 0;
            for (int i = 0; i < qTerms.length; i++)
            {
                if (!maps[i].containsKey(row))
                    continue;
                matches++;
                double tf = maps[i].get(row);
                int docLen = docLens[row] <= 0 ? 0 : SmallFloat.byte4ToInt(SmallFloat.intToByte4(docLens[row]));
                score += tf / (tf + 1.2f * (0.25 + 0.75 * docLen / avgDocLen)) * idfs[i];
            }
            if (matches >= minimum)
                result.add(new ScoredRow(row, (float) score));
        }

        result.sort((a, b) -> {
            int cmp = Float.compare(b.score, a.score);
            return cmp != 0 ? cmp : Integer.compare(a.rowId, b.rowId);
        });
        return result;
    }

    private static IndexContext createAnalyzedContext(String name)
    {
        ColumnMetadata col = ColumnMetadata.regularColumn("ks", "tbl", "body", UTF8Type.instance);
        Map<String, String> opts = new HashMap<>();
        opts.put(IndexTarget.TARGET_OPTION_NAME, "body");
        opts.put(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "StorageAttachedIndex");
        opts.put("index_analyzer", "standard");
        IndexMetadata meta = IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, opts);
        return new IndexContext("ks", "tbl", TableId.generate(), Int32Type.instance,
                                new ClusteringComparator(), col, IndexTarget.Type.SIMPLE, meta, MockSchema.newCFS("ks"));
    }

    private static TermsIterator simpleTermsIterator(List<ByteComparable> terms,
                                                     List<List<Integer>> rowsByTerm,
                                                     List<List<Integer>> freqsByTerm,
                                                     ByteBuffer minTerm,
                                                     ByteBuffer maxTerm)
    {
        return new TermsIterator()
        {
            int idx = -1;

            @Override
            public boolean hasNext()
            {
                return idx + 1 < terms.size();
            }

            @Override
            public ByteComparable next()
            {
                return terms.get(++idx);
            }

            @Override
            public PostingList postings()
            {
                return arrayPostingList(rowsByTerm.get(idx), freqsByTerm.get(idx));
            }

            @Override
            public ByteBuffer getMinTerm()
            {
                return minTerm;
            }

            @Override
            public ByteBuffer getMaxTerm()
            {
                return maxTerm;
            }

            @Override
            public void close()
            {
            }
        };
    }

    private static PostingList arrayPostingList(List<Integer> rows, List<Integer> freqs)
    {
        return new PostingList()
        {
            int idx = 0;

            @Override
            public int nextPosting()
            {
                return idx < rows.size() ? rows.get(idx++) : END_OF_STREAM;
            }

            @Override
            public int frequency()
            {
                return freqs.get(idx - 1);
            }

            @Override
            public int size()
            {
                return rows.size();
            }

            @Override
            public int advance(int targetRowID)
            {
                while (idx < rows.size() && rows.get(idx) < targetRowID)
                    idx++;
                return idx < rows.size() ? rows.get(idx++) : END_OF_STREAM;
            }
        };
    }

    private static FileHandle openChecked(File file, File crcFile, long firstPage, boolean mmapped, int chunkSize)
    {
        FileHandle.Builder crcBuilder = new FileHandle.Builder(crcFile)
                                        .order(ByteOrder.LITTLE_ENDIAN)
                                        .mmapped(mmapped)
                                        .comparePages(PageChecksums.selfCheck(crcFile, 0L, crcFile.length(), null));
        if (!mmapped)
        {
            crcBuilder.bufferSize(chunkSize);
            if (ChunkCache.instance != null)
                crcBuilder.withChunkCache(ChunkCache.instance);
        }
        try (FileHandle crcHandle = crcBuilder.complete())
        {
            FileHandle.Builder b = new FileHandle.Builder(file)
                                   .order(ByteOrder.BIG_ENDIAN)
                                   .mmapped(mmapped)
                                   .comparePages(new PageChecksums(file, crcHandle.sharedCopy(), 0L, firstPage, file.length(), null));
            if (!mmapped)
            {
                b.bufferSize(chunkSize);
                if (ChunkCache.instance != null)
                    b.withChunkCache(ChunkCache.instance);
            }
            return b.complete();
        }
    }

    private static void setFinalField(Object target, String fieldName, Object value)
    {
        try
        {
            Class<?> c = target.getClass();
            java.lang.reflect.Field f = null;
            while (c != null)
            {
                try
                {
                    f = c.getDeclaredField(fieldName);
                    break;
                }
                catch (NoSuchFieldException ignored)
                {
                    c = c.getSuperclass();
                }
            }
            if (f == null)
                throw new NoSuchFieldException(fieldName);
            f.setAccessible(true);
            f.set(target, value);
        }
        catch (ReflectiveOperationException e)
        {
            throw new RuntimeException(e);
        }
    }

    private static final class ScoredRow
    {
        final int rowId;
        final float score;

        ScoredRow(int rowId, float score)
        {
            this.rowId = rowId;
            this.score = score;
        }
    }
}
