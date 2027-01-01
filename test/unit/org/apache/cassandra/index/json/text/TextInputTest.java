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
package org.apache.cassandra.index.json.text;

import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.pattern.Expansions;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.Bp128;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PageCheck;
import org.apache.cassandra.metrics.ChunkCacheMetrics;
import org.apache.cassandra.utils.memory.BufferPools;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.RandomAccessInput;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assume.assumeTrue;

@RunWith(Parameterized.class)
public class TextInputTest
{
    private static final int PAGE = 4096;
    private static ChunkCache cache;

    enum Way
    {
        MAPPED, CACHED, READ
    }

    @Parameterized.Parameter
    public Way way;

    @Parameterized.Parameters(name = "{0}")
    public static List<Way> ways()
    {
        return List.of(Way.values());
    }

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final Random random = new Random(1);
    private byte[] bytes;
    private File file;
    private int chunkBytes = PAGE;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.clientInitialization();
        cache = new ChunkCache(BufferPools.forChunkCache(), 64, ChunkCacheMetrics::create);
    }

    @AfterClass
    public static void closeCache()
    {
        cache.close();
    }

    @Before
    public void write() throws IOException
    {
        file = new File(folder.newFile());
        write(5 * PAGE + 123);
    }

    private void write(int length) throws IOException
    {
        bytes = new byte[length];
        random.nextBytes(bytes);
        Files.write(file.toPath(), bytes);
    }

    private TextInput open() throws IOException
    {
        return open(file);
    }

    private TextInput open(File file) throws IOException
    {
        return open(file, cache);
    }

    private TextInput open(File file, ChunkCache chunkCache) throws IOException
    {
        return open(TextFiles.ROWS, file, chunkCache);
    }

    private TextInput open(String name, File file, ChunkCache chunkCache) throws IOException
    {
        chunkCache.invalidateFile(file);
        try
        {
            return TextInput.open(name, new FileHandle.Builder(file).mmapped(way == Way.MAPPED).withChunkCache(way == Way.CACHED ? chunkCache : null).bufferSize(chunkBytes).complete());
        }
        catch (UncheckedIOException e)
        {
            throw e.getCause();
        }
    }

    /**
     * Clones and slices of each other, each at its own place.
     */
    @Test
    public void testRandomReads() throws Exception
    {
        try (TextInput input = open())
        {
            assertRandomReads(input, random, 20_000);
        }
    }

    /**
     * What one search has opened is read in the next ones and outside of them, from the place where it was.
     */
    @Test
    public void testChunksOfSearches() throws Exception
    {
        try (TextInput input = open())
        {
            List<IndexInput> kept = new ArrayList<>(List.of(input));
            List<Integer> places = new ArrayList<>(List.of(0));
            for (int search = 0; search < 300; search++)
            {
                try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
                {
                    for (int i = random.nextInt(200); i > 0; i--)
                    {
                        if (random.nextInt(4) == 0)
                        {
                            int number = random.nextInt(kept.size());
                            kept.add(kept.get(number).clone());
                            places.add(places.get(number));
                        }
                        assertNextBytes(kept, places);
                    }
                    try (TextInput.Chunks within = TextInput.chunksOfSearch())
                    {
                        assertNextBytes(kept, places);
                    }
                    assertNextBytes(kept, places);
                }
                assertNextBytes(kept, places);
            }
        }
        // all chunks were given back
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
    }

    /**
     * The end of a search can also be an error of its limit or of its filter.
     */
    @Test
    public void testChunksOfSearchesThatAreStopped() throws Exception
    {
        int rows = 60_000;
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
            batch.add(row, Texts.document(paths, "{\"a\": \"" + (row % 3 == 0 ? "x y" : "y") + (row % 50 == 0 ? " z" : "") + "\"}"));
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            TextQuery query = paths.query("x y z", Map.of("a", 1f), Texts.words(false));
            RankedSegment ranked = segment.ranked(RankedText.of(query, TextStatistics.of(query, List.of(segment), unlimited), false), null, new SearchArrays());
            // the list of the filter, or the blocks of the words
            for (long cost : new long[]{ rows / 10, Long.MAX_VALUE })
            {
                AtomicInteger left = new AtomicInteger(Integer.MAX_VALUE);
                Runnable step = () -> {
                    if (left.getAndDecrement() <= 0)
                        throw new IllegalStateException("enough");
                };
                TenthRow filter = new TenthRow(rows, cost, step);
                List<Integer> all = found(ranked.best(20, filter, null, new WorstScore(), steps -> step.run()));
                assertThat(all).hasSize(20);
                int steps = Integer.MAX_VALUE - left.get();
                for (int stop = 0; stop < steps; stop += 1 + steps / 200)
                {
                    left.set(stop);
                    assertThatIllegalStateException().isThrownBy(() -> ranked.best(20, filter, null, new WorstScore(), ignored -> step.run()));
                    cache.clear();
                    assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
                }
                // the chunks of a search stay when the cache drops them
                left.set(Integer.MAX_VALUE);
                filter.clearsCache = true;
                assertThat(found(ranked.best(20, filter, null, new WorstScore(), ignored -> step.run()))).isEqualTo(all);
                assertThat(filter.held > 0).isEqualTo(way == Way.CACHED);
                cache.clear();
                assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
            }
        }
    }

    @Test
    public void testChunksOfPatternCounts() throws Exception
    {
        assumeTrue(way == Way.CACHED);
        TextPaths paths = Texts.paths("whitespace", "a");
        List<String> words = List.of("apple", "banana", "cherry", "grape", "peach");
        TextBatch batch = new TextBatch(paths);
        for (String word : words)
            batch.add(batch.rows(), Texts.document(paths, "{\"a\": \"" + word + "\"}"));
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, batch.rows(), CheckedSources.of(List.of(batch), steps -> {}), List.of(row -> row), steps -> {});
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            TextQuery query = paths.query(String.join(" ", words), Map.of("a", 1f), Texts.options(false, 1, false));
            long expected = segment.expectedRows(query, steps -> {
                cache.clear();
                assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isLessThanOrEqualTo(chunkBytes);
            });
            assertThat(expected).isEqualTo(words.size());
        }
    }

    /**
     * The budget of a filter counts at least what its lists hold of the chunk cache.
     */
    @Test
    public void testChunksOfOpenLists() throws Exception
    {
        assertChunksOfOpenListsAreCounted();
    }

    /**
     * A storage provider can choose their size.
     */
    @Test
    public void testLargerChunksOfOpenLists() throws Exception
    {
        chunkBytes = 4 * PAGE;
        assertChunksOfOpenListsAreCounted();
    }

    private void assertChunksOfOpenListsAreCounted() throws Exception
    {
        int rows = 80_000;
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
            batch.add(row, Texts.document(paths, "{\"a\": \"every" + (row % 20 == 0 ? " often" : "") + (row % 1000 == 0 ? " rare" : "") + "\"}"));
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), steps -> {}), List.of(row -> row), steps -> {});
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            for (String word : List.of("rare", "often", "every"))
            {
                long[] counted = new long[1];
                SearchLimit limit = new SearchLimit()
                {
                    @Override
                    public void spend(int steps)
                    {
                    }

                    @Override
                    public void hold(Object of, Object part, long bytes)
                    {
                        counted[0] = Math.max(counted[0], bytes);
                    }
                };
                long held = 0;
                try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
                {
                    RowIterator matches = segment.rows(paths.query(word, Map.of("a", 1f), Texts.words(true)), limit);
                    for (int row = matches.next(); row != RowIterator.END; row = matches.advance(row + 1 + random.nextInt(5000)))
                    {
                        cache.clear();
                        held = Math.max(held, BufferPools.forChunkCache().usedSizeInBytes());
                    }
                }
                long ofFile = counted[0] - SearchLimit.BYTES_OF_AN_OPEN_LIST - SearchLimit.BYTES_OF_A_WORD_READER;
                // in one of eight rows or more
                if (word.equals("every"))
                    ofFile -= HeldTerms.BYTES_OF_BITS;
                if (way == Way.CACHED)
                    assertThat(held).as(word).isPositive().isLessThanOrEqualTo(ofFile).isGreaterThan(ofFile / 2);
                else if (way == Way.MAPPED)
                    assertThat(ofFile).as(word).isLessThan(PAGE);
            }
        }
    }

    /**
     * The rows of a phrase take more memory while they are read, for the places of a frequent word, and can be closed for that.
     */
    @Test
    public void testListClosedDuringItsRead() throws Exception
    {
        int rows = 20_000;
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
            batch.add(row, Texts.document(paths, "{\"a\": \"" + (row == rows / 2 ? "x y ".repeat(100) : "y x y") + "\"}"));
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            TextQuery phrase = paths.phrase("x y", "a", 0).exact();
            RowIterator[] open = new RowIterator[1];
            SearchLimit limit = new SearchLimit()
            {
                @Override
                public void spend(int steps)
                {
                }

                @Override
                public void hold(Object of, Object part, long bytes)
                {
                    if (open[0] != null)
                        open[0].close();
                    open[0] = null;
                }
            };
            cache.clear();
            long before = BufferPools.forChunkCache().usedSizeInBytes();
            try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                RowIterator found = segment.rows(phrase, limit);
                open[0] = found;
                int row = 0;
                while (open[0] != null && row != RowIterator.END)
                    row = found.next();
                assertThat(row).isEqualTo(rows / 2);
                cache.clear();
                assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isEqualTo(before);
            }
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isEqualTo(before);
        }
    }

    /**
     * A search that has taken too much work or whose time is over ends among the words of a pattern, too, and holds no chunk after it.
     */
    @Test
    public void testPatternEndsInTheMiddle() throws Exception
    {
        int rows = 60_000;
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
            batch.add(row, Texts.document(paths, "{\"a\": \"t" + row + " t" + row % 300 + " s\"}"));
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            for (String pattern : List.of("t%", "%1%", "%zzz%", "t%z", "%zzz"))
            {
                TextQuery query = paths.wordLike(pattern, null, false, List.of("a"));
                long[] spent = new long[1];
                count(segment.rows(query, steps -> spent[0] += steps));
                long all = spent[0];
                cache.clear();
                long before = BufferPools.forChunkCache().usedSizeInBytes();
                for (int part = 1; part < 10; part++)
                {
                    long most = all * part / 10;
                    spent[0] = 0;
                    // the end of the search would give back what is still held
                    try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
                    {
                        assertThatThrownBy(() -> count(segment.rows(query, steps -> {
                            if ((spent[0] += steps) > most)
                                throw new AbortedOperationException();
                        }))).as(pattern + " after " + most).isInstanceOf(AbortedOperationException.class);
                        // no block of words takes so many
                        assertThat(spent[0]).as(pattern).isLessThan(most + all / 10 + 20_000);
                        cache.clear();
                        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).as(pattern + " after " + most).isEqualTo(before);
                    }
                }
            }
        }
    }

    private static int count(RowIterator rows) throws IOException
    {
        try
        {
            int count = 0;
            while (rows.next() != RowIterator.END)
                count++;
            return count;
        }
        finally
        {
            rows.close();
        }
    }

    /**
     * A filter that can't have all of its lists open at the same time closes one for the next one.
     */
    @Test
    public void testListsThatAFilterOpensOneAfterTheOther() throws Exception
    {
        assertClosedListsHoldNothing();
    }

    /**
     * A storage provider can choose their size.
     */
    @Test
    public void testListsOfAFilterInLargerChunks() throws Exception
    {
        chunkBytes = 4 * PAGE;
        assertClosedListsHoldNothing();
    }

    private void assertClosedListsHoldNothing() throws Exception
    {
        int rows = 60_000;
        int words = 3000;
        // the filter is asked for so many at least, as all rows have the same score
        int found = 2000;
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
        {
            StringBuilder text = new StringBuilder("every");
            for (int i = 0; i < 5; i++)
                text.append(" w").append(random.nextInt(words));
            batch.add(row, Texts.document(paths, "{\"a\": \"" + text + "\"}"));
        }
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            TextQuery query = paths.query("every", Map.of("a", 1f), Texts.words(true));
            RankedSegment ranked = segment.ranked(RankedText.of(query, TextStatistics.of(query, List.of(segment), unlimited), false), null, new SearchArrays());
            TenthRow withoutLists = new TenthRow(rows, rows / 10, () -> {});
            withoutLists.clearsCache = true;
            List<Integer> all = found(ranked.best(found, withoutLists, null, new WorstScore(), unlimited));

            long[] counted = new long[1];
            SearchLimit limit = new SearchLimit()
            {
                @Override
                public void spend(int steps)
                {
                }

                @Override
                public void hold(Object of, Object part, long bytes)
                {
                    counted[0] = Math.max(counted[0], bytes);
                }
            };
            List<TextQuery> queries = new ArrayList<>();
            for (int i = 0; i < words; i++)
                queries.add(paths.query("w" + i, Map.of("a", 1f), Texts.words(true)));
            int[] opened = new int[1];
            TenthRow withLists = new TenthRow(rows, rows / 10, () -> {
                try
                {
                    RowIterator list = segment.rows(queries.get(opened[0]++ % words), limit);
                    assertThat(list.advance(list.next() + 1)).isPositive();
                    list.close();
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });
            withLists.clearsCache = true;
            assertThat(found(ranked.best(found, withLists, null, new WorstScore(), unlimited))).isEqualTo(all);
            assertThat(opened[0]).isGreaterThanOrEqualTo(found);
            assertThat(withLists.held).isLessThanOrEqualTo(withoutLists.held + counted[0]);
        }
    }

    /**
     * A search that goes through one path after the other holds the lists of one of them.
     */
    @Test
    public void testChunksOfASearchOfOnePath() throws Exception
    {
        assumeTrue(way == Way.CACHED);
        int rows = 20_000;
        TextPaths paths = Texts.paths("whitespace", "a", "b");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
        {
            String text = IntStream.range(0, 40).filter(word -> random.nextInt(4) == 0).mapToObj(word -> " co" + word).collect(Collectors.joining());
            batch.add(row, Texts.document(paths, "{\"a\": \"every" + text + "\", \"b\": \"every" + text + "\"}"));
        }
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), steps -> {}), List.of(row -> row), steps -> {});
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            long ofOne = Math.max(heldBySearch(segment, paths, Map.of("a", 1f)), heldBySearch(segment, paths, Map.of("b", 1f)));
            assertThat(ofOne).isGreaterThan(40 * PAGE);
            assertThat(heldBySearch(segment, paths, Map.of("a", 1f, "b", 1f))).isLessThan(ofOne * 5 / 4);
        }
    }

    private long heldBySearch(TextSegment segment, TextPaths paths, Map<String, Float> weights) throws Exception
    {
        TextQuery query = paths.query("every co", weights, new TextQuery.Options(false, 0, 0, false, true, 100, false, 0, true));
        RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(segment), steps -> {}), false);
        long[] held = new long[1];
        segment.ranked(ranked, null, new SearchArrays()).best(segment.rows(), null, null, new WorstScore(), steps -> {
            cache.clear();
            held[0] = Math.max(held[0], BufferPools.forChunkCache().usedSizeInBytes());
        });
        return held[0];
    }

    private static List<Integer> found(ScoredRows rows) throws IOException
    {
        List<Integer> found = new ArrayList<>();
        while (rows.next())
            found.add(rows.row());
        return found;
    }

    private static final class TenthRow implements RowFilter
    {
        private final int rows;
        private final long cost;
        private final Runnable step;
        private boolean clearsCache;
        /** The most bytes of chunks after the cache was cleared. */
        private long held;

        private TenthRow(int rows, long cost, Runnable step)
        {
            this.rows = rows;
            this.cost = cost;
            this.step = step;
        }

        @Override
        public int firstRow()
        {
            return 0;
        }

        @Override
        public int endRow()
        {
            return rows;
        }

        @Override
        public long costOfRows()
        {
            return cost;
        }

        @Override
        public RowIterator rows()
        {
            return new RowIterator()
            {
                private int next = -10;

                @Override
                public int next()
                {
                    return advance(next + 10);
                }

                @Override
                public int advance(int row)
                {
                    next = (row + 9) / 10 * 10;
                    return next < rows ? next : END;
                }
            };
        }

        @Override
        public boolean isCheapToStartAgain()
        {
            return true;
        }

        @Override
        public void startAgain()
        {
        }

        @Override
        public boolean matches(int row)
        {
            step.run();
            if (clearsCache)
            {
                cache.clear();
                held = Math.max(held, BufferPools.forChunkCache().usedSizeInBytes());
            }
            return row % 10 == 0;
        }
    }

    private final class SegmentFiles implements TextFiles
    {
        private final MMapDirectory directory = new MMapDirectory(folder.newFolder().toPath());
        private final ChunkCache segmentCache;

        private SegmentFiles() throws IOException
        {
            this(cache);
        }

        private SegmentFiles(ChunkCache segmentCache) throws IOException
        {
            this.segmentCache = segmentCache;
        }

        @Override
        public IndexOutput create(String name) throws IOException
        {
            return directory.createOutput(name, IOContext.DEFAULT);
        }

        @Override
        public IndexInput open(String name) throws IOException
        {
            return TextInputTest.this.open(name, new File(directory.getDirectory().resolve(name)), segmentCache);
        }

        @Override
        public IndexInput openWhole(String name) throws IOException
        {
            return open(name);
        }

        @Override
        public Ahead openAhead(String name)
        {
            return new Ahead()
            {
                @Override
                public void ask(long from, long to)
                {
                }

                @Override
                public long length()
                {
                    return directory.getDirectory().resolve(name).toFile().length();
                }
            };
        }

        @Override
        public void sync(String name)
        {
        }
    }

    private void assertNextBytes(List<IndexInput> inputs, List<Integer> places) throws IOException
    {
        for (int i = 0; i < 5; i++)
        {
            int number = random.nextInt(inputs.size());
            int place = places.get(number);
            if (place + 9 > bytes.length || random.nextInt(4) == 0)
            {
                place = random.nextInt(bytes.length - 9);
                inputs.get(number).seek(place);
            }
            assertThat(inputs.get(number).readByte()).isEqualTo(bytes[place]);
            assertThat(inputs.get(number).readLong()).isEqualTo(new ByteArrayDataInput(bytes, place + 1, 8).readLong());
            places.set(number, place + 9);
        }
    }

    @Test
    public void testWholeFilePastTheCache() throws Exception
    {
        write(200_000);
        try (TextInput input = open())
        {
            input.readByte();
            input.seek(0);
            long before = BufferPools.forChunkCache().usedSizeInBytes();
            assertRandomReads(input.whole(), random, 20_000);
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isEqualTo(before);
        }
    }

    @Test
    public void testThreadsWithTheirClones() throws Exception
    {
        ExecutorService threads = Executors.newFixedThreadPool(4);
        try (TextInput input = open())
        {
            List<Future<?>> reads = new ArrayList<>();
            for (int thread = 0; thread < 4; thread++)
            {
                TextInput clone = input.clone();
                Random ofThread = new Random(thread);
                reads.add(threads.submit(() -> {
                    assertRandomReads(clone, ofThread, 20_000);
                    return null;
                }));
            }
            for (Future<?> read : reads)
                read.get();
        }
        finally
        {
            threads.shutdownNow();
        }
    }

    private void assertRandomReads(TextInput first, Random random, int reads) throws IOException
    {
        List<IndexInput> inputs = new ArrayList<>(List.of(first));
        List<byte[]> contents = new ArrayList<>(List.of(bytes));
        List<ByteArrayDataInput> expected = new ArrayList<>(List.of(new ByteArrayDataInput(bytes)));
        for (int i = 0; i < reads; i++)
        {
            int number = random.nextInt(inputs.size());
            IndexInput input = inputs.get(number);
            byte[] content = contents.get(number);
            ByteArrayDataInput right = expected.get(number);
            assertThat(input.length()).isEqualTo(content.length);
            assertThat(input.getFilePointer()).isEqualTo(right.getPosition());
            int left = content.length - right.getPosition();
            // often over the end of a page
            int place = Math.min(content.length, Math.max(0, random.nextInt(content.length / PAGE + 1) * PAGE - random.nextInt(10)));
            switch (random.nextInt(9))
            {
                case 0:
                    input.seek(place);
                    right.setPosition(place);
                    break;
                case 1:
                    if (left >= 1)
                        assertThat(input.readByte()).isEqualTo(right.readByte());
                    break;
                case 2:
                    if (left >= 2)
                        assertThat(input.readShort()).isEqualTo(right.readShort());
                    break;
                case 3:
                    if (left >= 4)
                        assertThat(input.readInt()).isEqualTo(right.readInt());
                    break;
                case 4:
                    if (left >= 8)
                        assertThat(input.readLong()).isEqualTo(right.readLong());
                    break;
                case 5:
                    byte[] some = new byte[random.nextInt(left + 1)];
                    byte[] same = new byte[some.length];
                    input.readBytes(some, 0, some.length);
                    right.readBytes(same, 0, same.length);
                    assertThat(some).isEqualTo(same);
                    break;
                case 6:
                    long[] longs = new long[random.nextInt(left / 8 + 1)];
                    long[] sameLongs = new long[longs.length];
                    input.readLongs(longs, 0, longs.length);
                    for (int j = 0; j < longs.length; j++)
                        sameLongs[j] = right.readLong();
                    assertThat(longs).isEqualTo(sameLongs);
                    break;
                case 7:
                    if (place + 8 <= content.length)
                    {
                        RandomAccessInput any = (RandomAccessInput) input;
                        ByteArrayDataInput there = new ByteArrayDataInput(content, place, 8);
                        assertThat(any.readLong(place)).isEqualTo(there.readLong());
                        there.reset(content, place, 8);
                        assertThat(any.readInt(place)).isEqualTo(there.readInt());
                        there.reset(content, place, 8);
                        assertThat(any.readShort(place)).isEqualTo(there.readShort());
                        assertThat(any.readByte(place)).isEqualTo(content[place]);
                    }
                    break;
                default:
                    if (inputs.size() > 20)
                        break;
                    boolean isClone = random.nextBoolean();
                    int length = random.nextInt(content.length - place + 1);
                    inputs.add(isClone ? input.clone() : input.slice("part", place, length));
                    contents.add(isClone ? content : Arrays.copyOfRange(content, place, place + length));
                    expected.add(new ByteArrayDataInput(contents.get(contents.size() - 1)));
                    if (isClone)
                        expected.get(expected.size() - 1).setPosition(right.getPosition());
            }
        }
    }

    @Test
    public void testEnds() throws Exception
    {
        try (TextInput input = open())
        {
            for (IndexInput part : List.of(input, input.clone(), input.slice("part", 10, 2 * PAGE), input.slice("part", 10, 2 * PAGE).slice("part of it", 5, 20)))
            {
                long end = part.length();
                part.seek(end - 3);
                assertThatExceptionOfType(EOFException.class).isThrownBy(part::readInt);
                assertThatExceptionOfType(EOFException.class).isThrownBy(part::readLong);
                assertThatExceptionOfType(EOFException.class).isThrownBy(() -> part.readBytes(new byte[4], 0, 4));
                assertThatExceptionOfType(EOFException.class).isThrownBy(() -> part.readLongs(new long[1], 0, 1));
                part.readBytes(new byte[3], 0, 3);
                assertThat(part.getFilePointer()).isEqualTo(end);
                assertThatExceptionOfType(EOFException.class).isThrownBy(part::readByte);
                assertThatExceptionOfType(EOFException.class).isThrownBy(() -> part.seek(end + 1));
                assertThatIllegalArgumentException().isThrownBy(() -> part.seek(-1));
                assertThatExceptionOfType(EOFException.class).isThrownBy(() -> ((RandomAccessInput) part).readShort(end - 1));
                assertThatIllegalArgumentException().isThrownBy(() -> ((RandomAccessInput) part).readByte(-1));
                assertThatIllegalArgumentException().isThrownBy(() -> part.slice("too long", 1, end));
                assertThatIllegalArgumentException().isThrownBy(() -> part.slice("negative", -1, 1));
                assertThatIllegalArgumentException().isThrownBy(() -> part.slice("negative", 1, -1));
                assertThatIllegalArgumentException().isThrownBy(() -> part.slice("overflow", 1, Long.MAX_VALUE));
                assertThat(part.slice("empty", end, 0).length()).isZero();
            }
        }
    }

    /**
     * As a damaged file does, whose length was compared when it was opened.
     */
    @Test
    public void testFileThatBecomesShorter() throws Exception
    {
        assumeTrue("The system ends the read of a mapped file", way != Way.MAPPED);
        try (TextInput input = open())
        {
            Files.write(file.toPath(), Arrays.copyOf(bytes, PAGE + 10));
            input.seek(PAGE + 9);
            assertThat(input.readByte()).isEqualTo(bytes[PAGE + 9]);
            assertThatExceptionOfType(EOFException.class).isThrownBy(input::readByte);
            input.seek(3 * PAGE);
            assertThatExceptionOfType(EOFException.class).isThrownBy(input::readByte);
        }
    }

    @Test
    public void testClosedFile() throws Exception
    {
        TextInput input = open();
        TextInput clone = input.clone();
        TextInput slice = input.slice("part", PAGE, PAGE);
        // it is that of all
        clone.close();
        slice.close();
        assertThat(input.readByte()).isEqualTo(bytes[0]);
        input.close();
        input.close();
        assertThatExceptionOfType(AlreadyClosedException.class).isThrownBy(clone::readByte);
        assertThatExceptionOfType(AlreadyClosedException.class).isThrownBy(slice::readByte);
        input.seek(2 * PAGE);
        assertThatExceptionOfType(AlreadyClosedException.class).isThrownBy(input::readByte);

        file.delete();
        assertThatExceptionOfType(NoSuchFileException.class).isThrownBy(this::open);
    }

    /**
     * A segment is built again under the names of a damaged one.
     */
    @Test
    public void testAnotherFileWithTheName() throws Exception
    {
        for (int i = 0; i < 3; i++)
        {
            try (TextInput input = open())
            {
                byte[] read = new byte[bytes.length];
                input.readBytes(read, 0, read.length);
                assertThat(read).isEqualTo(bytes);
            }
            write(3 * PAGE + i);
        }
    }

    /**
     * Nobody closes clones, so they must not keep chunks.
     */
    @Test
    public void testClonesKeepNoChunks() throws Exception
    {
        cache.clear();
        long before = BufferPools.forChunkCache().usedSizeInBytes() + BufferPools.forNetworking().usedSizeInBytes();
        List<TextInput> clones = new ArrayList<>();
        try (TextInput input = open())
        {
            for (int i = 0; i < 100; i++)
            {
                TextInput clone = input.clone();
                clone.seek(random.nextInt(bytes.length));
                clone.readByte();
                clones.add(clone);
            }
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes() + BufferPools.forNetworking().usedSizeInBytes()).isEqualTo(before);
        assertThat(clones).hasSize(100);
    }

    /**
     * Sequential posting reads in {@link RowsOfWords} (more than 6 external terms) and {@link TextSearch#searchRows}
     * reuse or release their cursors rather than pinning one cache chunk per term.
     */
    @Test
    public void testSequentialPostingReadsDoNotPinChunks() throws Exception
    {
        int rows = 12_000;
        int termCount = 24;
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
            batch.add(row, Texts.document(paths, "{\"a\": \"pre" + (row % termCount) + " x" + (row % 7) + "\"}"));
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            TextQuery prefixQuery = paths.query("pre", Map.of("a", 1f), Texts.options(false, 0, true));
            long[] counted = new long[1];
            SearchLimit trackHeld = new SearchLimit()
            {
                @Override
                public void spend(int steps)
                {
                }

                @Override
                public void hold(Object of, Object part, long bytes)
                {
                    counted[0] = Math.max(counted[0], bytes);
                }
            };
            long held = 0;
            int seen = 0;
            try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                RowIterator matches = segment.rows(prefixQuery, trackHeld);
                for (int row = matches.next(); row != RowIterator.END; row = matches.next())
                {
                    seen++;
                    if ((seen & 255) == 0)
                    {
                        cache.clear();
                        held = Math.max(held, BufferPools.forChunkCache().usedSizeInBytes());
                    }
                }
                matches.close();
            }
            assertThat(seen).isEqualTo(rows);
            if (way == Way.CACHED)
                assertThat(held).isPositive().isLessThanOrEqualTo(counted[0]);

            // searchRows via maxOpenLists() == 1 reads each external list and length reader sequentially
            RankedText ranked = RankedText.of(prefixQuery, TextStatistics.of(prefixQuery, List.of(segment), unlimited), true);
            SearchLimit oneOpenList = new SearchLimit()
            {
                @Override
                public void spend(int steps)
                {
                }

                @Override
                public int maxOpenLists()
                {
                    return 1;
                }
            };
            TenthRow filter = new TenthRow(rows, rows / 10, () -> {});
            filter.clearsCache = true;
            assertThat(found(segment.ranked(ranked, null, new SearchArrays()).best(20, filter, null, new WorstScore(), oneOpenList))).hasSize(20);
            if (way == Way.CACHED)
                assertThat(filter.held).isLessThanOrEqualTo(4L * chunkBytes);
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
        }
    }

    /**
     * Exercises zero-copy {@link TextInput} posting, skip-directory, coarse-impact, and dictionary paths across
     * singleton, inline, block, skip-group, and coarse-level boundaries.
     */
    @Test
    public void testListSizeAndSkipBoundariesOverTextInput() throws Exception
    {
        int rows = 8500;
        int[] sizes = { 1, 2, 127, 128, 129, 255, 256, 257, 1024, 1025, 2047, 2048, 2049, 8192, 8193 };
        Random r = new Random(19);
        TextPaths paths = Texts.paths("whitespace", "a");
        StringBuilder[] builders = new StringBuilder[rows];
        for (int row = 0; row < rows; row++)
            builders[row] = new StringBuilder("pad".repeat(1 + r.nextInt(25)) + " u" + row);
        builders[0].append(" only0");
        builders[rows - 1].append(" onlylast");

        Map<String, List<int[]>> expectedPostings = new LinkedHashMap<>();
        expectedPostings.put("only0", List.of(new int[]{ 0, 1 }));
        expectedPostings.put("onlylast", List.of(new int[]{ rows - 1, 1 }));
        for (int size : sizes)
        {
            String term = "sz" + size;
            List<int[]> postings = new ArrayList<>(size);
            int start = (size & 1) == 1 ? 0 : 1;
            for (int i = 0; i < size; i++)
            {
                int row = start + i;
                int freq = 1 + (row % 5);
                for (int f = 0; f < freq; f++)
                    builders[row].append(' ').append(term);
                postings.add(new int[]{ row, freq });
            }
            expectedPostings.put(term, postings);
        }

        TextDocument[] docs = new TextDocument[rows];
        byte[] encodedLengths = new byte[rows];
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
        {
            docs[row] = Texts.document(paths, "{\"a\": \"" + builders[row] + "\"}");
            encodedLengths[row] = docs[row].text(0).encodedLength();
            batch.add(row, docs[row]);
        }

        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths);
             TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            TextReader reader = segment.reader(rows, unlimited, SearchSteps.RANKED_ENTRY);
            int[] impactFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
            byte[] impactLengths = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
            for (Map.Entry<String, List<int[]>> e : expectedPostings.entrySet())
            {
                String term = e.getKey();
                List<int[]> postings = e.getValue();
                V10SectionB.Entry entry = reader.find(0, term.getBytes(StandardCharsets.UTF_8));
                assertThat(entry).as(term).isNotNull();
                assertThat(entry.docFreq).as(term).isEqualTo(postings.size());

                V10PostingList list = reader.entries(entry);
                int firstUpTo = list.advanceShallow(0);
                assertThat(list.impactLevelCount()).as(term).isGreaterThanOrEqualTo(1);
                assertThat(list.nextPosting()).as(term).isEqualTo(postings.get(0)[0]);
                assertThat(list.frequency()).as(term).isEqualTo(postings.get(0)[1]);
                assertThat(firstUpTo).as(term).isGreaterThanOrEqualTo(postings.get(0)[0]);
                if (postings.size() > 1)
                {
                    list.advanceShallow(postings.get(postings.size() - 1)[0]);
                    int[] freqsBefore = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
                    byte[] lensBefore = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
                    int countBefore = list.loadImpacts(0, freqsBefore, lensBefore);
                    assertThat(list.nextPosting()).as(term).isEqualTo(postings.get(1)[0]);
                    int countAfter = list.loadImpacts(0, impactFreqs, impactLengths);
                    assertThat(countAfter).as(term).isPositive().isEqualTo(countBefore);
                    assertThat(Arrays.copyOf(impactFreqs, countAfter)).as(term).isEqualTo(Arrays.copyOf(freqsBefore, countBefore));
                    assertThat(Arrays.copyOf(impactLengths, countAfter)).as(term).isEqualTo(Arrays.copyOf(lensBefore, countBefore));
                }

                V10PostingList check = reader.entries(entry);
                int target = 0;
                int postingIdx = 0;
                while (true)
                {
                    int upTo0 = check.advanceShallow(target);
                    int levels = check.impactLevelCount();
                    assertThat(levels).as(term + " at " + target).isGreaterThanOrEqualTo(1);
                    int prevUpTo = -1;
                    for (int level = 0; level < levels; level++)
                    {
                        int upTo = check.impactDocIdUpTo(level);
                        if (level == 0)
                            assertThat(upTo).as(term).isEqualTo(upTo0);
                        else
                            assertThat(upTo).as(term + " level " + level).isGreaterThanOrEqualTo(prevUpTo);
                        prevUpTo = upTo;
                        int pairCount = check.loadImpacts(level, impactFreqs, impactLengths);
                        while (postingIdx < postings.size() && postings.get(postingIdx)[0] < target)
                            postingIdx++;
                        for (int idx = postingIdx; idx < postings.size() && postings.get(idx)[0] <= upTo; idx++)
                        {
                            int row = postings.get(idx)[0];
                            int freq = postings.get(idx)[1];
                            int docLen = encodedLengths[row] & 0xFF;
                            boolean bounded = false;
                            for (int p = 0; p < pairCount; p++)
                            {
                                if (impactFreqs[p] >= freq && (impactLengths[p] & 0xFF) <= docLen)
                                {
                                    bounded = true;
                                    break;
                                }
                            }
                            assertThat(bounded).as("%s level %d target %d row %d", term, level, target, row).isTrue();
                        }
                    }
                    if (upTo0 == RowIterator.END)
                        break;
                    target = upTo0 + 1;
                }
            }

            TextQuery query = paths.query("only0 sz129 sz1025 sz8193", Map.of("a", 1f), Texts.words(false));
            RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(segment), unlimited), false);
            TextScorer scorer = new TextScorer(ranked);
            List<Integer> expectedRows = IntStream.range(0, rows)
                                                  .mapToObj(row -> new long[]{ row, Float.floatToIntBits(scorer.score(docs[row])) })
                                                  .filter(pair -> !Float.isNaN(Float.intBitsToFloat((int) pair[1])))
                                                  .sorted((a, b) -> {
                                                      int cmp = Float.compare(Float.intBitsToFloat((int) b[1]), Float.intBitsToFloat((int) a[1]));
                                                      return cmp != 0 ? cmp : Long.compare(a[0], b[0]);
                                                  })
                                                  .limit(20)
                                                  .map(pair -> (int) pair[0])
                                                  .collect(Collectors.toList());
            assertThat(found(segment.ranked(ranked, null, new SearchArrays()).best(20, null, null, new WorstScore(), unlimited))).isEqualTo(expectedRows);
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
    }

    /**
     * Random byte corruption inside {@link TextFiles#ROWS} and {@link TextFiles#WORDS} read through zero-copy
     * {@link TextInput} must either succeed or fail cleanly with {@link CorruptTextException}.
     */
    @Test
    public void testDamagedTextInputFiles() throws Exception
    {
        Random r = new Random(23);
        int rows = 3000;
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
            batch.add(row, Texts.document(paths, "{\"a\": \"x" + " y".repeat(r.nextInt(5)) + " u" + row + "\"}"));
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        TextQuery query = paths.query("x y", Map.of("a", 1f), Texts.words(false));
        RankedText ranked;
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            ranked = RankedText.of(query, TextStatistics.of(query, List.of(segment), unlimited), false);
        }

        for (String name : List.of(TextFiles.ROWS, TextFiles.WORDS))
        {
            java.nio.file.Path path = files.directory.getDirectory().resolve(name);
            byte[] original = Files.readAllBytes(path);
            int payloadLen = original.length - TextWordsWriter.DATA_HEADER_BYTES;
            int detected = 0;
            for (int round = 0; round < 120; round++)
            {
                byte[] damaged = original.clone();
                for (int j = 0; j < 12; j++)
                    damaged[TextWordsWriter.DATA_HEADER_BYTES + r.nextInt(payloadLen)] = (byte) r.nextInt(256);
                Files.write(path, damaged);
                try (TextSegment segment = TextSegment.open(files, paths))
                {
                    try
                    {
                        found(segment.ranked(ranked, null, new SearchArrays()).best(10, null, null, new WorstScore(), unlimited));
                        RowIterator it = segment.rows(query, unlimited);
                        while (it.next() != RowIterator.END)
                            ;
                        it.close();
                    }
                    catch (CorruptTextException e)
                    {
                        detected++;
                    }
                }
            }
            Files.write(path, original);
            assertThat(detected).as(name).isPositive();
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
    }

    /**
     * Partial dense paths use {@link TextLengths.PathLengths}, sparse paths share unified row decoding and search
     * across search readers and merge iterators, and releasing readers drops all chunk cache references.
     */
    @Test
    public void testPartialAndSparseLengths() throws Exception
    {
        Random r = new Random(41);
        int rows = 12_000;
        TextPaths paths = Texts.paths("whitespace", "dense90", "sparse20", "sparseConst");
        TextBatch batch = new TextBatch(paths);
        TextDocument[] docs = new TextDocument[rows];
        byte[][] expected = new byte[3][rows];
        for (int row = 0; row < rows; row++)
        {
            StringBuilder json = new StringBuilder("{");
            boolean first = true;
            if (row % 10 != 0)
            {
                String text = "common" + " d".repeat(1 + r.nextInt(12));
                json.append("\"dense90\": \"").append(text).append('"');
                first = false;
            }
            if (row % 5 == 0)
            {
                if (!first)
                    json.append(", ");
                String text = "common" + " s".repeat(1 + r.nextInt(10));
                json.append("\"sparse20\": \"").append(text).append('"');
                first = false;
            }
            if (row % 10 == 3)
            {
                if (!first)
                    json.append(", ");
                json.append("\"sparseConst\": \"common fixed\"");
            }
            json.append('}');
            docs[row] = Texts.document(paths, json.toString());
            batch.add(row, docs[row]);
            for (int p = 0; p < 3; p++)
            {
                TextDocument.Text t = docs[row].text(p);
                if (t != null)
                    expected[p][row] = t.encodedLength();
            }
        }

        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            TextReader reader = segment.reader(rows, unlimited, 0);
            try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                TextLengths.PathLengths denseBulk = reader.pathLengths(0);
                assertThat(denseBulk).isNotNull();
                assertThat(reader.pathLengths(1)).isNull();
                assertThat(reader.pathLengths(2)).isNull();

                for (int row = 0; row < rows; row++)
                    assertThat(denseBulk.of(row)).as("dense90 row %d", row).isEqualTo(expected[0][row]);
            }
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).as("denseBulk after chunks close").isZero();

            // Ascending full scan and mixed-stride lookups via Reader (with chunk release check)
            for (int p = 0; p < 3; p++)
            {
                try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
                {
                    TextLengths.Reader full = reader.lengths(p);
                    for (int row = 0; row < rows; row++)
                        assertThat(full.length(row)).as("path %d full row %d", p, row).isEqualTo(expected[p][row]);
                    full.release();

                    TextLengths.Reader jumped = reader.lengths(p);
                    int row = 0;
                    int[] strides = { 0, 1, 2, 3, 4, 5, 17, 131, 509 };
                    int s = 0;
                    while (row < rows)
                    {
                        assertThat(jumped.length(row)).as("path %d jump row %d", p, row).isEqualTo(expected[p][row]);
                        row += strides[s++ % strides.length];
                        if (s == 1 && row < rows)
                            assertThat(jumped.length(row)).as("path %d repeat row %d", p, row).isEqualTo(expected[p][row]);
                    }
                    assertThat(jumped.length(rows - 1)).isEqualTo(expected[p][rows - 1]);
                    assertThat(jumped.length(rows + 5)).isZero();
                    jumped.release();
                }
                cache.clear();
                assertThat(BufferPools.forChunkCache().usedSizeInBytes()).as("path %d after release", p).isZero();
            }

            // SourceLengths next() and advance() for merge path
            for (int p = 0; p < 3; p++)
            {
                TextSource.Lengths seq = segment.lengths(p);
                for (int row = 0; row < rows; row++)
                {
                    if (expected[p][row] == 0)
                        continue;
                    assertThat(seq.next()).as("path %d next at %d", p, row).isEqualTo(row);
                    assertThat(seq.length()).as("path %d len at %d", p, row).isEqualTo(expected[p][row]);
                }
                assertThat(seq.next()).isEqualTo(RowIterator.END);

                TextSource.Lengths adv = segment.lengths(p);
                int target = 0;
                int[] strides = { 1, 2, 4, 7, 29, 211, 701 };
                int s = 0;
                while (target < rows)
                {
                    int expectedRow = RowIterator.END;
                    for (int probe = target; probe < rows; probe++)
                    {
                        if (expected[p][probe] != 0)
                        {
                            expectedRow = probe;
                            break;
                        }
                    }
                    int got = adv.advance(target);
                    assertThat(got).as("path %d advance(%d)", p, target).isEqualTo(expectedRow);
                    if (got == RowIterator.END)
                        break;
                    assertThat(adv.length()).isEqualTo(expected[p][got]);
                    // Calling advance with target <= current returns current
                    assertThat(adv.advance(got)).isEqualTo(got);
                    target = got + strides[s++ % strides.length];
                }
                assertThat(adv.advance(rows + 10)).isEqualTo(RowIterator.END);
            }

            // Ranked search on partial dense and sparse paths matches TextScorer
            for (String field : List.of("dense90", "sparse20", "sparseConst"))
            {
                TextQuery query = paths.query("common", Map.of(field, 1f), Texts.words(false));
                RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(segment), unlimited), false);
                TextScorer scorer = new TextScorer(ranked);
                List<Integer> expectedRows = IntStream.range(0, rows)
                                                      .mapToObj(row -> new long[]{ row, Float.floatToIntBits(scorer.score(docs[row])) })
                                                      .filter(pair -> !Float.isNaN(Float.intBitsToFloat((int) pair[1])))
                                                      .sorted((a, b) -> {
                                                          int cmp = Float.compare(Float.intBitsToFloat((int) b[1]), Float.intBitsToFloat((int) a[1]));
                                                          return cmp != 0 ? cmp : Long.compare(a[0], b[0]);
                                                      })
                                                      .limit(20)
                                                      .map(pair -> (int) pair[0])
                                                      .collect(Collectors.toList());
                assertThat(found(segment.ranked(ranked, null, new SearchArrays()).best(20, null, null, new WorstScore(), unlimited)))
                          .as(field)
                          .isEqualTo(expectedRows);
            }
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
    }

    /**
     * One reader gives the lengths of rows in any order, whether a path is in all rows, in some or in none.
     */
    @Test
    public void testLengthsInAnyOrder() throws Exception
    {
        int rows = 5000;
        TextPaths paths = Texts.paths("whitespace", "all", "allOfOneLength", "few", "fewOfOneLength", "none");
        TextBatch batch = new TextBatch(paths);
        TextDocument[] docs = new TextDocument[rows];
        for (int row = 0; row < rows; row++)
        {
            String few = row % 5 == 0 ? ", \"few\": \"x" + " y".repeat(random.nextInt(9)) + "\", \"fewOfOneLength\": \"x y\"" : "";
            docs[row] = Texts.document(paths, "{\"all\": \"x" + " y".repeat(random.nextInt(9)) + "\", \"allOfOneLength\": \"x y\"" + few + '}');
            batch.add(row, docs[row]);
        }
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths);
             TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            TextReader reader = segment.reader(rows, unlimited, 0);
            for (int path = 0; path < 5; path++)
            {
                TextLengths.Reader lengths = reader.lengths(path);
                for (int i = 0; i < 3 * rows; i++)
                {
                    // each row, from the last one on and then at random
                    int row = i < rows ? rows - 1 - i : random.nextInt(rows);
                    TextDocument.Text text = docs[row].text(path);
                    assertThat(lengths.length(row)).as("path %d, row %d", path, row).isEqualTo(text == null ? 0 : text.encodedLength());
                }
            }
        }
    }

    /**
     * A search that is stopped while it looks up the rows of a filter in open lists gives back what it holds of the chunk cache.
     */
    @Test
    public void testStoppedSearchWithOpenLists() throws Exception
    {
        int rows = 40_000;
        TextPaths paths = Texts.paths("whitespace", "a", "b");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
            batch.add(row, Texts.document(paths, "{\"a\": \"x" + " y".repeat(random.nextInt(4)) + '"' + (row % 5 == 0 ? ", \"b\": \"x" + " z".repeat(random.nextInt(4)) + '"' : "") + '}'));
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            TextQuery query = paths.query("x y z", Map.of("a", 1f, "b", 1f), Texts.words(false));
            RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(segment), unlimited), false);
            SearchArrays arrays = new SearchArrays();
            TenthRow filter = new TenthRow(rows, rows / 100, () -> {});
            long[] all = new long[1];
            List<Integer> expected = found(segment.ranked(ranked, null, arrays).best(20, filter, null, new WorstScore(), steps -> all[0] += steps));
            assertThat(expected).hasSize(20);
            for (int i = 0; i < 20; i++)
            {
                long[] left = { all[0] * i / 20 };
                long[] held = new long[1];
                assertThatIllegalStateException().isThrownBy(() -> segment.ranked(ranked, null, arrays).best(20, filter, null, new WorstScore(), steps -> {
                    left[0] -= steps;
                    if (left[0] >= 0)
                        return;
                    cache.clear();
                    held[0] = BufferPools.forChunkCache().usedSizeInBytes();
                    throw new IllegalStateException("enough");
                }));
                if (way == Way.CACHED && i > 10)
                    assertThat(held[0]).as("stopped after %d of 20 parts", i).isPositive();
                cache.clear();
                assertThat(BufferPools.forChunkCache().usedSizeInBytes()).as("stopped after %d of 20 parts", i).isZero();
            }
            assertThat(found(segment.ranked(ranked, null, arrays).best(20, filter, null, new WorstScore(), unlimited))).isEqualTo(expected);
        }
    }

    /**
     * Multi-block external posting lists whose skip directory lies on another page lazily open a second cursor
     * and release both cursors on {@link V10PostingList#release()} and {@link TextInput.Chunks#close()}.
     * Multi-block lists fitting within one page keep a single cursor.
     */
    @Test
    public void testDirCursorReleasesBothCursorsBetweenReads() throws Exception
    {
        int rows = 80_000;
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
        {
            StringBuilder text = new StringBuilder();
            // Varying row gaps keep Bp128 bit-width > 0 so posting blocks span multiple 4 KiB pages before footerOffset
            if (row % 2 == 0 || row % 5 == 0 || row % 11 == 0)
                text.append("wide");
            if (row < 160)
                text.append(text.length() == 0 ? "" : " ").append("small0 small1 small2 small3");
            batch.add(row, Texts.document(paths, "{\"a\": \"" + text + "\"}"));
        }
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            TextReader reader = segment.reader(rows, unlimited, SearchSteps.RANKED_ENTRY);
            V10SectionB.Entry wideEntry = reader.find(0, "wide".getBytes(StandardCharsets.UTF_8));
            assertThat(wideEntry).isNotNull();
            assertThat(wideEntry.hasSkipTable()).isTrue();
            assertThat(PageAware.pageStart(wideEntry.blocksStart)).isNotEqualTo(PageAware.pageStart(wideEntry.footerOffset));

            V10SectionB.Entry samePageEntry = null;
            for (int i = 0; i < 4; i++)
            {
                V10SectionB.Entry candidate = reader.find(0, ("small" + i).getBytes(StandardCharsets.UTF_8));
                if (candidate != null && candidate.hasSkipTable()
                    && PageAware.pageStart(candidate.blocksStart) == PageAware.pageStart(candidate.listEnd - 1))
                {
                    samePageEntry = candidate;
                    break;
                }
            }
            assertThat(samePageEntry).isNotNull();

            // Explicit release drops both block and skip-directory cursors
            try (TextInput rowsInput = (TextInput) files.open(TextFiles.ROWS);
                 TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                V10PostingList list = V10PostingList.open(wideEntry, rowsInput, true);
                assertThat(list.advance(0)).isEqualTo(0);
                assertThat(list.advance(5_000)).isGreaterThanOrEqualTo(5_000).isLessThan(5_010);
                assertThat(list.advanceShallow(70_000)).isGreaterThanOrEqualTo(70_000);
                if (way == Way.CACHED)
                {
                    cache.clear();
                    assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isGreaterThanOrEqualTo(2L * chunkBytes);
                }
                list.release();
                cache.clear();
                assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
            }

            // Chunks.close() (forgetPage) releases both cursors without explicit list.release()
            try (TextInput rowsInput = (TextInput) files.open(TextFiles.ROWS))
            {
                try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
                {
                    V10PostingList list = V10PostingList.open(wideEntry, rowsInput, true);
                    assertThat(list.advance(0)).isEqualTo(0);
                    assertThat(list.advance(5_000)).isGreaterThanOrEqualTo(5_000).isLessThan(5_010);
                    assertThat(list.advanceShallow(70_000)).isGreaterThanOrEqualTo(70_000);
                    if (way == Way.CACHED)
                    {
                        cache.clear();
                        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isGreaterThanOrEqualTo(2L * chunkBytes);
                    }
                }
                cache.clear();
                assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();

                // Same-page multi-block list keeps a single cursor and pins at most 1 chunk
                try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
                {
                    V10PostingList list = V10PostingList.open(samePageEntry, rowsInput, true);
                    assertThat(list.advance(0)).isEqualTo(0);
                    assertThat(list.advance(140)).isEqualTo(140);
                    if (way == Way.CACHED)
                    {
                        cache.clear();
                        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isEqualTo(chunkBytes);
                    }
                }
                cache.clear();
                assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
            }
        }
    }

    /**
     * A filter keeps few of its lists open if each holds chunks, and reads the others with one cursor.
     */
    @Test
    public void testManyListsHoldFewChunks() throws Exception
    {
        assertManyListsHoldFewChunks();
    }

    @Test
    public void testManyListsHoldFewLargerChunks() throws Exception
    {
        chunkBytes = 16 * PAGE;
        assertManyListsHoldFewChunks();
    }

    private void assertManyListsHoldFewChunks() throws Exception
    {
        assumeTrue(way != Way.MAPPED);
        int rows = 60_000;
        int termCount = 40;
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
            batch.add(row, Texts.document(paths, "{\"a\": \"w" + random.nextInt(termCount) + "\"}"));
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(files, paths);
             TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            TextReader reader = segment.reader(rows, unlimited, SearchSteps.ENTRY_OF_SEVERAL);
            List<V10SectionB.Entry> terms = new ArrayList<>();
            for (int i = 0; i < termCount; i++)
            {
                V10SectionB.Entry entry = reader.find(0, ("w" + i).getBytes(StandardCharsets.UTF_8));
                terms.add(entry);
            }
            long[] counted = new long[1];
            SearchLimit limit = new SearchLimit()
            {
                @Override
                public void spend(int steps)
                {
                }

                @Override
                public long maxBytesOfOpenLists()
                {
                    return 40_000;
                }

                @Override
                public void hold(Object of, Object part, long bytes)
                {
                    counted[0] = Math.max(counted[0], bytes);
                }
            };
            cache.clear();
            long before = BufferPools.forChunkCache().usedSizeInBytes();
            HeldTerms held = new HeldTerms(segment, null, limit);
            RowsOfWords words = new RowsOfWords(rows, held);
            for (V10SectionB.Entry term : terms)
                words.add(reader, term);
            words.finish();
            RowIterator matches = words.open(reader, held, 1024);
            for (int row = 0; row < rows; row++)
                assertThat(matches.next()).isEqualTo(row);
            assertThat(matches.next()).isEqualTo(RowIterator.END);
            if (way == Way.CACHED)
            {
                cache.clear();
                assertThat(BufferPools.forChunkCache().usedSizeInBytes() - before).isLessThanOrEqualTo(counted[0]);
            }
            assertThat(counted[0]).isLessThan(16 * SearchLimit.BYTES_OF_AN_OPEN_LIST + 4L * chunkBytes + 20_000);
        }
    }

    /**
     * Searches for 200 words in 10 segments, with a chunk cache that is smaller than the lists of rows. Each list has several blocks, and some
     * have their skip directory in another chunk than the blocks.
     */
    @Test
    public void testTwoHundredWordsAcrossTenSegmentsOnSmallChunkCache() throws Exception
    {
        assumeTrue(way == Way.CACHED);
        int segmentCount = 10;
        int wordCount = 200;
        int rowsPerSegment = 4000;
        TextPaths paths = Texts.paths("whitespace", "a");
        SearchLimit unlimited = steps -> {};

        // 1 MiB for all segments
        ChunkCache smallCache = new ChunkCache(BufferPools.forChunkCache(), ChunkCache.RESERVED_POOL_SPACE_IN_MiB + 1, ChunkCacheMetrics::create);
        List<TextSegment> segments = new ArrayList<>(segmentCount);
        List<TextDocument[]> docsBySegment = new ArrayList<>(segmentCount);
        try
        {
            long bytesOfLists = 0;
            for (int seg = 0; seg < segmentCount; seg++)
            {
                TextBatch batch = new TextBatch(paths);
                TextDocument[] docs = new TextDocument[rowsPerSegment];
                for (int row = 0; row < rowsPerSegment; row++)
                {
                    StringBuilder text = new StringBuilder("ww").append(row % wordCount);
                    for (int i = 0; i < 40; i++)
                        text.append(" ww").append(random.nextInt(wordCount));
                    docs[row] = Texts.document(paths, "{\"a\": \"" + text + "\"}");
                    batch.add(row, docs[row]);
                }
                docsBySegment.add(docs);
                SegmentFiles files = new SegmentFiles(smallCache);
                TextSegmentWriter.write(files, paths, rowsPerSegment, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
                TextSegment segment = TextSegment.open(files, paths);
                segments.add(segment);
                try (IndexInput lists = files.open(TextFiles.ROWS))
                {
                    bytesOfLists += lists.length();
                }

                TextReader reader = segment.reader(rowsPerSegment, unlimited, SearchSteps.RANKED_ENTRY);
                int withDirInOtherChunk = 0;
                for (int i = 0; i < wordCount; i++)
                {
                    V10SectionB.Entry entry = reader.find(0, ("ww" + i).getBytes(StandardCharsets.UTF_8));
                    assertThat(entry.docFreq).isGreaterThan(2 * Bp128.BLOCK_SIZE);
                    if (V10PostingList.usesSeparateDirCursor(entry, chunkBytes))
                        withDirInOtherChunk++;
                }
                assertThat(withDirInOtherChunk).isGreaterThan(10);
            }
            assertThat(bytesOfLists).isGreaterThan(1 << 20);

            TextQuery query = paths.query("ww", Map.of("a", 1f), new TextQuery.Options(false, 0, 0, true, wordCount));
            TextStatistics stats = TextStatistics.of(query, segments, unlimited);
            // with ww itself, which no text has
            assertThat(stats.terms(0)).hasSize(wordCount + 1);
            RankedText ranked = RankedText.of(query, stats, false);
            TextScorer scorer = new TextScorer(ranked);

            WorstScore worst = new WorstScore();
            int totalFound = 0;
            for (int seg = 0; seg < segmentCount; seg++)
            {
                ScoredRows rows = segments.get(seg).ranked(ranked, null, new SearchArrays()).best(20, null, null, worst, unlimited);
                while (rows.next())
                {
                    assertThat(rows.score()).isEqualTo(scorer.score(docsBySegment.get(seg)[rows.row()]));
                    totalFound++;
                }
            }
            assertThat(totalFound).isGreaterThanOrEqualTo(20);
            smallCache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();

            // all segments are open at the same time
            try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "1GiB"))
            {
                assertThat(matchingRows(segments, query)).isEqualTo(segmentCount * rowsPerSegment);
            }
            smallCache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();

            try (WithProperties props = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "64KiB"))
            {
                assertThatThrownBy(() -> matchingRows(segments, query)).isInstanceOf(FilterTooLargeException.class);
            }
            smallCache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
        }
        finally
        {
            for (TextSegment seg : segments)
                seg.close();
            smallCache.close();
        }
    }

    private static int matchingRows(List<TextSegment> segments, TextQuery query) throws IOException
    {
        PageLimit limit = new PageLimit(Long.MAX_VALUE, 0);
        List<RowIterator> iterators = new ArrayList<>();
        try
        {
            int matching = 0;
            for (TextSegment segment : segments)
            {
                RowIterator rows = segment.rows(query, limit);
                iterators.add(rows);
                while (rows.next() != RowIterator.END)
                    matching++;
            }
            return matching;
        }
        finally
        {
            for (RowIterator rows : iterators)
                rows.close();
        }
    }

    /**
     * The best 200 words that match are found also when they come last in the order of their bytes, and
     * {@link PartialText} counts only its own rows.
     */
    @Test
    public void testAutomatonWalkSelectsBestLastAndPreservesPartialText() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "title", "body");
        TextBatch batch = new TextBatch(paths);
        List<String> fittingWords = new ArrayList<>();
        // 300 words within edit distance 2 of "mm0000" (spanning multiple leaf blocks), where the last 200
        // in byte order have higher docFreq than the first 100.
        for (int i = 0; i < 300; i++)
        {
            char c1 = (char) ('a' + (i / 26));
            char c2 = (char) ('a' + (i % 26));
            fittingWords.add("mm" + c1 + c2 + "00");
        }
        // Add padding words across both paths to force many leaf blocks and path boundaries
        int row = 0;
        for (int i = 0; i < 300; i++)
        {
            String w = fittingWords.get(i);
            int copies = i < 100 ? 1 : (2 + (i - 100) / 10);
            for (int c = 0; c < copies; c++)
            {
                String filler = "aa" + String.format("%04d", row) + " zz" + String.format("%04d", row);
                batch.add(row, Texts.document(paths, "{\"title\": \"" + filler + "\", \"body\": \"" + filler + ' ' + w + "\"}"));
                row++;
            }
        }
        int totalRows = row;
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, totalRows, CheckedSources.of(List.of(batch), unlimited), List.of(r -> r), unlimited);

        try (TextSegment segment = TextSegment.open(files, paths))
        {
            StringPattern fuzzy = StringPattern.fuzzy("mm0000", 2, 1);
            StringPattern wildcard = StringPattern.like("mm__00", null);
            try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                List<Expansions.Expansion> best200 = Expansions.best(fuzzy, List.of(segment.wordList(1)), 200);
                assertThat(best200).hasSize(200);
                // All 200 highest-frequency words (which come last in byte order) must be chosen
                for (Expansions.Expansion exp : best200)
                {
                    String w = new String(exp.word, StandardCharsets.UTF_8);
                    int idx = fittingWords.indexOf(w);
                    assertThat(idx).as(w).isGreaterThanOrEqualTo(100);
                }

                List<Expansions.Expansion> allWildcard = Expansions.best(wildcard, List.of(segment.wordList(1)), Integer.MAX_VALUE);
                assertThat(allWildcard).hasSize(300);

                // PartialText over rows containing only the first 100 words (lower global docFreq) must still find all of them
                int[] subsetRows = IntStream.range(0, 100).toArray();
                PartialText partial = new PartialText(segment, subsetRows, unlimited);
                List<Expansions.Expansion> partialBest = Expansions.best(fuzzy, List.of(partial.wordList(1)), 200);
                assertThat(partialBest).hasSize(100);
                for (Expansions.Expansion exp : partialBest)
                    assertThat(exp.documents).isEqualTo(1L);
            }
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
    }

    /**
     * The words that a walk through the dictionary finds are those that match one by one. They have characters of several bytes and long common
     * parts, and one of the automata has too many states for its table of ASCII transitions.
     */
    @Test
    public void testPatternsOnWordsOfManyBlocks() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a", "b", "c");
        String[] characters = { "a", "b", "c", "d", "0", "1", "\u00e9", "\u00df", "\u65e5", "\u672c", "\ud83d\ude00" };
        String[] starts = { "", "", "", "abcdabcdabcd", "abcdabcdabcdabcdabcd0", "\u65e5\u672c\u65e5\u672c\u65e5\u672c\u65e5\u672c" };
        String longWord = randomWord(characters, 64);
        List<TreeMap<String, Integer>> wordsByPath = List.of(new TreeMap<>(), new TreeMap<>(), new TreeMap<>());
        TextBatch batch = new TextBatch(paths);
        int rows = 500;
        for (int row = 0; row < rows; row++)
        {
            StringBuilder json = new StringBuilder("{");
            for (int path = 0; path < 3; path++)
            {
                Set<String> words = new TreeSet<>();
                // the blocks at the ends of the second path have words of the others too
                for (int i = path == 1 ? 40 : 1; i > 0; i--)
                    words.add(starts[random.nextInt(starts.length)] + randomWord(characters, 1 + random.nextInt(20)));
                if (row % 50 == path)
                    words.add(changed(longWord, characters, row / 50 % 4));
                json.append(path == 0 ? "" : ", ").append('"').append((char) ('a' + path)).append("\": \"").append(String.join(" ", words)).append('"');
                for (String word : words)
                    wordsByPath.get(path).merge(word, 1, Integer::sum);
            }
            batch.add(row, Texts.document(paths, json.append('}').toString()));
        }
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);

        List<StringPattern> patterns = new ArrayList<>();
        StringPattern ofLongWord = StringPattern.fuzzy(longWord, 2, 0);
        assertThat(states(ofLongWord)).isGreaterThan(2048);
        patterns.add(ofLongWord);
        // these match in most blocks
        for (String like : List.of("%a%b%", "%_\u00e9%", "_%_", "%\u65e5_", "abcdabcdabcd%_1", "_\u672c%", "\ud83d\ude00_%", "%0_1"))
            patterns.add(StringPattern.like(like, null));
        List<String> all = new ArrayList<>(wordsByPath.get(1).keySet());
        for (int i = 0; i < 40; i++)
            patterns.add(StringPattern.fuzzy(changed(all.get(random.nextInt(all.size())), characters, random.nextInt(3)), random.nextInt(3), random.nextInt(4)));

        try (TextSegment segment = TextSegment.open(files, paths);
             TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            for (int i = 0; i < patterns.size(); i++)
            {
                StringPattern pattern = patterns.get(i);
                for (int path = 0; path < 3; path++)
                {
                    Map<String, Long> expected = new TreeMap<>();
                    for (Map.Entry<String, Integer> word : wordsByPath.get(path).entrySet())
                    {
                        if (pattern.matches(word.getKey().getBytes(StandardCharsets.UTF_8)))
                            expected.put(word.getKey(), (long) word.getValue());
                    }
                    Map<String, Long> found = new TreeMap<>();
                    for (Expansions.Expansion expansion : Expansions.best(pattern, List.of(segment.wordList(path)), Integer.MAX_VALUE))
                        assertThat(found.put(new String(expansion.word, StandardCharsets.UTF_8), expansion.documents)).isNull();
                    assertThat(found).as("pattern %d, path %d", i, path).isEqualTo(expected);
                }
            }
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
    }

    private String randomWord(String[] characters, int length)
    {
        StringBuilder word = new StringBuilder();
        for (int i = 0; i < length; i++)
            word.append(characters[random.nextInt(characters.length)]);
        return word.toString();
    }

    private String changed(String word, String[] characters, int changes)
    {
        int[] changed = word.codePoints().toArray();
        for (int i = 0; i < changes; i++)
            changed[random.nextInt(changed.length)] = characters[random.nextInt(characters.length)].codePointAt(0);
        return new String(changed, 0, Math.min(StringPattern.MAX_WORD_CHARACTERS, changed.length));
    }

    private static int states(StringPattern pattern)
    {
        Set<Integer> states = new HashSet<>(List.of(pattern.start()));
        ArrayDeque<Integer> next = new ArrayDeque<>(states);
        while (!next.isEmpty())
        {
            int state = next.remove();
            for (int b = 0; b < 256; b++)
            {
                int to = pattern.step(state, (byte) b);
                if (to != StringPattern.NONE && states.add(to))
                    next.add(to);
            }
        }
        return states.size();
    }

    /**
     * A walk for a pattern can be stopped while it looks for the blocks. It hasn't read the words then, and has given the chunks of the tree back.
     */
    @Test
    public void testPatternWalkThatIsStopped() throws Exception
    {
        assumeTrue(way == Way.CACHED);
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        String[] characters = "0123456789abcdef".split("");
        int rows = 150;
        for (int row = 0; row < rows; row++)
        {
            StringBuilder text = new StringBuilder();
            for (int i = 0; i < 400; i++)
                text.append(randomWord(characters, 100)).append(' ');
            batch.add(row, Texts.document(paths, "{\"a\": \"" + text + "\"}"));
        }
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        File tree = new File(files.directory.getDirectory().resolve(TextFiles.TREE));
        File words = new File(files.directory.getDirectory().resolve(TextFiles.WORDS));
        assertThat(tree.length()).isGreaterThan(2 * PAGE);

        StringPattern pattern = StringPattern.fuzzy("0123456789", 2, 0);
        try (TextSegment segment = TextSegment.open(files, paths);
             TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            int[] calls = new int[1];
            assertThat(segment.wordList(0).startMatching(pattern, steps -> ++calls[0] < 3)).isFalse();
            assertThat(calls[0]).isEqualTo(3);
            assertThat(cache.sizeOfFile(tree)).isPositive();
            assertThat(cache.sizeOfFile(words)).isZero();
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();

            int[] spent = new int[1];
            SearchLimit limit = steps -> {
                spent[0] += steps;
                if (spent[0] >= 4096)
                    throw new IllegalStateException("too many steps");
            };
            LimitedWords limited = new LimitedWords(segment.wordList(0), new LimitedWords.Steps(limit, false));
            assertThatIllegalStateException().isThrownBy(() -> Expansions.best(pattern, List.of(limited), 200));
            assertThat(cache.sizeOfFile(words)).isZero();
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
        }
    }

    /**
     * Sorted exact lookups stay in the cached leaf block without re-walking the upper trie, handle cross-block,
     * single-entry, backward, boundary, and absent keys across paths, and release all cached chunks when a search ends.
     */
    @Test
    public void testLookupReusesLastLeafBlock() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a", "b");
        TextBatch batch = new TextBatch(paths);
        int termsPerPath = 15_000;
        int wordsPerRow = 100;
        int rows = termsPerPath / wordsPerRow;
        String suffix = "x".repeat(110);
        List<String> wordsA = new ArrayList<>(termsPerPath);
        List<String> wordsB = new ArrayList<>(termsPerPath);
        for (int row = 0; row < rows; row++)
        {
            StringBuilder a = new StringBuilder();
            StringBuilder b = new StringBuilder();
            for (int j = 0; j < wordsPerRow; j++)
            {
                int i = row * wordsPerRow + j;
                String wa = String.format("a%05d", i * 2) + suffix;
                String wb = String.format("b%05d", i * 2) + suffix;
                wordsA.add(wa);
                wordsB.add(wb);
                if (j > 0)
                {
                    a.append(' ');
                    b.append(' ');
                }
                a.append(wa);
                b.append(wb);
            }
            batch.add(row, Texts.document(paths, "{\"a\": \"" + a + "\", \"b\": \"" + b + "\"}"));
        }
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        File treeFile = new File(files.directory.getDirectory().resolve(TextFiles.TREE));
        assertThat(treeFile.length()).isGreaterThan(PAGE);

        try (TextSegment segment = TextSegment.open(files, paths))
        {
            TextWordsReader.Lookup lookup = segment.words().newLookup();
            int[] treeLoads = new int[1];
            int[] wordsLoads = new int[1];
            TextInput.Probe countLoads = (name, place, isLoaded) -> {
                if (name.equals(TextFiles.TREE))
                    treeLoads[0]++;
                else if (name.equals(TextFiles.WORDS))
                    wordsLoads[0]++;
                return true;
            };

            try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                TextInput.setProbe(countLoads);
                try
                {
                    // Sorted forward lookups across all 30,000 terms of path 0 and path 1 (spanning multiple leaf blocks)
                    for (int i = 0; i < termsPerPath; i++)
                    {
                        byte[] keyA = wordsA.get(i).getBytes(StandardCharsets.UTF_8);
                        V10SectionB.Entry entry = lookup.find(0, keyA);
                        assertThat(entry).as(wordsA.get(i)).isNotNull();
                        assertThat(entry.docFreq).isEqualTo(1);
                        assertThat(lookup.documents(0, keyA)).isEqualTo(1L);
                    }
                    for (int i = 0; i < termsPerPath; i++)
                    {
                        byte[] keyB = wordsB.get(i).getBytes(StandardCharsets.UTF_8);
                        V10SectionB.Entry entry = lookup.find(1, keyB);
                        assertThat(entry).as(wordsB.get(i)).isNotNull();
                        assertThat(entry.docFreq).isEqualTo(1);
                        assertThat(lookup.documents(1, keyB)).isEqualTo(1L);
                    }
                    int forwardTreeLoads = treeLoads[0];
                    // Multi-block sorted scan of 30,000 words walks the upper trie only on block transitions
                    assertThat(forwardTreeLoads).isPositive();
                    assertThat(forwardTreeLoads).isLessThan(termsPerPath / 4);
                    assertThat(wordsLoads[0]).isPositive();

                    // Keys after the last block return absent with zero tree or words loads
                    treeLoads[0] = 0;
                    wordsLoads[0] = 0;
                    byte[] afterLast = "zzzzzz".getBytes(StandardCharsets.UTF_8);
                    for (int i = 0; i < 64; i++)
                    {
                        assertThat(lookup.find(1, afterLast)).isNull();
                        assertThat(lookup.documents(1, afterLast)).isZero();
                    }
                    assertThat(treeLoads[0]).isZero();
                    assertThat(wordsLoads[0]).isZero();

                    // Backward jump to the first block, second hit caches block 0, then keys before it hit zero loads
                    byte[] firstKey = wordsA.get(0).getBytes(StandardCharsets.UTF_8);
                    assertThat(lookup.find(0, firstKey)).isNotNull();
                    assertThat(lookup.documents(0, firstKey)).isEqualTo(1L);
                    treeLoads[0] = 0;
                    wordsLoads[0] = 0;
                    byte[] beforeFirst = "00000".getBytes(StandardCharsets.UTF_8);
                    for (int i = 0; i < 64; i++)
                    {
                        assertThat(lookup.find(0, beforeFirst)).isNull();
                        assertThat(lookup.documents(0, beforeFirst)).isZero();
                    }
                    assertThat(treeLoads[0]).isZero();
                    assertThat(wordsLoads[0]).isZero();

                    // Absent keys inside cached block 0 and unsorted jumps across blocks match fresh lookups
                    for (int i : new int[]{ 0, 1, 17, 500, 7500, 14_999 })
                    {
                        byte[] missingA = (String.format("a%05d", i * 2 + 1) + suffix).getBytes(StandardCharsets.UTF_8);
                        assertThat(lookup.find(0, missingA)).isNull();
                        assertThat(lookup.documents(0, missingA)).isZero();
                        byte[] presentB = wordsB.get(i).getBytes(StandardCharsets.UTF_8);
                        assertThat(lookup.find(1, presentB)).isNotNull();
                        assertThat(lookup.documents(1, presentB)).isEqualTo(1L);
                    }
                }
                finally
                {
                    TextInput.setProbe(null);
                }
            }
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
        }

        // Single-entry leaf block (129 terms: 128 in block 0, 1 in block 1) and single-block dictionaries
        TextPaths singleEntryPaths = Texts.paths("whitespace", "a");
        TextBatch singleEntryBatch = new TextBatch(singleEntryPaths);
        StringBuilder oneEntryWords = new StringBuilder();
        List<String> blockTerms = new ArrayList<>(129);
        for (int i = 0; i < 129; i++)
        {
            String w = String.format("w%04d", i * 2);
            blockTerms.add(w);
            if (i > 0)
                oneEntryWords.append(' ');
            oneEntryWords.append(w);
        }
        singleEntryBatch.add(0, Texts.document(singleEntryPaths, "{\"a\": \"" + oneEntryWords + "\"}"));
        SegmentFiles singleEntryFiles = new SegmentFiles();
        TextSegmentWriter.write(singleEntryFiles, singleEntryPaths, 1, CheckedSources.of(List.of(singleEntryBatch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment segment = TextSegment.open(singleEntryFiles, singleEntryPaths);
             TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            assertThat(segment.words().wordReaderCount()).isEqualTo(2);
            TextWordsReader.Lookup lookup = segment.words().newLookup();
            byte[] lastTerm = blockTerms.get(128).getBytes(StandardCharsets.UTF_8);
            // Two lookups on the single-entry last block trigger bounds caching for entryCount == 1
            assertThat(lookup.find(0, lastTerm)).isNotNull();
            assertThat(lookup.documents(0, lastTerm)).isEqualTo(1L);
            assertThat(lookup.find(0, lastTerm)).isNotNull();
            assertThat(lookup.find(0, "w9999".getBytes(StandardCharsets.UTF_8))).isNull();
            assertThat(lookup.find(0, "w0255".getBytes(StandardCharsets.UTF_8))).isNull();
            assertThat(lookup.find(0, blockTerms.get(127).getBytes(StandardCharsets.UTF_8))).isNotNull();
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();

        // Empty and single-block segments behave identically with Lookup
        SegmentFiles emptyFiles = new SegmentFiles();
        TextSegmentWriter.write(emptyFiles, singleEntryPaths, 0, CheckedSources.of(List.of(), unlimited), List.of(), unlimited);
        try (TextSegment empty = TextSegment.open(emptyFiles, singleEntryPaths);
             TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            TextWordsReader.Lookup emptyLookup = empty.words().newLookup();
            assertThat(emptyLookup.find(0, "any".getBytes(StandardCharsets.UTF_8))).isNull();
            assertThat(emptyLookup.documents(0, "any".getBytes(StandardCharsets.UTF_8))).isZero();
        }
        TextBatch singleBatch = new TextBatch(singleEntryPaths);
        singleBatch.add(0, Texts.document(singleEntryPaths, "{\"a\": \"beta delta\"}"));
        SegmentFiles singleFiles = new SegmentFiles();
        TextSegmentWriter.write(singleFiles, singleEntryPaths, 1, CheckedSources.of(List.of(singleBatch), unlimited), List.of(row -> row), unlimited);
        try (TextSegment single = TextSegment.open(singleFiles, singleEntryPaths);
             TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            TextWordsReader.Lookup singleLookup = single.words().newLookup();
            assertThat(singleLookup.find(0, "alpha".getBytes(StandardCharsets.UTF_8))).isNull();
            assertThat(singleLookup.find(0, "beta".getBytes(StandardCharsets.UTF_8))).isNotNull();
            assertThat(singleLookup.documents(0, "beta".getBytes(StandardCharsets.UTF_8))).isEqualTo(1L);
            assertThat(singleLookup.find(0, "gamma".getBytes(StandardCharsets.UTF_8))).isNull();
            assertThat(singleLookup.find(0, "delta".getBytes(StandardCharsets.UTF_8))).isNotNull();
            assertThat(singleLookup.find(0, "omega".getBytes(StandardCharsets.UTF_8))).isNull();
        }
        cache.clear();
        assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
    }

    /**
     * A reusable {@link TextWordsReader.Lookup} drops its upper-trie {@code FloorWalker} buffer after each lookup,
     * so subsequent lookups rebuffer safely after {@link TextInput.Chunks#close()} frees and overwrites off-heap
     * chunk buffers, as well as in copy-buffer mode outside a search.
     */
    @Test
    public void testFloorWalkerInvalidatesAcrossChunksCloseAndCopyMode() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a");
        TextBatch batch = new TextBatch(paths);
        int terms = 30_000;
        int wordsPerRow = 100;
        int rows = terms / wordsPerRow;
        String suffix = "y".repeat(90);
        List<String> words = new ArrayList<>(terms);
        for (int row = 0; row < rows; row++)
        {
            StringBuilder text = new StringBuilder();
            for (int j = 0; j < wordsPerRow; j++)
            {
                int idx = row * wordsPerRow + j;
                String w = String.format("%08x%08x_%05d", idx * 0x9e3779b1, idx * 0x85ebca6b, idx) + suffix;
                words.add(w);
                if (j > 0)
                    text.append(' ');
                text.append(w);
            }
            batch.add(row, Texts.document(paths, "{\"a\": \"" + text + "\"}"));
        }
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);
        File treeFile = new File(files.directory.getDirectory().resolve(TextFiles.TREE));
        assertThat(treeFile.length()).isGreaterThan(PAGE);

        try (TextSegment segment = TextSegment.open(files, paths))
        {
            TextWordsReader.Lookup lookup = segment.words().newLookup();
            int[] sample = { 0, 500, 6_000, 15_000, 24_000, terms - 1 };

            // First search loads tree pages via ChunkCache
            try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                for (int idx : sample)
                    assertThat(lookup.find(0, words.get(idx).getBytes(StandardCharsets.UTF_8))).isNotNull();
            }

            // Clear chunk cache and overwrite pooled off-heap buffers to expose any stale FloorWalker buffer
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
            if (way == Way.CACHED)
            {
                ByteBuffer[] scrub = new ByteBuffer[24];
                for (int i = 0; i < scrub.length; i++)
                {
                    scrub[i] = BufferPools.forChunkCache().getAtLeast(chunkBytes, BufferType.OFF_HEAP);
                    while (scrub[i].hasRemaining())
                        scrub[i].put((byte) 0x5A);
                }
                for (ByteBuffer buf : scrub)
                    BufferPools.forChunkCache().put(buf);
            }

            // Lookups outside chunksOfSearch() (copy-buffer mode) and in a new search rebuffer safely
            for (int i = sample.length - 1; i >= 0; i--)
            {
                byte[] key = words.get(sample[i]).getBytes(StandardCharsets.UTF_8);
                assertThat(lookup.find(0, key)).isNotNull();
                assertThat(lookup.documents(0, key)).isEqualTo(1L);
            }
            try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                for (int idx : sample)
                {
                    byte[] key = words.get(idx).getBytes(StandardCharsets.UTF_8);
                    assertThat(lookup.find(0, key)).isNotNull();
                    assertThat(lookup.documents(0, key)).isEqualTo(1L);
                }
            }
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
        }
    }

    /**
     * Multi-page skip directory scans keep directory page loads bounded per unique page across sequential and
     * far-jump access (>128 groups), preserve exact impact levels and Pareto bounds before and after
     * {@link V10PostingList#advanceShallow}, detect corruption in deferred coarse levels, and account for
     * miss-filled group window bytes in {@link HeldTerms}.
     */
    @Test
    public void testSkipDirectoryWindowsAndDeferredCoarseLevels() throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a");
        // 135 groups (1,080 blocks, 138,240 rows) exceed 128 groups and span multiple 4 KiB directory pages
        int groups = 135;
        int rows = groups * V10Bm25Impacts.SKIP_FANOUT * Bp128.BLOCK_SIZE;
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
        {
            StringBuilder text = new StringBuilder("common");
            int extra = row % 5;
            for (int f = 0; f < extra; f++)
                text.append(" common");
            int pad = (row * 7) % 13;
            for (int p = 0; p < pad; p++)
                text.append(" p").append(p);
            batch.add(row, Texts.document(paths, "{\"a\": \"" + text + "\"}"));
        }
        SearchLimit unlimited = steps -> {};
        SegmentFiles files = new SegmentFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), unlimited), List.of(row -> row), unlimited);

        try (TextSegment segment = TextSegment.open(files, paths))
        {
            V10SectionB.Entry entry = segment.reader(rows, unlimited, SearchSteps.RANKED_ENTRY)
                                             .find(0, "common".getBytes(StandardCharsets.UTF_8));
            assertThat(entry).isNotNull();
            assertThat(entry.docFreq).isEqualTo(rows);
            assertThat(entry.listEnd - entry.footerOffset).isGreaterThan(3L * PAGE);

            // HeldTerms accounts for miss-filled group windows on multi-page directories (160 + (64 + 64 + 65) * 4 = 932 bytes)
            HeldTerms held = new HeldTerms(segment, null, unlimited);
            if (way == Way.MAPPED)
            {
                assertThat(segment.bytesOfPagePart()).isZero();
                assertThat(held.bytesOfList(entry, true)).isEqualTo(SearchLimit.BYTES_OF_AN_OPEN_LIST);
            }
            else
            {
                assertThat(segment.bytesOfPagePart()).isEqualTo(segment.bytesOfReader());
                assertThat(held.bytesOfList(entry, true))
                    .isEqualTo(SearchLimit.BYTES_OF_AN_OPEN_LIST + 2L * segment.bytesOfReader() + 932L);
            }

            // Checked mapped files return pages in parts and account for group windows without charging chunk buffers
            PageCheck acceptAll = new PageCheck()
            {
                @Override
                public boolean fits(long position, ByteBuffer pages)
                {
                    return true;
                }

                @Override
                public CorruptSSTableException damaged(long position)
                {
                    return new CorruptSSTableException(new IOException("damaged"), "");
                }
            };
            TextFiles checkedMappedFiles = new TextFiles()
            {
                @Override
                public IndexOutput create(String name)
                {
                    throw new UnsupportedOperationException();
                }

                @Override
                public IndexInput open(String name) throws IOException
                {
                    File f = new File(files.directory.getDirectory().resolve(name));
                    return TextInput.open(name, new FileHandle.Builder(f).mmapped(true).comparePages(acceptAll).complete());
                }

                @Override
                public IndexInput openWhole(String name) throws IOException
                {
                    return ((TextInput) open(name)).whole();
                }

                @Override
                public Ahead openAhead(String name) throws IOException
                {
                    return files.openAhead(name);
                }

                @Override
                public void sync(String name) throws IOException
                {
                    files.sync(name);
                }
            };
            try (TextSegment checkedSegment = TextSegment.open(checkedMappedFiles, paths))
            {
                assertThat(checkedSegment.bytesOfReader()).isZero();
                assertThat(checkedSegment.bytesOfPagePart()).isEqualTo(PAGE);
                assertThat(new HeldTerms(checkedSegment, null, unlimited).bytesOfList(entry, true))
                    .isEqualTo(SearchLimit.BYTES_OF_AN_OPEN_LIST + 932L);
            }

            Set<Long> uniqueDirPages = new HashSet<>();
            int[] dirLoads = new int[1];
            TextInput.Probe countDir = (name, place, isLoaded) -> {
                if (name.equals(TextFiles.ROWS) && place >= entry.footerOffset && place < entry.listEnd)
                {
                    dirLoads[0]++;
                    uniqueDirPages.add(PageAware.pageStart(place));
                }
                return true;
            };

            // Full shallow + impact + advance scan across all 135 groups (WindowScorer pattern)
            int[] impFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
            byte[] impLens = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
            int[] refFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
            byte[] refLens = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
            try (TextInput rowsIn = (TextInput) files.open(TextFiles.ROWS);
                 TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                // impactLevelCount() matches before and after advanceShallow() once the directory is loaded
                V10PostingList levelCheck = V10PostingList.open(entry, rowsIn, true);
                assertThat(levelCheck.advance(Bp128.BLOCK_SIZE)).isEqualTo(Bp128.BLOCK_SIZE);
                int levelsBeforeShallow = levelCheck.impactLevelCount();
                assertThat(levelsBeforeShallow).isEqualTo(5);
                levelCheck.advanceShallow(Bp128.BLOCK_SIZE);
                assertThat(levelCheck.impactLevelCount()).isEqualTo(levelsBeforeShallow);
                levelCheck.release();

                V10PostingList list = V10PostingList.open(entry, rowsIn, true);
                TextInput.setProbe(countDir);
                try
                {
                    for (int target = 0; target < rows; target += Bp128.BLOCK_SIZE)
                    {
                        int upTo = list.advanceShallow(target);
                        assertThat(upTo).isGreaterThanOrEqualTo(target);
                        int levels = list.impactLevelCount();
                        assertThat(levels).isEqualTo(5);
                        for (int lvl = 0; lvl < levels; lvl++)
                        {
                            assertThat(list.impactDocIdUpTo(lvl)).isGreaterThanOrEqualTo(upTo);
                            assertThat(list.loadImpacts(lvl, impFreqs, impLens)).isPositive();
                        }
                        assertThat(list.advance(target)).isEqualTo(target);
                        assertThat(list.frequency()).isEqualTo(1 + (target % 5));
                    }
                }
                finally
                {
                    TextInput.setProbe(null);
                }
                if (way == Way.CACHED)
                {
                    cache.clear();
                    assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isLessThanOrEqualTo(2L * chunkBytes);
                }
                list.release();

                // Far jumps across >128 groups verify exact coarse impact values against fresh single-jump readers
                for (int stride : new int[]{ 300, 5_000, 50_000 })
                {
                    V10PostingList jumper = V10PostingList.open(entry, rowsIn, true);
                    for (int target = 0; target < rows; target += stride)
                    {
                        V10PostingList ref = V10PostingList.open(entry, rowsIn, true);
                        int upTo = jumper.advanceShallow(target);
                        assertThat(upTo).isEqualTo(ref.advanceShallow(target));
                        int levels = jumper.impactLevelCount();
                        assertThat(levels).isEqualTo(ref.impactLevelCount());
                        for (int lvl = 0; lvl < levels; lvl++)
                        {
                            assertThat(jumper.impactDocIdUpTo(lvl)).isEqualTo(ref.impactDocIdUpTo(lvl));
                            int gotPairs = jumper.loadImpacts(lvl, impFreqs, impLens);
                            int expPairs = ref.loadImpacts(lvl, refFreqs, refLens);
                            assertThat(gotPairs).isEqualTo(expPairs);
                            for (int p = 0; p < gotPairs; p++)
                            {
                                assertThat(impFreqs[p]).isEqualTo(refFreqs[p]);
                                assertThat(impLens[p]).isEqualTo(refLens[p]);
                            }
                        }
                        assertThat(jumper.advance(target)).isEqualTo(target);
                        assertThat(jumper.frequency()).isEqualTo(1 + (target % 5));
                        ref.release();
                    }
                    assertThat(jumper.advance(rows)).isEqualTo(PostingList.END_OF_STREAM);
                    jumper.release();
                }
            }
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
            assertThat(uniqueDirPages.size()).isGreaterThanOrEqualTo(3);
            // Multi-page directory scan stays below one reload per group
            assertThat(dirLoads[0]).isLessThan(2 * groups / 3);

            // Sequential advance-only scan keeps directory page reloads bounded without loading coarse levels
            dirLoads[0] = 0;
            uniqueDirPages.clear();
            try (TextInput rowsIn = (TextInput) files.open(TextFiles.ROWS);
                 TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                V10PostingList list = V10PostingList.open(entry, rowsIn, false);
                TextInput.setProbe(countDir);
                try
                {
                    for (int target = 0; target < rows; target += 257)
                        assertThat(list.advance(target)).isEqualTo(target);
                    assertThat(list.advance(rows)).isEqualTo(PostingList.END_OF_STREAM);
                }
                finally
                {
                    TextInput.setProbe(null);
                }
                list.release();
            }
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
            assertThat(dirLoads[0]).isLessThan(groups / 3);

            // Corruption isolated to deferred coarse skip levels fails when coarse levels are loaded
            byte[] rowsData = Files.readAllBytes(files.directory.getDirectory().resolve(TextFiles.ROWS));
            // Flip the coarse level count byte (near the end of the directory, right before coarse level payloads)
            int dirStart = (int) entry.footerOffset;
            int numGroups = groups;
            long pos = alignInPageForTest(dirStart + 1L, Integer.BYTES);
            pos += (long) numGroups * Integer.BYTES; // groupMaxRowIds
            pos += (long) (numGroups - 1) * Integer.BYTES; // groupFirstBlockRels (narrow)
            pos = alignInPageForTest(pos, Integer.BYTES);
            int gDataLen = ByteBuffer.wrap(rowsData).order(ByteOrder.BIG_ENDIAN).getInt((int) pos);
            int coarseStart = (int) (pos + Integer.BYTES + (long) numGroups * Integer.BYTES + gDataLen);
            assertThat(rowsData[coarseStart]).isEqualTo((byte) 4);
            rowsData[coarseStart] = 99;
            File corruptFile = new File(folder.newFile());
            Files.write(corruptFile.toPath(), rowsData);
            try (TextInput corruptIn = open(TextFiles.ROWS, corruptFile, cache);
                 TextInput.Chunks chunks = TextInput.chunksOfSearch())
            {
                V10PostingList seq = V10PostingList.open(entry, corruptIn, false);
                assertThat(seq.advance(0)).isEqualTo(0);
                assertThat(seq.advance(Bp128.BLOCK_SIZE)).isEqualTo(Bp128.BLOCK_SIZE);
                seq.release();

                V10PostingList ranked = V10PostingList.open(entry, corruptIn, true);
                assertThatThrownBy(() -> ranked.advanceShallow(0)).isInstanceOf(CorruptIndexException.class);
                ranked.release();
            }
            cache.clear();
            assertThat(BufferPools.forChunkCache().usedSizeInBytes()).isZero();
        }
    }

    private static long alignInPageForTest(long pos, int align)
    {
        int offInPage = (int) (pos & (PageAware.PAGE_SIZE - 1));
        int pad = (-offInPage) & (align - 1);
        if (offInPage + pad + align > PageAware.PAGE_SIZE)
            return PageAware.padded(pos);
        return pos + pad;
    }
}
