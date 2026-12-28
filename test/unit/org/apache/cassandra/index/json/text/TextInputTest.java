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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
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
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.metrics.ChunkCacheMetrics;
import org.apache.cassandra.utils.memory.BufferPools;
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
        cache.invalidateFile(file);
        try
        {
            return TextInput.open(TextFiles.ROWS, new FileHandle.Builder(file).mmapped(way == Way.MAPPED).withChunkCache(way == Way.CACHED ? cache : null).bufferSize(chunkBytes).complete());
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
                if (way == Way.CACHED)
                    assertThat(held).as(word).isPositive().isLessThanOrEqualTo(ofFile).isGreaterThan(ofFile / 2);
                else if (way == Way.MAPPED)
                    assertThat(ofFile).as(word).isLessThan(PAGE);
            }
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

        private SegmentFiles() throws IOException
        {
        }

        @Override
        public IndexOutput create(String name) throws IOException
        {
            return directory.createOutput(name, IOContext.DEFAULT);
        }

        @Override
        public IndexInput open(String name) throws IOException
        {
            return TextInputTest.this.open(new File(directory.getDirectory().resolve(name)));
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
     * Sequential posting reads in {@link RowsOfTerms} (more than 6 external terms) and {@link TextSearch#searchRows}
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
                assertThat(list.next()).as(term).isEqualTo(postings.get(0)[0]);
                assertThat(list.frequency()).as(term).isEqualTo(postings.get(0)[1]);
                assertThat(firstUpTo).as(term).isGreaterThanOrEqualTo(postings.get(0)[0]);
                if (postings.size() > 1)
                {
                    list.advanceShallow(postings.get(postings.size() - 1)[0]);
                    int[] freqsBefore = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
                    byte[] lensBefore = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
                    int countBefore = list.loadImpacts(0, freqsBefore, lensBefore);
                    assertThat(list.next()).as(term).isEqualTo(postings.get(1)[0]);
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
            int payloadLen = original.length - TextWordsWriter.DATA_HEADER_BYTES - TextWordsWriter.DATA_FOOTER_BYTES;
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
}
