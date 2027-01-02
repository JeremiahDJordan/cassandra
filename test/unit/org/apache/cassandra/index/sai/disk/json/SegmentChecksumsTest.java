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

package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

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
import org.apache.cassandra.index.json.text.InvalidTextQueryException;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.RepeatableWork;
import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.ScoredRows;
import org.apache.cassandra.index.json.text.SearchArrays;
import org.apache.cassandra.index.json.text.TextFiles;
import org.apache.cassandra.index.json.text.TextInput;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.json.text.WordsAhead;
import org.apache.cassandra.index.json.text.WorstScore;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.ChannelProxy;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.apache.cassandra.utils.concurrent.SelfReferences;
import org.awaitility.Awaitility;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.spy;

/**
 * The checksums of files with several pages of them.
 */
@RunWith(Parameterized.class)
public class SegmentChecksumsTest
{
    private static final int PAGE = PageAware.PAGE_SIZE;
    private static final List<SegmentFiles.Component> COMPONENTS = List.of(SegmentFiles.Component.META, SegmentFiles.Component.KEYS, SegmentFiles.Component.ROWS,
                                                                           SegmentFiles.Component.RANKS, SegmentFiles.Component.ROW_KEYS);

    @Parameterized.Parameter
    public boolean isMapped;

    @Parameterized.Parameter(1)
    public int chunkSize;

    @Parameterized.Parameters(name = "mapped: {0}, chunk: {1}")
    public static Object[][] modes()
    {
        return new Object[][]{ { true, PAGE }, { false, PAGE }, { false, 16 * PAGE } };
    }

    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    private final Random random = new Random(11);
    private final AtomicInteger damages = new AtomicInteger();

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /**
     * Writes files of random bytes with the names of a segment's.
     */
    private SegmentFiles write(int bytesOfBlocks, int... bytesOfFiles) throws Exception
    {
        SegmentFiles files = new SegmentFiles(new File(folder.newFolder()));
        for (int i = 0; i < bytesOfFiles.length; i++)
        {
            byte[] bytes = new byte[bytesOfFiles[i]];
            random.nextBytes(bytes);
            try (IndexOutput output = files.create(COMPONENTS.get(i + 1)))
            {
                for (int from = 0; from < bytes.length; )
                {
                    int count = Math.min(bytes.length - from, 1 + random.nextInt(2 * PAGE));
                    if (count == 1)
                        output.writeByte(bytes[from]);
                    else
                        output.writeBytes(bytes, from, count);
                    from += count;
                    assertEquals(from, output.getFilePointer());
                }
            }
            assertArrayEquals(bytes, bytes(files, COMPONENTS.get(i + 1)));
        }
        finish(files, bytesOfBlocks);
        assertThat(files.file(SegmentFiles.Component.META).parent().tryList()).hasSize(COMPONENTS.size());
        return files;
    }

    private void finish(SegmentFiles files, int bytesOfBlocks) throws Exception
    {
        byte[] blocks = new byte[bytesOfBlocks];
        random.nextBytes(blocks);
        Files.write(files.metaWriter().create(MetaWriter.BLOCKS).toPath(), blocks);
        SegmentHead head = new SegmentHead();
        head.column = "";
        head.patternPaths = Collections.emptySet();
        head.documentsMarks = new int[0];
        head.notWhole = new int[0];
        files.metaWriter().setRowKeys(new SegmentHead.RowKeys(0, 0, 0, 0, 0, 0, false, false, 0, -1, new byte[0], new byte[0]));
        files.metaWriter().finish(head);
    }

    private static byte[] bytes(SegmentFiles files, SegmentFiles.Component component) throws Exception
    {
        return Files.readAllBytes(files.file(component).toPath());
    }

    private final class Open implements AutoCloseable
    {
        private final List<FileHandle> handles = new ArrayList<>();
        private final List<byte[]> expected = new ArrayList<>();
        private SegmentHead head;

        private Open(SegmentFiles files) throws Exception
        {
            this(files, ChunkCache.instance);
        }

        private Open(SegmentFiles files, ChunkCache chunkCache) throws Exception
        {
            SegmentChecksums checksums = new SegmentChecksums(files, damage -> damages.incrementAndGet());
            for (SegmentFiles.Component component : COMPONENTS)
            {
                if (chunkCache != null)
                    chunkCache.invalidateFile(files.file(component));
                handles.add(new FileHandle.Builder(files.file(component)).mmapped(isMapped).withChunkCache(chunkCache).bufferSize(chunkSize).comparePages(checksums.of(component)).complete());
                expected.add(bytes(files, component));
                // the first one
                if (component == SegmentFiles.Component.META)
                {
                    head = SegmentHead.read(handles.get(0));
                    checksums.start(head, handles.get(0));
                }
            }
        }

        private int length(int file)
        {
            // nobody reads what comes after the last part
            return file == 0 ? (int) (head.entry(MetaWriter.BLOCKS).place + head.entry(MetaWriter.BLOCKS).length) : expected.get(file).length;
        }

        private void assertRead(int file, int from, int count) throws Exception
        {
            byte[] read = new byte[count];
            try (RandomAccessReader reader = handles.get(file).createReader())
            {
                reader.seek(from);
                reader.readFully(read);
            }
            assertArrayEquals(Arrays.copyOfRange(expected.get(file), from, from + count), read);
        }

        @Override
        public void close()
        {
            handles.forEach(FileHandle::close);
        }
    }

    @Test
    public void testReads() throws Exception
    {
        // the last page of each is a whole one, a part of one, or a page of checksums is just full
        for (int[] bytes : new int[][]{ { PAGE, PAGE, 1, 0, PAGE }, { 5000, 9 * PAGE, 3 * PAGE + 1, 100, 2 * PAGE + 16 },
                                        { 1021 * PAGE, PAGE, PAGE, PAGE, PAGE }, { 6 << 20, 9 << 20, 100, (5 << 20) + 1, (2 << 20) + 16 } })
        {
            SegmentFiles files = write(bytes[0], bytes[1], bytes[2], bytes[3], bytes[4]);
            ExecutorService threads = Executors.newFixedThreadPool(8);
            try (Open open = new Open(files))
            {
                List<Future<?>> reads = new ArrayList<>();
                for (int i = 0; i < 8; i++)
                {
                    Random ofThread = new Random(i);
                    reads.add(threads.submit(() -> {
                        for (int j = 0; j < 500; j++)
                        {
                            int file = ofThread.nextInt(COMPONENTS.size());
                            if (open.length(file) == 0)
                                continue;
                            int from = ofThread.nextInt(open.length(file));
                            open.assertRead(file, from, 1 + ofThread.nextInt(Math.min(5 * PAGE, open.length(file) - from)));
                        }
                        return null;
                    }));
                }
                for (Future<?> read : reads)
                    read.get();
                for (int file = 0; file < COMPONENTS.size(); file++)
                    open.assertRead(file, 0, open.length(file));
            }
            finally
            {
                threads.shutdown();
            }
            assertEquals(0, damages.get());
        }
    }

    /**
     * The checksums of a large file are in a temporary one until the last file is written.
     */
    @Test
    public void testManyChecksums() throws Exception
    {
        int before = MetaWriter.maxChecksumsInMemory;
        MetaWriter.maxChecksumsInMemory = 3;
        try
        {
            // with fewer pages than that, as many, and more
            SegmentFiles files = write(5 * PAGE, 2 * PAGE + 1, 3 * PAGE + 1, 2000 * PAGE + 5, 10);
            try (Open open = new Open(files))
            {
                for (int file = 0; file < COMPONENTS.size(); file++)
                    open.assertRead(file, 0, open.length(file));
            }
            assertEquals(0, damages.get());

            File directory = new File(folder.newFolder());
            files = new SegmentFiles(directory);
            for (SegmentFiles.Component component : COMPONENTS.subList(1, COMPONENTS.size()))
            {
                try (IndexOutput output = files.create(component))
                {
                    output.writeBytes(new byte[10 * PAGE], 10 * PAGE);
                }
            }
            assertThat(directory.tryList()).hasSize(2 * (COMPONENTS.size() - 1));
            // a file that isn't as long as what was written
            try (FileChannel channel = FileChannel.open(files.file(SegmentFiles.Component.KEYS).toPath(), StandardOpenOption.WRITE))
            {
                channel.truncate(8 * PAGE);
            }
            SegmentFiles shorter = files;
            assertThatThrownBy(() -> finish(shorter, PAGE)).isInstanceOf(CorruptSSTableException.class).hasMessageContaining(files.file(SegmentFiles.Component.KEYS).name());
            assertThat(directory.tryList()).noneMatch(file -> file.name().contains(MetaWriter.CHECKSUMS));
            files.delete();
            assertThat(directory.tryList()).isEmpty();
        }
        finally
        {
            MetaWriter.maxChecksumsInMemory = before;
        }
    }

    /**
     * Several threads load and compare the same chunks again and again, with and without the chunk cache.
     */
    @Test
    public void testConcurrentRepeatedChecks() throws Exception
    {
        SegmentFiles files = write(5 << 20, 6 << 20, 128 * PAGE, 2 << 20, 1 << 20);
        ChunkCache[] caches = !isMapped && chunkSize == PAGE
                              ? new ChunkCache[]{ ChunkCache.instance, null }
                              : new ChunkCache[]{ ChunkCache.instance };
        for (ChunkCache cache : caches)
        {
            ExecutorService threads = Executors.newFixedThreadPool(8);
            try (Open open = new Open(files, cache))
            {
                List<Future<?>> reads = new ArrayList<>();
                for (int i = 0; i < 8; i++)
                {
                    Random ofThread = new Random(100 + i);
                    reads.add(threads.submit(() -> {
                        for (int j = 0; j < 200; j++)
                        {
                            int file = ofThread.nextInt(COMPONENTS.size());
                            if (cache != null && (j & 15) == 0)
                                cache.invalidateFileNow(files.file(COMPONENTS.get(file)));
                            int len = open.length(file);
                            int from = ofThread.nextInt(len);
                            open.assertRead(file, from, 1 + ofThread.nextInt(Math.min(4 * PAGE, len - from)));
                        }
                        return null;
                    }));
                }
                for (Future<?> read : reads)
                    read.get();
            }
            finally
            {
                threads.shutdown();
            }
            assertThat(SelfReferences.find()).isEmpty();
            assertEquals(0, damages.get());
        }
    }

    /**
     * A page is refused if it is damaged, and all pages whose checksums are in a damaged page.
     */
    @Test
    public void testDamage() throws Exception
    {
        SegmentFiles files = write(5 << 20, 6 << 20, 100, 1 << 20, 1 << 20);
        for (int file = 0; file < COMPONENTS.size(); file++)
        {
            Path path = files.file(COMPONENTS.get(file)).toPath();
            byte[] bytes = Files.readAllBytes(path);
            for (int i = 0; i < 40; i++)
            {
                int start;
                int length;
                try (Open open = new Open(files))
                {
                    start = file == 0 ? (int) open.head.entry(MetaWriter.CHECKSUMS).place : 0;
                    length = open.length(file);
                }
                int at = start + random.nextInt(length - start);
                byte[] damaged = bytes.clone();
                damaged[at] ^= 1 << random.nextInt(Byte.SIZE);
                Files.write(path, damaged);
                int before = damages.get();
                try (Open open = new Open(files))
                {
                    int of = file;
                    assertThatThrownBy(() -> open.assertRead(of, at, 1)).as("%s at %d", COMPONENTS.get(file), at)
                                                                       .isInstanceOf(CorruptSSTableException.class).hasMessageContaining(path.getFileName().toString());
                    assertThat(damages.get()).isGreaterThan(before);
                }
                Files.write(path, bytes);
            }
        }
    }

    /**
     * A page belongs to its place in the file.
     */
    @Test
    public void testPagesThatChangedPlaces() throws Exception
    {
        SegmentFiles files = write(5 << 20, 6 << 20, 100, 1 << 20, 1 << 20);
        // the last file starts with the pages of checksums
        for (int file : new int[]{ 0, 1 })
        {
            Path path = files.file(COMPONENTS.get(file)).toPath();
            byte[] bytes = Files.readAllBytes(path);
            int start = 0;
            if (file == 0)
            {
                try (Open open = new Open(files))
                {
                    start = (int) open.head.entry(MetaWriter.CHECKSUMS).place;
                }
            }
            for (int[] pages : new int[][]{ { 0, 1 }, { 10, 11 }, { 20, 1200 } })
            {
                int first = start + pages[0] * PAGE;
                int second = start + pages[1] * PAGE;
                byte[] swapped = bytes.clone();
                System.arraycopy(bytes, first, swapped, second, PAGE);
                System.arraycopy(bytes, second, swapped, first, PAGE);
                Files.write(path, swapped);
                for (int at : new int[]{ first, second })
                {
                    try (Open open = new Open(files))
                    {
                        int of = file;
                        assertThatThrownBy(() -> open.assertRead(of, at, 1)).as("%s at %d", COMPONENTS.get(file), at).isInstanceOf(CorruptSSTableException.class);
                    }
                }
                Files.write(path, bytes);
            }
        }
    }

    /**
     * A search for words in damaged files finds the same as before or fails with the name of the file.
     */
    @Test
    public void testWordsInDamagedFiles() throws Exception
    {
        assumeTrue(chunkSize == PAGE);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("t", "whitespace", null))))
        {
            File directory = new File(folder.newFolder());
            SegmentFiles files = new SegmentFiles(name -> new File(directory, name), "", Collections.emptySet(), paths);
            writeWords(files, paths, 20_000);
            List<Object> expected = searchWords(files, paths);
            SegmentHead head;
            try (FileHandle meta = files.open(SegmentFiles.Component.META))
            {
                head = SegmentHead.read(meta);
            }
            assertDamageIsFound(files, paths, expected, SegmentFiles.Component.TEXT_ROWS, null);
            assertDamageIsFound(files, paths, expected, SegmentFiles.Component.TEXT_WORDS, null);
            assertDamageIsFound(files, paths, expected, SegmentFiles.Component.TEXT_LENGTHS, null);
            assertDamageIsFound(files, paths, expected, SegmentFiles.Component.TEXT_STARTS, null);
            assertDamageIsFound(files, paths, expected, SegmentFiles.Component.TEXT_BITS, null);
            for (String part : List.of(TextFiles.META, TextFiles.TREE))
                assertDamageIsFound(files, paths, expected, SegmentFiles.Component.META, head.entry(part));
        }
    }

    /**
     * To open the words reads nothing of their files. A verification and an import compare all pages, and find also the file of another build.
     */
    @Test
    public void testComparedFilesOfWords() throws Exception
    {
        assumeTrue(chunkSize == PAGE);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("t", "whitespace", null).withPositions())))
        {
            SegmentFiles files = filesOfWords(paths);
            writeWords(files, paths, 20_000, row -> "w" + row % 3000 + " w" + row % 20 + (row % 2 == 0 ? " z w z" : ""));
            SegmentFiles otherFiles = filesOfWords(paths);
            writeWords(otherFiles, paths, 20_000, row -> "v" + (row ^ 1) % 3000 + " v" + (row ^ 1) % 20 + (row % 2 == 1 ? " z z v" : ""));
            for (SegmentFiles.Component component : files.components())
            {
                if (!component.isOfText)
                    continue;
                Path path = files.file(component).toPath();
                String name = path.getFileName().toString();
                byte[] bytes = bytes(files, component);
                for (int place : new int[]{ 0, bytes.length / 2, bytes.length - 1 })
                {
                    byte[] damaged = bytes.clone();
                    damaged[place] ^= 1;
                    Files.write(path, damaged);
                    assertDamageIsCompared(files, name);
                }
                byte[] other = bytes(otherFiles, component);
                assertThat(other).as(name).hasSameSizeAs(bytes).isNotEqualTo(bytes);
                Files.write(path, other);
                assertDamageIsCompared(files, name);
                Files.write(path, bytes);
            }
            try (SegmentReader segment = new SegmentReader(files.forSearches()))
            {
                segment.compareChecksums();
            }
        }
    }

    private SegmentFiles filesOfWords(TextPaths paths) throws Exception
    {
        File directory = new File(folder.newFolder());
        return new SegmentFiles(name -> new File(directory, name), "", Collections.emptySet(), paths);
    }

    private static void assertDamageIsCompared(SegmentFiles files, String name) throws Exception
    {
        try (SegmentReader segment = new SegmentReader(files.forSearches()))
        {
            segment.text();
            assertThatThrownBy(segment::compareChecksums).as(name).isInstanceOf(CorruptSSTableException.class).hasMessageContaining(name);
        }
    }

    /**
     * A search in files that are too short fails with the name of the file, or finds everything if it doesn't need what is gone.
     */
    @Test
    public void testWordsInFilesThatAreCutOff() throws Exception
    {
        assumeTrue(chunkSize == PAGE);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("t", "whitespace", null))))
        {
            SegmentFiles files = filesOfWords(paths);
            writeWords(files, paths, 20_000);
            List<Object> expected = searchWords(files, paths);
            for (SegmentFiles.Component component : files.components())
            {
                if (!component.isOfText)
                    continue;
                Path path = files.file(component).toPath();
                String name = path.getFileName().toString();
                byte[] bytes = Files.readAllBytes(path);
                List<Integer> lengths = new ArrayList<>(List.of(0, 1, bytes.length / 2, bytes.length - 1));
                for (int length = PAGE; length < bytes.length; length += Math.max(1, bytes.length / PAGE / 8) * PAGE)
                    lengths.add(length);
                int failed = 0;
                for (int length : lengths)
                {
                    Files.write(path, Arrays.copyOf(bytes, length));
                    try
                    {
                        assertThat(searchWords(files, paths)).as("%s cut to %d bytes", name, length).isEqualTo(expected);
                    }
                    catch (CorruptSSTableException e)
                    {
                        assertThat(e.getMessage()).contains(name);
                        failed++;
                    }
                    assertThatThrownBy(() -> compareAll(files)).as("%s cut to %d bytes", name, length).isInstanceOf(CorruptSSTableException.class).hasMessageContaining(name);
                }
                assertThat(failed).as(name).isPositive();
                Files.delete(path);
                assertThatThrownBy(() -> searchWords(files, paths)).as(name).isInstanceOf(CorruptSSTableException.class).hasMessageContaining(name);
                Files.write(path, bytes);
            }
        }
    }

    private static void compareAll(SegmentFiles files) throws Exception
    {
        try (SegmentReader segment = new SegmentReader(files.forSearches()))
        {
            segment.compareChecksums();
        }
    }

    private void writeWords(SegmentFiles files, TextPaths paths, int rows) throws Exception
    {
        writeWords(files, paths, rows, row -> {
            StringBuilder text = new StringBuilder("w" + random.nextInt(3000));
            for (int i = random.nextInt(20); i > 0; i--)
                text.append(" w").append(random.nextInt(20));
            return text.toString();
        });
    }

    private static void writeWords(SegmentFiles files, TextPaths paths, int rows, IntFunction<String> texts) throws Exception
    {
        MemorySegment memory = new MemorySegment(new OpOrder(), BufferType.OFF_HEAP, Collections.emptySet(), paths);
        int[] map = new int[rows];
        RowNumbers numbers = new RowNumbers();
        for (int row = 0; row < rows; row++)
        {
            map[row] = memory.add(ByteBufferUtil.bytes("{\"t\":\"" + texts.apply(row) + "\"}"));
            numbers.set(map[row], row);
        }
        SegmentTextMerge words = new SegmentTextMerge(steps -> {});
        words.add(memory.text(), numbers, true);
        words.write(files, rows);
        try (SegmentWriter writer = new SegmentWriter(files, rows, PAGE))
        {
            new SegmentMerge(List.of(memory.source()), List.of(map), List.of(writer), new int[]{ 0, rows }).write();
        }
        memory.discard();
    }

    /**
     * Files needn't be where their names say, as long as they are open.
     */
    @Test
    public void testWordsAreReadThroughOpenFiles() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("t", "whitespace", null))))
        {
            File directory = new File(folder.newFolder());
            SegmentFiles files = new SegmentFiles(name -> new File(directory, name), "", Collections.emptySet(), paths);
            writeWords(files, paths, 5000);
            List<Object> expected = searchWords(files, paths);
            try (SegmentReader segment = new SegmentReader(files.forSearches()); Prefetches prefetches = new Prefetches())
            {
                segment.forSearch(prefetches).askForText();
                files.delete();
                assertEquals(expected, searchWords(segment, paths));
            }
        }
    }

    @Test
    public void testStorageFailureDuringSearch() throws Throwable
    {
        assumeTrue(chunkSize == PAGE);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("t", "whitespace", null))))
        {
            File directory = new File(folder.newFolder());
            SegmentFiles files = new SegmentFiles(name -> new File(directory, name), "", Collections.emptySet(), paths);
            writeWords(files, paths, 5000);
            try (SegmentReader segment = new SegmentReader(files.forSearches()))
            {
                segment.text();
                Injections.Counter scans = Injections.newCounter("whole_files")
                                                      .add(InvokePointBuilder.newInvokePoint().onClass(SegmentTextFiles.class).onMethod("openWhole"))
                                                      .build();
                Injections.inject(scans, Injections.newCustom("read_failure")
                                                   .add(InvokePointBuilder.newInvokePoint().onClass(TextInput.class).onMethod("readBytes"))
                                                   .add(ActionBuilder.newActionBuilder().actions().doThrow(IOException.class, Expression.quote("Read timed out")))
                                                   .build());
                assertThatThrownBy(() -> searchWords(segment, paths)).isInstanceOf(IOException.class).hasMessage("Read timed out");
                assertEquals(0, scans.get());
            }
            finally
            {
                Injections.deleteAll();
            }
        }
    }

    /**
     * If the index of the keys can't be read, that isn't due to its bytes, as each page is compared before it's used.
     */
    @Test
    public void testFileWithCheckedPagesIsNotComparedAgain() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("t", "whitespace", null))))
        {
            File directory = new File(folder.newFolder());
            SegmentFiles files = new SegmentFiles(name -> new File(directory, name), "", Collections.emptySet(), paths);
            writeWords(files, paths, 5000);
            Injections.Counter compared = Injections.newCounter("whole_files")
                                                    .add(InvokePointBuilder.newInvokePoint().onClass(FileChecksum.class).onMethod("compare"))
                                                    .build();
            Injections.inject(compared);
            try (SegmentReader segment = new SegmentReader(files.forSearches()))
            {
                segment.compareBlocks(new IllegalStateException());
                assertEquals(0, compared.get());
                segment.compareChecksums();
                assertThat(compared.get()).isPositive();
            }
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    private static List<Object> searchWords(SegmentFiles files, TextPaths paths) throws Exception
    {
        try (SegmentReader segment = new SegmentReader(files.forSearches()))
        {
            return searchWords(segment, paths);
        }
    }

    private static List<Object> searchWords(SegmentReader segment, TextPaths paths) throws Exception
    {
        List<Object> found = new ArrayList<>();
        for (String text : new String[]{ "w3", "w2500", "w7 w1234", "w1 w2 w3" })
        {
            TextQuery query = paths.query(text, Map.of("t", 1f), new TextQuery.Options(text.length() < 10, 0, 1, false, null));
            segment.readText(words -> {
                RowIterator rows = words.rows(query, steps -> {});
                for (int row = rows.next(); row != RowIterator.END; row = rows.next())
                    found.add(row);
                ScoredRows best;
                try
                {
                    best = words.ranked(RankedText.of(query, TextStatistics.of(query, List.of(words), steps -> {}), false), null, new SearchArrays()).best(10, null, null, new WorstScore(), steps -> {});
                }
                catch (InvalidTextQueryException e)
                {
                    throw new AssertionError(e);
                }
                while (best.next())
                    found.add(best.row() + ":" + best.score());
                return null;
            });
        }
        TextQuery start = paths.query("w1", Map.of("t", 1f), new TextQuery.Options(true, 0, 1, true, null));
        segment.readText(words -> {
            TextStatistics counts = TextStatistics.ofStart(start, List.of(words), new WordsAhead(List.of(words), null, new RepeatableWork(steps -> {})), steps -> {});
            counts.terms(0).forEach((word, documents) -> found.add(new String(word, StandardCharsets.UTF_8) + ':' + documents[0]));
            return null;
        });
        return found;
    }

    /**
     * @param part of the last file, {@code null} for all of another one
     */
    private void assertDamageIsFound(SegmentFiles files, TextPaths paths, List<Object> expected, SegmentFiles.Component component, SegmentHead.Entry part) throws Exception
    {
        Path path = files.file(component).toPath();
        byte[] bytes = Files.readAllBytes(path);
        int start = part == null ? 0 : (int) part.place;
        int length = part == null ? bytes.length : (int) part.length;
        int failed = 0;
        for (int i = 0; i < 60; i++)
        {
            byte[] damaged = bytes.clone();
            int at = start + random.nextInt(length);
            damaged[at] ^= 1 << random.nextInt(Byte.SIZE);
            Files.write(path, damaged);
            try
            {
                assertEquals(component + " at " + at, expected, searchWords(files, paths));
            }
            catch (CorruptSSTableException e)
            {
                assertThat(e.getMessage()).contains(path.getFileName().toString());
                failed++;
            }
        }
        assertThat(failed).as("%s from %d on", component, start).isPositive();

        // a verification reads whole files
        byte[] damaged = bytes.clone();
        damaged[start + length / 2] ^= 1;
        Files.write(path, damaged);
        try (SegmentReader segment = new SegmentReader(files.forSearches()))
        {
            assertThatThrownBy(segment::compareChecksums).isInstanceOf(CorruptSSTableException.class).hasMessageContaining(path.getFileName().toString());
        }
        Files.write(path, bytes);
    }

    /**
     * The first bytes that come from the file aren't those that it has, as after a damaged transfer from a remote storage.
     */
    @Test
    public void testHeadAndWholeFilesThatCameDamaged() throws Exception
    {
        assumeTrue(isMapped);
        File file = write(5000, 9 * PAGE, 100, 100, 2 * PAGE + 16).file(SegmentFiles.Component.META);
        for (boolean isHead : new boolean[]{ true, false })
        {
            AtomicBoolean isFirst = new AtomicBoolean(true);
            FileChannel channel = spy(FileChannel.open(file.toPath()));
            doAnswer(read -> {
                ByteBuffer buffer = read.getArgument(0);
                int start = buffer.position();
                Object bytes = read.callRealMethod();
                if (isFirst.getAndSet(false))
                    buffer.put(start + 30, (byte) ~buffer.get(start + 30));
                return bytes;
            }).when(channel).read(any(ByteBuffer.class), anyLong());
            try (FileHandle meta = new FileHandle.Builder(file).complete(of -> new ChannelProxy(of, channel)))
            {
                if (isHead)
                    assertThat(SegmentHead.read(meta).column).isEmpty();
                else
                    FileChecksum.compare(meta);
            }
            assertThat(isFirst.get()).isFalse();
        }
    }

    @Test
    public void testFilesHaveNoReferenceToThemselves() throws Exception
    {
        assumeTrue(chunkSize == PAGE);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("t", "whitespace", null))))
        {
            File directory = new File(folder.newFolder());
            SegmentFiles files = new SegmentFiles(name -> new File(directory, name), "", Collections.emptySet(), paths);
            writeWords(files, paths, 2000);
            TextQuery query = paths.query("w3", Map.of("t", 1f), new TextQuery.Options(true, 0, 1, false, null));
            try (SegmentReader segment = new SegmentReader(files.forSearches()))
            {
                // opens the files with the words
                segment.readText(words -> words.rows(query, steps -> {}).next());
                assertThat(SelfReferences.find()).isEmpty();
            }
        }
    }

    /**
     * A load that runs keeps its file open when the segment is closed, and still needs the checksums.
     */
    @Test
    public void testFileThatIsOpenLongerThanTheLastOne() throws Exception
    {
        Open open = new Open(write(5000, 9 * PAGE, 100, 100, 2 * PAGE + 16));
        FileHandle meta = open.handles.get(0);
        try (FileHandle keys = open.handles.get(1).sharedCopy(); RandomAccessReader reader = keys.createReader())
        {
            open.close();
            byte[] read = new byte[open.length(1)];
            reader.readFully(read);
            assertArrayEquals(open.expected.get(1), read);
            assertFalse(meta.isCleanedUp());
        }
        assertTrue(meta.isCleanedUp());
    }

    /**
     * Who asks for a part of a file has the checksums for it, too.
     */
    @Test
    public void testAskAhead() throws Exception
    {
        assumeFalse(isMapped);
        try (Open open = new Open(write(5 << 20, 9 << 20, 100, 100, 2 << 20)); Prefetches prefetches = new Prefetches())
        {
            FileHandle keys = open.handles.get(1);
            prefetches.ask(keys, 8 << 20, (8 << 20) + 1);
            FileHandle rowKeys = open.handles.get(4);
            prefetches.ask(rowKeys, 1 << 20, (1 << 20) + 1);
            prefetches.start();
            long number = PageChecksums.pageCount(open.head.entry(MetaWriter.BLOCKS).length) + (8 << 20) / PAGE;
            long place = open.head.entry(MetaWriter.CHECKSUMS).place + number / PageChecksums.CHECKSUMS_PER_PAGE * PAGE;
            long rowKeysNumber = PageChecksums.pageCount(open.head.entry(MetaWriter.BLOCKS).length)
                                 + PageChecksums.pageCount(9 << 20) + PageChecksums.pageCount(100) + PageChecksums.pageCount(100) + (1 << 20) / PAGE;
            long rowKeysPlace = open.head.entry(MetaWriter.CHECKSUMS).place + rowKeysNumber / PageChecksums.CHECKSUMS_PER_PAGE * PAGE;
            Awaitility.await().until(() -> keys.rebuffererFactory().isLoaded(8 << 20) && open.handles.get(0).rebuffererFactory().isLoaded(place)
                                           && rowKeys.rebuffererFactory().isLoaded(1 << 20) && open.handles.get(0).rebuffererFactory().isLoaded(rowKeysPlace));
            open.assertRead(1, 8 << 20, 1);
            open.assertRead(4, 1 << 20, 1);
        }
    }

    /**
     * A corrupt page in a text file or its tree fails a merge without writing a complete segment.
     */
    @Test
    public void testMergeVerifiesDecodedPages() throws Exception
    {
        assumeTrue(chunkSize == PAGE);
        int rows = 5_000;
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAPPED, isMapped);
             TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("t", "whitespace", null))))
        {
            File sourceDir = new File(folder.newFolder());
            SegmentFiles sourceFiles = new SegmentFiles(name -> new File(sourceDir, name), "", Collections.emptySet(), paths);
            writeWords(sourceFiles, paths, rows);
            List<Object> expected = searchWords(sourceFiles, paths);
            SegmentHead head;
            try (FileHandle meta = sourceFiles.open(SegmentFiles.Component.META))
            {
                head = SegmentHead.read(meta);
            }
            SegmentHead.Entry tree = head.entry(TextFiles.TREE);
            assertThat(tree.length).isPositive();

            for (boolean openForMerge : new boolean[]{ true, false })
            {
                try (SegmentReader source = openForMerge ? SegmentReader.openForMerge(sourceFiles) : new SegmentReader(sourceFiles.forSearches()))
                {
                    File targetDir = new File(folder.newFolder());
                    SegmentFiles targetFiles = new SegmentFiles(name -> new File(targetDir, name), "", Collections.emptySet(), paths);
                    mergeSegment(source, targetFiles, rows);
                    assertEquals(expected, searchWords(targetFiles, paths));
                }

                for (SegmentFiles.Component component : List.of(SegmentFiles.Component.TEXT_WORDS,
                                                                SegmentFiles.Component.TEXT_ROWS,
                                                                SegmentFiles.Component.TEXT_LENGTHS))
                {
                    assertMergeFailsOnDamagedPage(sourceFiles, paths, rows, openForMerge, component, null);
                }
                assertMergeFailsOnDamagedPage(sourceFiles, paths, rows, openForMerge, SegmentFiles.Component.META, tree);
            }
        }
    }

    private void assertMergeFailsOnDamagedPage(SegmentFiles sourceFiles,
                                               TextPaths paths,
                                               int rows,
                                               boolean openForMerge,
                                               SegmentFiles.Component component,
                                               SegmentHead.Entry part) throws IOException
    {
        Path path = sourceFiles.file(component).toPath();
        byte[] clean = Files.readAllBytes(path);
        int at = part == null ? clean.length / 2 : (int) (part.place + part.length / 2);
        try (SegmentReader source = openForMerge ? SegmentReader.openForMerge(sourceFiles) : new SegmentReader(sourceFiles.forSearches()))
        {
            source.text();
            byte[] damaged = clean.clone();
            damaged[at] ^= 1;
            Files.write(path, damaged);

            File targetDir = new File(folder.newFolder());
            SegmentFiles targetFiles = new SegmentFiles(name -> new File(targetDir, name), "", Collections.emptySet(), paths);
            SegmentTextMerge words = new SegmentTextMerge(steps -> {});
            words.add(source.text(), RowNumbers.consecutive(rows, 0), true);
            assertThatThrownBy(() -> words.write(targetFiles, rows))
                .as("openForMerge=%s, component=%s", openForMerge, component)
                .isInstanceOf(CorruptSSTableException.class)
                .hasMessageContaining(path.getFileName().toString());
            assertThat(source.damage()).isNotNull();
            assertFalse(targetFiles.isComplete());
            assertThat(targetFiles.metaWriter().file(TextFiles.META)).isNull();
        }
        finally
        {
            Files.write(path, clean);
        }
    }

    private static void mergeSegment(SegmentReader source, SegmentFiles targetFiles, int rows) throws IOException
    {
        RowNumbers numbers = RowNumbers.consecutive(rows, 0);
        SegmentTextMerge words = new SegmentTextMerge(steps -> {});
        words.add(source.text(), numbers, true);
        words.write(targetFiles, rows);
        try (KeySource keys = source.source(); SegmentWriter writer = new SegmentWriter(targetFiles, rows, PAGE))
        {
            new SegmentMerge(List.of(keys), new RowNumbers[]{ numbers }, List.of(writer), new int[]{ 0, rows }).write();
        }
    }
}
