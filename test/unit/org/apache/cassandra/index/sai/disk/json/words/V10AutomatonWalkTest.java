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
package org.apache.cassandra.index.sai.disk.json.words;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.text.TextInput;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.store.MMapDirectory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Walks for a pattern through leaf blocks and upper tries that a writer doesn't make.
 */
public class V10AutomatonWalkTest
{
    @Rule
    public TemporaryFolder folder = new TemporaryFolder();

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.clientInitialization();
    }

    private static byte[] key(String word)
    {
        byte[] bytes = word.getBytes(StandardCharsets.UTF_8);
        byte[] key = new byte[2 + bytes.length];
        key[1] = 1;
        System.arraycopy(bytes, 0, key, 2, bytes.length);
        return key;
    }

    private static List<String> scan(ByteBuffer block, int entryCount, StringPattern pattern) throws IOException
    {
        List<String> found = new ArrayList<>();
        V10StringLeafBlock.scanPathAutomaton(block, 0, block.limit(), entryCount, 0, (byte) 0, (byte) 1, pattern.liveTable(), new V10StringLeafBlock.ScanState(),
                                             (term, length, entry) -> found.add(new String(term, 2, length - 2, StandardCharsets.UTF_8)), "words");
        return found;
    }

    /**
     * @param damage gets the block and the place of its first entry
     */
    private static void assertDamageIsFound(List<String> words, StringPattern pattern, List<String> expected, int entry, Consumer<ByteBuffer> damage) throws IOException
    {
        V10StringLeafBlock.Builder builder = new V10StringLeafBlock.Builder();
        for (String word : words)
            builder.addTerm(key(word), 0, key(word).length);
        builder.finish();
        for (boolean isDirect : new boolean[]{ false, true })
        {
            ByteBuffer block = isDirect ? ByteBuffer.allocateDirect(builder.length()) : ByteBuffer.allocate(builder.length());
            block.put(builder.data(), 0, builder.length()).flip();
            assertThat(scan(block, words.size(), pattern)).isEqualTo(expected);

            // the length of the common prefix, the prefix, the number of restarts and their offsets
            int restarts = 1 + 2 + Short.BYTES;
            int entries = restarts + Short.BYTES * ((words.size() + V10StringLeafBlock.RESTART_INTERVAL - 1) / V10StringLeafBlock.RESTART_INTERVAL);
            block.position(entries + (entry == 0 ? 0 : block.getShort(restarts + Short.BYTES * (entry / V10StringLeafBlock.RESTART_INTERVAL))));
            damage.accept(block);
            block.clear();
            assertThatThrownBy(() -> scan(block, words.size(), pattern)).as("direct: " + isDirect).isInstanceOf(CorruptIndexException.class);
        }
    }

    @Test
    public void testEntryThatSharesMoreThanThePreviousOneHas() throws IOException
    {
        assertDamageIsFound(List.of("mm00", "mm000000000000000000000", "x"), StringPattern.fuzzy("mm0000", 2, 1), List.of("mm00"), 0, block -> {
            // after the header and the 4 bytes of the first word, almost 2 GB
            int second = block.position() + 5;
            block.put(second, (byte) 0xF1);
            block.put(second + 1, (byte) 0xF0);
            block.putInt(second + 2, 0x7FFFFF00);
        });
    }

    @Test
    public void testRestartWithSharedBytes() throws IOException
    {
        // no byte after the a of the first word is live, or none after its second byte, so the next restarts are looked at
        for (String first : new String[]{ "a", "ma" })
        {
            List<String> words = new ArrayList<>();
            for (int i = 0; i < V10StringLeafBlock.RESTART_INTERVAL; i++)
                words.add(first + "bcdefgh".charAt(i % 7) + i);
            words.sort(null);
            // the last one so that the words have no common prefix
            words.addAll(List.of("mm0000", "mm0001", "x"));
            assertDamageIsFound(words, StringPattern.fuzzy("mm0000", 2, 2), List.of("mm0000", "mm0001"), V10StringLeafBlock.RESTART_INTERVAL,
                                block -> block.put(block.position(), (byte) (block.get(block.position()) | 0x10)));
        }
    }

    /**
     * The entries before the restart are read one by one, so it isn't looked at ahead.
     */
    @Test
    public void testRestartWithSharedBytesAfterShortWords() throws IOException
    {
        assertDamageIsFound(List.of("a", "b", "c", "d", "e", "f", "g", "h", "mm0000"), StringPattern.fuzzy("mm0000", 2, 2), List.of("mm0000"),
                            V10StringLeafBlock.RESTART_INTERVAL, block -> {
            assertThat(block.get(block.position())).isEqualTo((byte) 0x06);
            block.put(block.position(), (byte) 0x16);
        });
    }

    private TextInput writeTree(List<byte[]> separators, long[] blockStarts, long[] root) throws IOException
    {
        java.nio.file.Path dir = folder.newFolder().toPath();
        try (MMapDirectory directory = new MMapDirectory(dir);
             IndexOutput output = directory.createOutput("tree", IOContext.DEFAULT))
        {
            root[0] = V10UpperTrie.write(output, separators, blockStarts, separators.size());
        }
        return TextInput.open("tree", new FileHandle.Builder(new File(dir.resolve("tree"))).mmapped(true).complete());
    }

    /**
     * The blocks of a path can't end before they start.
     */
    @Test
    public void testBlocksOfTreeInWrongOrder() throws IOException
    {
        long[] root = new long[1];
        try (TextInput tree = writeTree(List.of(new byte[0], key("a"), key("m")), new long[]{ 5000, 4000, 200 }, root))
        {
            StringPattern pattern = StringPattern.fuzzy("mm0000", 2, 0);
            assertThatThrownBy(() -> V10UpperTrie.collectAutomatonBlocks(tree, root[0], 10_000, 3, 1, pattern.prefix(), pattern.liveTable(), nodes -> true,
                                                                         new V10UpperTrie.BlockOffsetCollector()))
                .isInstanceOf(CorruptIndexException.class);
        }
    }

    /**
     * So many blocks can have a match that their places aren't all kept, and the rest is read in order.
     */
    @Test
    public void testManyBlocksFarApart() throws IOException
    {
        int blocks = 200_000;
        List<byte[]> separators = new ArrayList<>();
        long[] blockStarts = new long[blocks];
        separators.add(new byte[0]);
        for (int i = 1; i < blocks; i++)
        {
            separators.add(key(String.format("%06d", i)));
            blockStarts[i] = i * 4096L;
        }
        long[] root = new long[1];
        try (TextInput tree = writeTree(separators, blockStarts, root))
        {
            StringPattern pattern = StringPattern.like("__7___", null);
            V10UpperTrie.BlockOffsetCollector collector = new V10UpperTrie.BlockOffsetCollector();
            assertThat(V10UpperTrie.collectAutomatonBlocks(tree, root[0], blocks * 4096L, blocks, 1, pattern.prefix(), pattern.liveTable(), nodes -> true, collector)).isTrue();
            assertThat(collector.fallbackSequential).isTrue();
            assertThat(collector.endRel).isEqualTo((blocks - 1) * 4096L);
            long last = collector.offsets[collector.count - 1];
            for (int i = 7000; i * 4096L <= last; i++)
            {
                if (i / 1000 % 10 == 7)
                    assertThat(Arrays.binarySearch(collector.offsets, 0, collector.count, i * 4096L)).as("block " + i).isNotNegative();
            }
            assertThat(collector.offsets.length).isLessThan(blocks / 10);
        }
    }

    /**
     * Fails when a page is read after the limit has stopped the walk.
     */
    private static final class StoppableSource implements V10PageSource
    {
        private final V10PageSource source;
        private int callsLeft;
        private int spendCalls;
        private int pageReads;
        private boolean isStopped;

        private StoppableSource(V10PageSource source, int callsLeft)
        {
            this.source = source;
            this.callsLeft = callsLeft;
        }

        private boolean spend(int nodes)
        {
            assertThat(isStopped).isFalse();
            spendCalls++;
            isStopped = --callsLeft == 0;
            return !isStopped;
        }

        @Override
        public int contiguousOffset(long place, int length) throws IOException
        {
            assertThat(isStopped).isFalse();
            pageReads++;
            return source.contiguousOffset(place, length);
        }

        @Override
        public ByteBuffer bigEndianPage()
        {
            return source.bigEndianPage();
        }

        @Override
        public int pageRemaining(long place)
        {
            return source.pageRemaining(place);
        }

        @Override
        public long length()
        {
            return source.length();
        }

        @Override
        public String filePath()
        {
            return source.filePath();
        }

        @Override
        public void readBytes(long place, byte[] dst, int dstOff, int length) throws IOException
        {
            assertThat(isStopped).isFalse();
            pageReads++;
            source.readBytes(place, dst, dstOff, length);
        }

        @Override
        public V10PageSource clone()
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void release()
        {
            source.release();
        }
    }

    private static void assertStops(TextInput tree, long root, int blocks, StringPattern pattern, int calls) throws IOException
    {
        StoppableSource source = new StoppableSource(tree, calls);
        assertThat(V10UpperTrie.collectAutomatonBlocks(source, root, blocks * 4096L, blocks, 1, pattern.prefix(), pattern.liveTable(), source::spend,
                                                       new V10UpperTrie.BlockOffsetCollector())).as("stopped at call " + calls).isFalse();
        assertThat(source.isStopped).isTrue();
    }

    private static void assertStopsAtEveryCheck(TextInput tree, long root, int blocks, StringPattern pattern, int minChecks) throws IOException
    {
        assertThat(tree.length()).isGreaterThan(PageAware.PAGE_SIZE);
        StoppableSource unstopped = new StoppableSource(tree, Integer.MAX_VALUE);
        assertThat(V10UpperTrie.collectAutomatonBlocks(unstopped, root, blocks * 4096L, blocks, 1, pattern.prefix(), pattern.liveTable(),
                                                       unstopped::spend, new V10UpperTrie.BlockOffsetCollector())).isTrue();
        assertThat(unstopped.pageReads).isGreaterThan(1);
        assertThat(unstopped.spendCalls).isGreaterThanOrEqualTo(minChecks);
        for (int calls = 1; calls <= unstopped.spendCalls; calls++)
            assertStops(tree, root, blocks, pattern, calls);
    }

    /**
     * A walk ends at the node where the limit stops it, on the way to the first block of the path or to the last one below a node.
     */
    @Test
    public void testNoPageIsReadAfterTheLimit() throws IOException
    {
        int blocks = 50_000;
        List<byte[]> separators = new ArrayList<>();
        long[] blockStarts = new long[blocks];
        separators.add(new byte[0]);
        for (int i = 1; i < blocks; i++)
        {
            separators.add(key(String.format("%06d", i)));
            blockStarts[i] = i * 4096L;
        }
        long[] root = new long[1];
        try (TextInput tree = writeTree(separators, blockStarts, root))
        {
            StringPattern pattern = StringPattern.like("___7__", null);
            assertStopsAtEveryCheck(tree, root[0], blocks, pattern, 10);
        }

        String start = "b".repeat(800);
        List<byte[]> longSeparators = new ArrayList<>();
        longSeparators.add(new byte[0]);
        for (int i = 0; i < start.length(); i += 8)
        {
            String prefix = start.substring(0, i) + 'a';
            for (int j = 0; j < 32; j++)
                longSeparators.add(key(prefix + String.format("%02d", j)));
        }
        longSeparators.add(key(start + 'a'));
        longSeparators.add(key(start + 'b'));
        long[] longStarts = new long[longSeparators.size()];
        for (int i = 1; i < longStarts.length; i++)
            longStarts[i] = i * 4096L;
        try (TextInput tree = writeTree(longSeparators, longStarts, root))
        {
            StringPattern pattern = StringPattern.like(start + "%_b", null);
            // the first three calls are on the way to the first block
            assertStopsAtEveryCheck(tree, root[0], longSeparators.size(), pattern, 4);
        }
    }
}
