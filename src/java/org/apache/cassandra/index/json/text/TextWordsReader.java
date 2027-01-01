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

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryWriter;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.dict.V10StringLeafBlock;
import org.apache.cassandra.index.sai.disk.v10.dict.V10UpperTrie;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;

/**
 * Thread-safe reader over one segment's shared {@link TextFiles#WORDS}, {@link TextFiles#ROWS}, and
 * {@link TextFiles#TREE} files. Each search or cursor clones the underlying {@link IndexInput}s so
 * concurrent readers share immutable state without synchronization.
 */
final class TextWordsReader implements Closeable
{
    private static final int MAX_ENTRIES_OF_BLOCK = V10DictionaryWriter.MAX_UNCOMPRESSED_STRING_ENTRIES;

    private final IndexInput wordsInput;
    private final IndexInput rowsInput;
    private final IndexInput treeInput;
    @Nullable
    private final IndexInput positionsInput;
    private final V10PageSource wordsSource;
    private final V10PageSource rowsSource;
    private final V10PageSource treeSource;
    private final long blocksEnd;
    private final long treeRoot;
    private final int numBlocks;

    /**
     * @param positionsInput {@code null} if no path keeps positions
     */
    TextWordsReader(IndexInput wordsInput, IndexInput rowsInput, IndexInput treeInput, @Nullable IndexInput positionsInput,
                    long blocksEnd, long treeRoot, int numBlocks) throws IOException
    {
        this.wordsInput = wordsInput;
        this.rowsInput = rowsInput;
        this.treeInput = treeInput;
        this.positionsInput = positionsInput;
        this.wordsSource = (V10PageSource) wordsInput;
        this.rowsSource = (V10PageSource) rowsInput;
        this.treeSource = (V10PageSource) treeInput;
        this.blocksEnd = blocksEnd;
        this.treeRoot = treeRoot;
        this.numBlocks = numBlocks;

        if (numBlocks < 0 || blocksEnd < 0L || blocksEnd > wordsInput.length())
            throw new CorruptIndexException("Invalid dictionary bounds: numBlocks=" + numBlocks + ", blocksEnd=" + blocksEnd, wordsInput);
        if (numBlocks > 1 && (treeRoot < 0L || treeRoot >= treeInput.length()))
            throw new CorruptIndexException("Invalid upper trie root " + treeRoot, treeInput);
    }

    int wordReaderCount()
    {
        return numBlocks > 1 ? 2 : 1;
    }

    V10PageCursor newRowsCursor()
    {
        return new V10PageCursor(rowsSource.clone());
    }

    V10PostingList openList(V10SectionB.Entry entry, V10PageCursor reusableCursor, boolean readFrequencies) throws IOException
    {
        return V10PostingList.open(entry, reusableCursor, null, null, readFrequencies, TextWordsWriter.MAX_INLINE_ROWS);
    }

    Lookup newLookup()
    {
        return new Lookup(numBlocks > 1);
    }

    /**
     * Exact term lookup returning an immutable {@link V10SectionB.Entry}, or {@code null} if absent.
     */
    @Nullable
    V10SectionB.Entry find(int path, byte[] word) throws IOException
    {
        if (numBlocks == 0)
            return null;
        return new Lookup(false).find(path, word);
    }

    V10SectionB.Entry validateEntry(V10SectionB.Entry entry) throws CorruptIndexException
    {
        if (!entry.hasFrequencies)
            throw new CorruptIndexException("A word without frequencies", wordsSource.filePath());
        if (entry.isExternal() && entry.listEnd > rowsSource.length())
            throw new CorruptIndexException("External posting list end " + entry.listEnd + " exceeds rows length " + rowsSource.length(), rowsSource.filePath());
        return entry;
    }

    boolean mayMatch(V10SectionB.Entry entry, Bits rows) throws CorruptIndexException
    {
        return entry.mayMatch(rows, rowsSource.filePath());
    }

    V10PostingList openList(V10SectionB.Entry entry, boolean readFrequencies) throws IOException
    {
        return V10PostingList.open(entry, rowsSource, null, null, readFrequencies, TextWordsWriter.MAX_INLINE_ROWS);
    }

    /**
     * @return with frequencies and positions
     */
    V10PostingList openPositions(V10SectionB.Entry entry) throws IOException
    {
        return V10PostingList.open(checkPositions(entry), rowsSource, (V10PageSource) positionsInput, null, true, TextWordsWriter.MAX_INLINE_ROWS);
    }

    String positionsPath()
    {
        return ((V10PageSource) positionsInput).filePath();
    }

    private V10SectionB.Entry checkPositions(V10SectionB.Entry entry) throws CorruptIndexException
    {
        if (positionsInput == null)
            throw new IllegalStateException("No path has positions");
        if (!entry.hasPositions)
            throw new CorruptIndexException("A word without positions", wordsSource.filePath());
        return entry;
    }

    static TextSource.WordRows asWordRows(V10PostingList list)
    {
        return new WordRowsAdapter(list);
    }

    private static final class WordRowsAdapter implements TextSource.WordRows
    {
        private final V10PostingList list;

        private WordRowsAdapter(V10PostingList list)
        {
            this.list = list;
        }

        @Override
        public int next() throws IOException
        {
            return list.nextPosting();
        }

        @Override
        public int advance(int row) throws IOException
        {
            return list.advance(row);
        }

        @Override
        public int frequency() throws IOException
        {
            return list.frequencyChecked();
        }

        @Override
        public int decodedRows(int[] to)
        {
            return list.decodedRows(to);
        }

        @Override
        public void writePositions(DataOutputBuffer out) throws IOException
        {
            list.copyPositions(out);
        }

        @Override
        public void close()
        {
            list.close();
        }
    }

    /**
     * The tree from the starts of words to their blocks, for one thread.
     */
    private final class Tree
    {
        private final V10PageCursor cursor = new V10PageCursor(treeSource.clone());
        private final V10UpperTrie.BlockLocation location = new V10UpperTrie.BlockLocation();

        /**
         * @return the block that has the word if there is one
         */
        private long floor(byte[] key, int length) throws IOException
        {
            location.relOffset = -1L;
            V10UpperTrie.floor(cursor, treeRoot, false, key, 0, length, location);
            if (location.relOffset < 0L || location.relOffset >= blocksEnd)
                throw new CorruptIndexException("Invalid leaf block offset " + location.relOffset, treeSource.filePath());
            return location.relOffset;
        }
    }

    /**
     * Single-thread reusable exact lookup sharing one cloned {@link V10PageSource} for {@link TextFiles#WORDS}
     * and one cursor for {@link TextFiles#TREE}.
     */
    final class Lookup
    {
        private final V10PageCursor wordsCursor = new V10PageCursor(wordsSource.clone());
        private final V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        private final boolean cacheBlock;
        @Nullable
        private V10StringLeafBlock.BlockBounds cachedBounds;
        private long cachedBlockStart = -1L;
        private long cachedNextBlockStart = -1L;
        private long lastBlockStart = -1L;
        private long lastNextBlockStart = -1L;
        @Nullable
        private Tree tree;
        private byte[] keyBuf = new byte[128];

        private Lookup(boolean cacheBlock)
        {
            this.cacheBlock = cacheBlock;
        }

        private int buildKey(int path, byte[] word, int wordOff, int wordLen)
        {
            int keyLen = 2 + wordLen;
            if (keyBuf.length < keyLen)
                keyBuf = new byte[Math.max(keyLen, keyBuf.length * 2)];
            keyBuf[0] = (byte) (path >>> 8);
            keyBuf[1] = (byte) path;
            if (wordLen > 0)
                System.arraycopy(word, wordOff, keyBuf, 2, wordLen);
            return keyLen;
        }

        private long floorBlock(int keyLen) throws IOException
        {
            if (numBlocks <= 1)
                return TextWordsWriter.DATA_HEADER_BYTES;
            if (tree == null)
                tree = new Tree();
            return tree.floor(keyBuf, keyLen);
        }

        /**
         * @return the leaf block that can hold {@code keyBuf[0..keyLen)}, or {@code -1} if it is outside the segment
         */
        private long locateBlock(int keyLen) throws IOException
        {
            if (cachedBlockStart >= 0L)
            {
                int cmpFirst = Arrays.compareUnsigned(keyBuf, 0, keyLen,
                                                      cachedBounds.firstKey, 0, cachedBounds.firstKeyLen);
                if (cmpFirst < 0)
                {
                    if (cachedBlockStart == TextWordsWriter.DATA_HEADER_BYTES)
                        return -1L;
                }
                else if (cmpFirst == 0)
                {
                    return cachedBlockStart;
                }
                else
                {
                    int cmpLast = Arrays.compareUnsigned(keyBuf, 0, keyLen,
                                                         cachedBounds.lastKey, 0, cachedBounds.lastKeyLen);
                    if (cmpLast <= 0)
                        return cachedBlockStart;
                    if (cachedNextBlockStart >= blocksEnd)
                        return -1L;
                }
            }
            return floorBlock(keyLen);
        }

        private void recordLoadedBlock(long blockStart) throws CorruptIndexException
        {
            if (!cacheBlock)
                return;
            if (blockStart != cachedBlockStart && (blockStart == lastBlockStart || blockStart == lastNextBlockStart))
            {
                cachedBlockStart = -1L;
                if (cachedBounds == null)
                    cachedBounds = new V10StringLeafBlock.BlockBounds();
                V10StringLeafBlock.readBounds(view.secABuf, view.secAOff, view.secALen,
                                              view.entryCount, view.flags, cachedBounds, wordsCursor.filePath());
                cachedNextBlockStart = view.nextBlockStart;
                cachedBlockStart = blockStart;
            }
            lastBlockStart = blockStart;
            lastNextBlockStart = view.nextBlockStart;
        }

        @Nullable
        V10SectionB.Entry find(int path, byte[] word) throws IOException
        {
            return find(path, word, false);
        }

        /**
         * @param readPositions whether the entry is for {@link #openPositions}
         */
        @Nullable
        V10SectionB.Entry find(int path, byte[] word, boolean readPositions) throws IOException
        {
            if (numBlocks == 0)
                return null;
            int keyLen = buildKey(path, word, 0, word.length);
            long blockStart = locateBlock(keyLen);
            if (blockStart < 0L)
                return null;
            try
            {
                V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, null, MAX_ENTRIES_OF_BLOCK, view);
                recordLoadedBlock(blockStart);
                int idx = V10StringLeafBlock.search(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                    keyBuf, 0, keyLen, wordsCursor.filePath());
                if (idx < 0)
                    return null;
                V10BlockCodec.ensureSectionBLoaded(wordsCursor, blockStart, view);
                if (readPositions)
                    return validateEntry(V10SectionB.readEntry(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, idx, TextWordsWriter.MAX_INLINE_ROWS, wordsCursor.filePath()));
                return validateEntry(V10SectionB.readEntryWithoutPositions(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, idx, TextWordsWriter.MAX_INLINE_ROWS, wordsCursor.filePath()));
            }
            finally
            {
                view.clearBuffers();
            }
        }

        long documents(int path, byte[] word) throws IOException
        {
            if (numBlocks == 0)
                return 0;
            int keyLen = buildKey(path, word, 0, word.length);
            long blockStart = locateBlock(keyLen);
            if (blockStart < 0L)
                return 0;
            try
            {
                V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, null, MAX_ENTRIES_OF_BLOCK, view);
                recordLoadedBlock(blockStart);
                int idx = V10StringLeafBlock.search(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                    keyBuf, 0, keyLen, wordsCursor.filePath());
                if (idx < 0)
                    return 0;
                V10BlockCodec.ensureSectionBLoaded(wordsCursor, blockStart, view);
                return V10SectionB.readDocFreq(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, idx, TextWordsWriter.MAX_INLINE_ROWS, wordsCursor.filePath());
            }
            finally
            {
                view.clearBuffers();
            }
        }

        void seekStart(int path, byte[] prefix) throws IOException
        {
            if (numBlocks == 0)
                return;
            int keyLen = buildKey(path, prefix, 0, prefix.length);
            long blockStart = floorBlock(keyLen);
            try
            {
                V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, null, MAX_ENTRIES_OF_BLOCK, view);
                int res = V10StringLeafBlock.search(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                    keyBuf, 0, keyLen, wordsCursor.filePath());
                int idx = res >= 0 ? res : ~res;
                if (idx >= view.entryCount && view.nextBlockStart < blocksEnd)
                    V10BlockCodec.readSectionAOnly(wordsCursor, view.nextBlockStart, blocksEnd, null, MAX_ENTRIES_OF_BLOCK, view);
            }
            finally
            {
                view.clearBuffers();
            }
        }
    }

    private static byte[] key(int path, byte[] word)
    {
        byte[] key = new byte[2 + word.length];
        key[0] = (byte) (path >>> 8);
        key[1] = (byte) path;
        System.arraycopy(word, 0, key, 2, word.length);
        return key;
    }

    /**
     * @return a key after those of all words that begin with the prefix, and not after any other one that is after these
     */
    private static byte[] keyAfter(int path, byte[] prefix)
    {
        byte[] key = key(path, prefix);
        // no byte of UTF-8 is the largest one, and there are never so many paths
        for (int i = key.length - 1; ++key[i] == 0; i--);
        return key;
    }

    /**
     * @param prefix of words, in UTF-8
     * @return about how many blocks have words that begin with it
     */
    long blocksWith(int path, byte[] prefix) throws IOException
    {
        if (numBlocks <= 1)
            return numBlocks;
        byte[] from = key(path, prefix);
        byte[] to = keyAfter(path, prefix);
        Tree tree = new Tree();
        long bytes = tree.floor(to, to.length) - tree.floor(from, from.length);
        return 1 + bytes * numBlocks / blocksEnd;
    }

    interface RowPrefetcher
    {
        void ask(Prefetches loads, V10SectionB.Entry entry, int first, int last) throws IOException;
    }

    /**
     * Seekable cursor over all words of one path for pattern expansion and statistics.
     */
    RowText.RowWords wordList(int path, RowPrefetcher prefetcher)
    {
        return new PathWordList(path, prefetcher);
    }

    /**
     * Sequential streaming source of all words of one path for merges (reads through {@code openWhole} inputs).
     */
    TextSource.SourceWords sourceWords(int path, boolean hasPositions)
    {
        return new PathSourceWords(path, hasPositions);
    }

    private class PathBlockWalk
    {
        final int path;
        final byte pathHi;
        final byte pathLo;
        final V10PageCursor wordsCursor = new V10PageCursor(wordsSource.clone());
        @Nullable
        V10PageCursor rowsCursor;
        final V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        final V10StringLeafBlock.TermCursor termCursor = new V10StringLeafBlock.TermCursor();
        @Nullable
        private Tree tree;
        private byte[] keyBuf = new byte[128];
        long currentBlockStart = -1L;
        boolean valid;

        PathBlockWalk(int path)
        {
            this.path = path;
            this.pathHi = (byte) (path >>> 8);
            this.pathLo = (byte) path;
        }

        boolean seekKey(@Nullable ByteBuffer from) throws IOException
        {
            valid = false;
            if (numBlocks == 0)
                return false;
            int len = from == null ? 0 : from.remaining();
            int keyLen = 2 + len;
            if (keyBuf.length < keyLen)
                keyBuf = new byte[Math.max(keyLen, keyBuf.length * 2)];
            keyBuf[0] = pathHi;
            keyBuf[1] = pathLo;
            if (len > 0)
                from.duplicate().get(keyBuf, 2, len);

            long blockStart;
            if (numBlocks > 1)
            {
                if (tree == null)
                    tree = new Tree();
                blockStart = tree.floor(keyBuf, keyLen);
            }
            else
            {
                blockStart = TextWordsWriter.DATA_HEADER_BYTES;
            }

            V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, null, MAX_ENTRIES_OF_BLOCK, view);
            int res = V10StringLeafBlock.search(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                keyBuf, 0, keyLen, wordsCursor.filePath());
            int idx = res >= 0 ? res : ~res;
            if (idx >= view.entryCount)
            {
                if (view.nextBlockStart >= blocksEnd)
                {
                    termCursor.clear();
                    view.clearBuffers();
                    return false;
                }
                blockStart = view.nextBlockStart;
                V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, null, MAX_ENTRIES_OF_BLOCK, view);
                idx = 0;
            }
            currentBlockStart = blockStart;
            termCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags, idx, wordsCursor.filePath());
            return checkCurrentInPath();
        }

        boolean nextEntry() throws IOException
        {
            if (!valid)
                return false;
            if (termCursor.next())
                return checkCurrentInPath();
            if (view.nextBlockStart >= blocksEnd)
            {
                valid = false;
                termCursor.clear();
                view.clearBuffers();
                return false;
            }
            currentBlockStart = view.nextBlockStart;
            V10BlockCodec.readSectionAOnly(wordsCursor, currentBlockStart, blocksEnd, null, MAX_ENTRIES_OF_BLOCK, view);
            termCursor.reset(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags, 0, wordsCursor.filePath());
            return checkCurrentInPath();
        }

        private boolean checkCurrentInPath()
        {
            if (!termCursor.hasCurrent())
            {
                valid = false;
                termCursor.clear();
                view.clearBuffers();
                return false;
            }
            byte[] buf = termCursor.currentBuffer();
            int len = termCursor.currentLength();
            if (len < 2 || buf[0] != pathHi || buf[1] != pathLo)
            {
                valid = false;
                termCursor.clear();
                view.clearBuffers();
                return false;
            }
            valid = true;
            return true;
        }

        V10SectionB.Entry currentEntry() throws IOException
        {
            V10BlockCodec.ensureSectionBLoaded(wordsCursor, currentBlockStart, view);
            return validateEntry(V10SectionB.readEntryWithoutPositions(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags,
                                                                        termCursor.currentEntryIdx(), TextWordsWriter.MAX_INLINE_ROWS, wordsCursor.filePath()));
        }

        TextSource.WordRows openCurrentRows(boolean readFrequencies) throws IOException
        {
            V10SectionB.Entry entry = currentEntry();
            if (entry.isExternal())
            {
                if (rowsCursor == null)
                    rowsCursor = new V10PageCursor(rowsSource.clone());
                return asWordRows(V10PostingList.open(entry, rowsCursor, null, null, readFrequencies, TextWordsWriter.MAX_INLINE_ROWS));
            }
            return asWordRows(V10PostingList.open(entry, rowsSource, null, null, readFrequencies, TextWordsWriter.MAX_INLINE_ROWS));
        }
    }

    private final class PathWordList extends PathBlockWalk implements RowText.RowWords
    {
        private final RowPrefetcher prefetcher;
        private boolean inPatternWalk;
        /** Made for the first pattern. */
        @Nullable
        private PatternWalk walk;

        private PathWordList(int path, RowPrefetcher prefetcher)
        {
            super(path);
            this.prefetcher = prefetcher;
        }

        @Override
        public boolean seek(ByteBuffer from) throws IOException
        {
            inPatternWalk = false;
            return seekKey(from);
        }

        @Override
        public boolean next() throws IOException
        {
            inPatternWalk = false;
            return nextEntry();
        }

        @Override
        public ByteBuffer word()
        {
            if (inPatternWalk)
                return ByteBuffer.wrap(walk.words, walk.wordStarts[walk.matchPos], walk.wordLengths[walk.matchPos]).slice();
            return ByteBuffer.wrap(termCursor.currentBuffer(), 2, termCursor.currentLength() - 2).slice();
        }

        @Override
        public long documents() throws IOException
        {
            int entryIdx = inPatternWalk ? walk.entryIndices[walk.matchPos] : termCursor.currentEntryIdx();
            V10BlockCodec.ensureSectionBLoaded(wordsCursor, currentBlockStart, view);
            return V10SectionB.readDocFreq(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags,
                                           entryIdx, TextWordsWriter.MAX_INLINE_ROWS, wordsCursor.filePath());
        }

        @Override
        V10SectionB.Entry currentEntry() throws IOException
        {
            if (!inPatternWalk)
                return super.currentEntry();
            V10BlockCodec.ensureSectionBLoaded(wordsCursor, currentBlockStart, view);
            return validateEntry(V10SectionB.readEntryWithoutPositions(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags,
                                                                        walk.entryIndices[walk.matchPos], TextWordsWriter.MAX_INLINE_ROWS, wordsCursor.filePath()));
        }

        @Override
        public RowIterator rows() throws IOException
        {
            return openCurrentRows(false);
        }

        @Override
        public V10SectionB.Entry entry() throws IOException
        {
            return currentEntry();
        }

        @Override
        public void collectRows(V10SectionB.RowCollector rows) throws IOException
        {
            int entryIdx = inPatternWalk ? walk.entryIndices[walk.matchPos] : termCursor.currentEntryIdx();
            collectRows(entryIdx, entryIdx + 1, rows);
        }

        @Override
        public void collectRows(StringPattern pattern, V10SectionB.RowCollector rows, IntPredicate canGoOn) throws IOException
        {
            if (pattern.isPrefix())
            {
                collectRowsOfPrefix(pattern.prefix(), rows, canGoOn);
                return;
            }
            try
            {
                for (boolean hasMatch = startMatching(pattern, canGoOn); hasMatch; hasMatch = canGoOn.test(walk.matchCount * SearchSteps.WORD_WALKED) && advanceMatchBlock(canGoOn))
                {
                    int[] entries = walk.entryIndices;
                    for (int i = 0, end; i < walk.matchCount; i = end)
                    {
                        end = i + 1;
                        while (end < walk.matchCount && entries[end] == entries[end - 1] + 1)
                            end++;
                        collectRows(entries[i], entries[end - 1] + 1, rows);
                    }
                }
            }
            finally
            {
                valid = false;
                view.clearBuffers();
            }
        }

        /**
         * Compares no words but those where a block is searched for the first and the last one.
         */
        private void collectRowsOfPrefix(byte[] prefix, V10SectionB.RowCollector rows, IntPredicate canGoOn) throws IOException
        {
            byte[] after = keyAfter(path, prefix);
            try
            {
                boolean hasBlock = canGoOn.test(SearchSteps.JUMP) && seek(ByteBuffer.wrap(prefix));
                int from = hasBlock ? termCursor.currentEntryIdx() : 0;
                while (hasBlock)
                {
                    int found = V10StringLeafBlock.search(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags, after, 0, after.length, wordsCursor.filePath());
                    int to = found >= 0 ? found : ~found;
                    if (from < to)
                        collectRows(from, to, rows);
                    hasBlock = canGoOn.test(SearchSteps.BLOCK + (to - from) * SearchSteps.WORD_WALKED) && to == view.entryCount && view.nextBlockStart < blocksEnd;
                    if (hasBlock)
                    {
                        currentBlockStart = view.nextBlockStart;
                        V10BlockCodec.readSectionAOnly(wordsCursor, currentBlockStart, blocksEnd, null, MAX_ENTRIES_OF_BLOCK, view);
                        from = 0;
                    }
                }
            }
            finally
            {
                valid = false;
                termCursor.clear();
                view.clearBuffers();
            }
        }

        private void collectRows(int from, int to, V10SectionB.RowCollector rows) throws IOException
        {
            V10BlockCodec.ensureSectionBLoaded(wordsCursor, currentBlockStart, view);
            if ((view.flags & V10BlockCodec.FLAG_HAS_FREQUENCIES) == 0)
                throw new CorruptIndexException("A word without frequencies", wordsCursor.filePath());
            V10SectionB.collectRange(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, from, to, rows, wordsCursor.filePath());
        }

        @Override
        public int charactersAfter(byte[] start, int most)
        {
            return RankedText.charactersAfter(start, termCursor.currentBuffer(), 2, termCursor.currentLength(), most);
        }

        @Override
        public void askForRows(Prefetches loads, int first, int last) throws IOException
        {
            prefetcher.ask(loads, currentEntry(), first, last);
        }

        @Override
        public boolean supportsPatternWalk(StringPattern pattern)
        {
            return !pattern.isOneString() && pattern.liveTable() != null;
        }

        @Override
        public boolean startMatching(StringPattern pattern, IntPredicate spendSteps) throws IOException
        {
            inPatternWalk = true;
            valid = false;
            V10UpperTrie.DfaLiveTable table = pattern.liveTable();
            if (numBlocks == 0 || !table.isStartLive())
                return false;

            if (walk == null)
                walk = new PatternWalk();
            walk.start(table, !pattern.isLengthLimited());
            if (numBlocks == 1)
            {
                walk.blocks.reset();
                walk.blocks.add(TextWordsWriter.DATA_HEADER_BYTES);
            }
            else
            {
                V10PageSource tree = treeSource.clone();
                try
                {
                    if (!V10UpperTrie.collectAutomatonBlocks(tree, treeRoot, blocksEnd, numBlocks, path, pattern.prefix(), table,
                                                             nodes -> spendSteps.test(nodes * SearchSteps.WORD_WALKED), walk.blocks))
                        return false;
                }
                finally
                {
                    tree.release();
                }
            }
            return advanceMatchBlock(spendSteps);
        }

        @Override
        public boolean nextMatch(IntPredicate spendSteps) throws IOException
        {
            if (!inPatternWalk || !valid)
                return false;
            if (++walk.matchPos < walk.matchCount)
                return true;
            return advanceMatchBlock(spendSteps);
        }

        private boolean advanceMatchBlock(IntPredicate spendSteps) throws IOException
        {
            valid = false;
            while (true)
            {
                long blockStart = walk.nextBlock(blocksEnd);
                if (blockStart < 0L)
                {
                    view.clearBuffers();
                    return false;
                }
                boolean isSequential = blockStart == walk.sequentialNextBlock;
                currentBlockStart = blockStart;
                V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, null, MAX_ENTRIES_OF_BLOCK, view);
                walk.sequentialNextBlock = view.nextBlockStart;
                int scanSteps = (isSequential ? SearchSteps.BLOCK : SearchSteps.JUMP)
                                + SearchSteps.wordsWalked(view.entryCount, walk.readsAllBytes ? view.secALen : 0);
                if (!spendSteps.test(scanSteps))
                {
                    view.clearBuffers();
                    return false;
                }
                walk.startBlock();
                V10StringLeafBlock.scanPathAutomaton(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                     pathHi, pathLo, walk.table, walk.scanState, walk, wordsCursor.filePath());
                if (walk.matchCount > 0)
                {
                    valid = true;
                    return true;
                }
            }
        }
    }

    /**
     * The blocks that can have words for a pattern, and those words of the current one.
     */
    private static final class PatternWalk implements V10StringLeafBlock.PathEntryVisitor
    {
        private final V10UpperTrie.BlockOffsetCollector blocks = new V10UpperTrie.BlockOffsetCollector();
        private final V10StringLeafBlock.ScanState scanState = new V10StringLeafBlock.ScanState();
        private final int[] entryIndices = new int[MAX_ENTRIES_OF_BLOCK];
        private final int[] wordStarts = new int[MAX_ENTRIES_OF_BLOCK];
        private final int[] wordLengths = new int[MAX_ENTRIES_OF_BLOCK];
        private byte[] words = new byte[512];
        private int wordsLength;
        private int matchCount;
        private int matchPos;
        private V10UpperTrie.DfaLiveTable table;
        private boolean readsAllBytes;
        private int nextBlockIdx;
        private long sequentialNextBlock;

        private void start(V10UpperTrie.DfaLiveTable table, boolean readsAllBytes)
        {
            this.table = table;
            this.readsAllBytes = readsAllBytes;
            nextBlockIdx = 0;
            sequentialNextBlock = -1L;
        }

        /**
         * @return -1 after the last one
         */
        private long nextBlock(long blocksEnd)
        {
            if (nextBlockIdx < blocks.count)
                return blocks.offsets[nextBlockIdx++];
            boolean hasNext = blocks.fallbackSequential && sequentialNextBlock <= blocks.endRel && sequentialNextBlock < blocksEnd;
            return hasNext ? sequentialNextBlock : -1L;
        }

        private void startBlock()
        {
            wordsLength = 0;
            matchCount = 0;
            matchPos = 0;
        }

        @Override
        public void visit(byte[] termBuf, int termLen, int entryIdx)
        {
            int length = termLen - 2;
            if (words.length < wordsLength + length)
                words = Arrays.copyOf(words, Math.max(wordsLength + length, words.length * 2));
            System.arraycopy(termBuf, 2, words, wordsLength, length);
            entryIndices[matchCount] = entryIdx;
            wordStarts[matchCount] = wordsLength;
            wordLengths[matchCount] = length;
            wordsLength += length;
            matchCount++;
        }
    }

    private final class PathSourceWords extends PathBlockWalk implements TextSource.SourceWords
    {
        private final BytesRef currentWord = new BytesRef();
        private final boolean hasPositions;
        /** Made for the first word if the path has positions. */
        private V10PageCursor positionsCursor;
        private V10PageCursor inlinePositionsCursor;
        private final V10SectionB.BlockCursor entries = new V10SectionB.BlockCursor();
        private long blockOfEntries = -1;
        private boolean started;

        private PathSourceWords(int path, boolean hasPositions)
        {
            super(path);
            this.hasPositions = hasPositions;
        }

        @Nullable
        @Override
        public BytesRef next() throws IOException
        {
            boolean hasNext;
            if (!started)
            {
                started = true;
                hasNext = seekKey(null);
            }
            else
            {
                hasNext = nextEntry();
            }
            if (!hasNext)
                return null;
            currentWord.bytes = termCursor.currentBuffer();
            currentWord.offset = 2;
            currentWord.length = termCursor.currentLength() - 2;
            return currentWord;
        }

        @Override
        public TextSource.WordRows rows() throws IOException
        {
            if (!hasPositions)
                return openCurrentRows(true);
            if (rowsCursor == null)
            {
                rowsCursor = new V10PageCursor(rowsSource.clone());
                positionsCursor = new V10PageCursor(((V10PageSource) positionsInput).clone());
                inlinePositionsCursor = new V10PageCursor(((V10PageSource) positionsInput).clone());
            }
            // goes through the entries of a leaf once, where the place of the positions of each depends on those before it
            if (blockOfEntries != currentBlockStart)
            {
                V10BlockCodec.ensureSectionBLoaded(wordsCursor, currentBlockStart, view);
                entries.reset(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, wordsCursor.filePath());
                blockOfEntries = currentBlockStart;
            }
            return asWordRows((V10PostingList) entries.openPostingAt(termCursor.currentEntryIdx(), true, true, null, rowsCursor, null, inlinePositionsCursor, positionsCursor, null, null, true));
        }
    }

    @Override
    public void close() throws IOException
    {
        IOUtils.close(wordsInput, rowsInput, treeInput, positionsInput);
    }
}
