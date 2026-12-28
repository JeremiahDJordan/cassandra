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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageSource;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.dict.V10StringLeafBlock;
import org.apache.cassandra.index.sai.disk.v10.dict.V10UpperTrie;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.IOUtils;

/**
 * Thread-safe reader over one segment's shared {@link TextFiles#WORDS}, {@link TextFiles#ROWS}, and
 * {@link TextFiles#TREE} files. Each search or cursor clones the underlying {@link IndexInput}s so
 * concurrent readers share immutable state without synchronization.
 */
final class TextWordsReader implements Closeable
{
    private final IndexInput wordsInput;
    private final IndexInput rowsInput;
    private final IndexInput treeInput;
    private final V10PageSource wordsSource;
    private final V10PageSource rowsSource;
    private final V10PageSource treeSource;
    private final long blocksEnd;
    private final long treeRoot;
    private final int numBlocks;

    TextWordsReader(IndexInput wordsInput, IndexInput rowsInput, IndexInput treeInput,
                    long blocksEnd, long treeRoot, int numBlocks) throws IOException
    {
        this.wordsInput = wordsInput;
        this.rowsInput = rowsInput;
        this.treeInput = treeInput;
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
        return V10PostingList.open(entry, reusableCursor, readFrequencies);
    }

    Lookup newLookup()
    {
        return new Lookup();
    }

    /**
     * Exact term lookup returning an immutable {@link V10SectionB.Entry}, or {@code null} if absent.
     */
    @Nullable
    V10SectionB.Entry find(int path, byte[] word) throws IOException
    {
        if (numBlocks == 0)
            return null;
        return new Lookup().find(path, word);
    }

    long documents(int path, byte[] word) throws IOException
    {
        if (numBlocks == 0)
            return 0;
        return new Lookup().documents(path, word);
    }

    V10PostingList openList(V10SectionB.Entry entry, boolean readFrequencies) throws IOException
    {
        return V10PostingList.open(entry, rowsSource, readFrequencies);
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
            return list.next();
        }

        @Override
        public int advance(int row) throws IOException
        {
            return list.advance(row);
        }

        @Override
        public int frequency() throws IOException
        {
            return list.frequency();
        }

        @Override
        public void close()
        {
            list.close();
        }
    }

    /**
     * Single-thread reusable exact lookup sharing one cloned {@link V10PageSource} for {@link TextFiles#WORDS}
     * and one {@link V10UpperTrie.FloorWalker} for {@link TextFiles#TREE}.
     */
    final class Lookup
    {
        private final V10PageCursor wordsCursor = new V10PageCursor(wordsSource.clone());
        private final V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        @Nullable
        private V10UpperTrie.FloorWalker walker;
        private byte[] keyBuf = new byte[128];

        private Lookup()
        {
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
            if (walker == null)
            {
                try
                {
                    walker = new V10UpperTrie.FloorWalker(new V10PageCursor.InputRebufferer(treeSource.clone()), treeRoot, treeSource.length(), treeSource.filePath());
                }
                catch (UncheckedIOException e)
                {
                    throw e.getCause();
                }
            }
            long blockStart = walker.floor(keyBuf, 0, keyLen);
            if (blockStart < 0L || blockStart >= blocksEnd)
                throw new CorruptIndexException("Invalid leaf block offset " + blockStart, wordsCursor.filePath());
            return blockStart;
        }

        @Nullable
        V10SectionB.Entry find(int path, byte[] word) throws IOException
        {
            if (numBlocks == 0)
                return null;
            int keyLen = buildKey(path, word, 0, word.length);
            long blockStart = floorBlock(keyLen);
            try
            {
                V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, view);
                int idx = V10StringLeafBlock.search(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                    keyBuf, 0, keyLen, wordsCursor.filePath());
                if (idx < 0)
                    return null;
                V10BlockCodec.ensureSectionBLoaded(wordsCursor, blockStart, view);
                return V10SectionB.readEntry(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, idx, wordsCursor.filePath());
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
            long blockStart = floorBlock(keyLen);
            try
            {
                V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, view);
                int idx = V10StringLeafBlock.search(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                    keyBuf, 0, keyLen, wordsCursor.filePath());
                if (idx < 0)
                    return 0;
                V10BlockCodec.ensureSectionBLoaded(wordsCursor, blockStart, view);
                return V10SectionB.readDocFreq(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags, idx, wordsCursor.filePath());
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
                V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, view);
                int res = V10StringLeafBlock.search(view.secABuf, view.secAOff, view.secALen, view.entryCount, view.flags,
                                                    keyBuf, 0, keyLen, wordsCursor.filePath());
                int idx = res >= 0 ? res : ~res;
                if (idx >= view.entryCount && view.nextBlockStart < blocksEnd)
                    V10BlockCodec.readSectionAOnly(wordsCursor, view.nextBlockStart, blocksEnd, view);
            }
            finally
            {
                view.clearBuffers();
            }
        }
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
    TextSource.SourceWords sourceWords(int path)
    {
        return new PathSourceWords(path);
    }

    private class PathBlockWalk
    {
        final byte pathHi;
        final byte pathLo;
        final V10PageCursor wordsCursor = new V10PageCursor(wordsSource.clone());
        @Nullable
        private V10PageCursor rowsCursor;
        final V10BlockCodec.BlockView view = new V10BlockCodec.BlockView();
        final V10StringLeafBlock.TermCursor termCursor = new V10StringLeafBlock.TermCursor();
        @Nullable
        private V10UpperTrie.FloorWalker walker;
        private byte[] keyBuf = new byte[128];
        long currentBlockStart = -1L;
        boolean valid;

        PathBlockWalk(int path)
        {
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
                if (walker == null)
                {
                    try
                    {
                        walker = new V10UpperTrie.FloorWalker(new V10PageCursor.InputRebufferer(treeSource.clone()), treeRoot, treeSource.length(), treeSource.filePath());
                    }
                    catch (UncheckedIOException e)
                    {
                        throw e.getCause();
                    }
                }
                blockStart = walker.floor(keyBuf, 0, keyLen);
            }
            else
            {
                blockStart = TextWordsWriter.DATA_HEADER_BYTES;
            }
            if (blockStart < 0L || blockStart >= blocksEnd)
                throw new CorruptIndexException("Invalid leaf block offset " + blockStart, wordsCursor.filePath());

            V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, view);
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
                V10BlockCodec.readSectionAOnly(wordsCursor, blockStart, blocksEnd, view);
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
            V10BlockCodec.readSectionAOnly(wordsCursor, currentBlockStart, blocksEnd, view);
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
            return V10SectionB.readEntry(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags,
                                         termCursor.currentEntryIdx(), wordsCursor.filePath());
        }

        TextSource.WordRows openCurrentRows(boolean readFrequencies) throws IOException
        {
            V10SectionB.Entry entry = currentEntry();
            if (entry.isExternal())
            {
                if (rowsCursor == null)
                    rowsCursor = new V10PageCursor(rowsSource.clone());
                return asWordRows(V10PostingList.open(entry, rowsCursor, readFrequencies));
            }
            return asWordRows(V10PostingList.open(entry, rowsSource, readFrequencies));
        }
    }

    private final class PathWordList extends PathBlockWalk implements RowText.RowWords
    {
        private final RowPrefetcher prefetcher;

        private PathWordList(int path, RowPrefetcher prefetcher)
        {
            super(path);
            this.prefetcher = prefetcher;
        }

        @Override
        public boolean seek(ByteBuffer from) throws IOException
        {
            return seekKey(from);
        }

        @Override
        public boolean next() throws IOException
        {
            return nextEntry();
        }

        @Override
        public ByteBuffer word()
        {
            return ByteBuffer.wrap(termCursor.currentBuffer(), 2, termCursor.currentLength() - 2).slice();
        }

        @Override
        public long documents() throws IOException
        {
            V10BlockCodec.ensureSectionBLoaded(wordsCursor, currentBlockStart, view);
            return V10SectionB.readDocFreq(view.secBBuf, view.secBOff, view.secBLen, view.entryCount, view.flags,
                                           termCursor.currentEntryIdx(), wordsCursor.filePath());
        }

        @Override
        public RowIterator rows() throws IOException
        {
            return openCurrentRows(false);
        }

        @Override
        public void askForRows(Prefetches loads, int first, int last) throws IOException
        {
            prefetcher.ask(loads, currentEntry(), first, last);
        }
    }

    private final class PathSourceWords extends PathBlockWalk implements TextSource.SourceWords
    {
        private final BytesRef currentWord = new BytesRef();
        private boolean started;

        private PathSourceWords(int path)
        {
            super(path);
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
            return openCurrentRows(true);
        }
    }

    @Override
    public void close() throws IOException
    {
        IOUtils.close(wordsInput, rowsInput, treeInput);
    }
}
