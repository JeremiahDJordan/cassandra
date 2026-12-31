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
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryWriter;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.Throwables;
import org.apache.lucene.store.IndexOutput;

/**
 * Writes all analyzed paths of a segment into one shared {@link TextFiles#WORDS} + {@link TextFiles#ROWS}
 * file pair and a page-aligned {@link TextFiles#TREE} separator trie. Each key is prefixed with its 2-byte
 * big-endian path number so leaf block prefixes absorb the path overhead.
 */
@NotThreadSafe
final class TextWordsWriter implements Closeable
{
    static final int DATA_MAGIC = 0x54584A41;
    static final int DATA_VERSION = 1;
    static final int DATA_HEADER_BYTES = 16;
    static final int DATA_FOOTER_BYTES = 16;
    /** A longer list has blocks of its own, whose impacts let a ranked search leave some out. */
    static final int MAX_INLINE_ROWS = 128;
    private static final int MAX_KEPT_BYTES = 1 << 20;

    private final IndexOutput wordsOutput;
    private final IndexOutput rowsOutput;
    @Nullable
    private final IndexOutput positionsOutput;
    private final V10DictionaryWriter writer;
    private final int[] rowBuffer = new int[MAX_INLINE_ROWS];
    private final int[] frequencyBuffer = new int[MAX_INLINE_ROWS];
    private byte[] keyBuffer = new byte[128];
    /** Of the rows in the buffer. */
    private DataOutputBuffer positions;
    private int[] positionOffsets;
    private int[] positionLengths;
    private V10DictionaryWriter.StandaloneResult result;

    /**
     * @param hasPositions whether a path keeps the positions of its words
     */
    static TextWordsWriter open(TextFiles files, boolean hasPositions) throws IOException
    {
        IndexOutput words = files.create(TextFiles.WORDS);
        IndexOutput rows = null;
        IndexOutput positions = null;
        try
        {
            rows = files.create(TextFiles.ROWS);
            if (hasPositions)
                positions = files.create(TextFiles.POSITIONS);
            return new TextWordsWriter(words, rows, positions);
        }
        catch (Throwable t)
        {
            Throwables.close(t, positions, rows, words);
            throw t;
        }
    }

    private TextWordsWriter(IndexOutput wordsOutput, IndexOutput rowsOutput, @Nullable IndexOutput positionsOutput) throws IOException
    {
        this.wordsOutput = wordsOutput;
        this.rowsOutput = rowsOutput;
        this.positionsOutput = positionsOutput;
        writeDataHeader(wordsOutput);
        writeDataHeader(rowsOutput);
        if (positionsOutput != null)
        {
            writeDataHeader(positionsOutput);
            positions = new DataOutputBuffer();
            positionOffsets = new int[MAX_INLINE_ROWS];
            positionLengths = new int[MAX_INLINE_ROWS];
        }
        this.writer = V10DictionaryWriter.forOutputs(wordsOutput, rowsOutput, positionsOutput == null ? null : () -> positionsOutput, true);
        writer.setMaxInlineRows(MAX_INLINE_ROWS);
    }

    static void writeDataHeader(IndexOutput out) throws IOException
    {
        out.writeInt(DATA_MAGIC);
        out.writeInt(DATA_VERSION);
        out.writeLong(0L);
    }

    static void writeDataFooter(IndexOutput out) throws IOException
    {
        out.writeInt(~DATA_MAGIC);
        out.writeInt(0);
        out.writeLong(0L);
    }

    void setEncodedLengths(byte[] encodedLengths)
    {
        writer.setEncodedDocLengths(encodedLengths);
    }

    /**
     * Adds one strictly ascending {@code (path, word)} entry with its sorted rows and frequencies.
     *
     * @param hasPositions whether the path keeps the positions of its words
     */
    void add(int path, byte[] wordBytes, int wordOff, int wordLen, TextSource.WordRows rows, boolean hasPositions) throws IOException
    {
        int row = rows.next();
        if (row == RowIterator.END)
            return;

        int keyLen = 2 + wordLen;
        if (keyBuffer.length < keyLen)
            keyBuffer = new byte[Math.max(keyLen, keyBuffer.length * 2)];
        keyBuffer[0] = (byte) (path >>> 8);
        keyBuffer[1] = (byte) path;
        System.arraycopy(wordBytes, wordOff, keyBuffer, 2, wordLen);

        int size = 0;
        boolean isStarted = false;
        for (; row != RowIterator.END; row = rows.next())
        {
            if (size == MAX_INLINE_ROWS)
            {
                if (!isStarted)
                    writer.startTerm(keyBuffer, 0, keyLen, hasPositions);
                isStarted = true;
                addRows(size, hasPositions);
                size = 0;
            }
            if (hasPositions)
            {
                positionOffsets[size] = positions.getLength();
                rows.writePositions(positions);
                positionLengths[size] = positions.getLength() - positionOffsets[size];
            }
            rowBuffer[size] = row;
            frequencyBuffer[size++] = rows.frequency();
        }
        if (isStarted)
        {
            addRows(size, hasPositions);
            writer.finishTerm();
            return;
        }
        if (!hasPositions)
        {
            writer.addRaw(keyBuffer, 0, keyLen, rowBuffer, frequencyBuffer, size);
            return;
        }
        writer.addRawWithPositions(keyBuffer, 0, keyLen, rowBuffer, frequencyBuffer, size, positions.getData(), positionOffsets, positionLengths);
        positions = emptied(positions);
    }

    private void addRows(int size, boolean hasPositions) throws IOException
    {
        if (!hasPositions)
        {
            writer.addTermRows(rowBuffer, frequencyBuffer, 0, size);
            return;
        }
        writer.addTermRowsWithPositions(rowBuffer, frequencyBuffer, 0, size, positions.getData(), positionOffsets, positionLengths);
        positions = emptied(positions);
    }

    /**
     * @return the buffer without its bytes, or a new one after a word with very many positions
     */
    static DataOutputBuffer emptied(DataOutputBuffer positions)
    {
        if (positions.getLength() > MAX_KEPT_BYTES)
            return new DataOutputBuffer();
        positions.clear();
        return positions;
    }

    /**
     * Flushes the final leaf block and writes the separator upper trie to {@code treeOutput}.
     */
    void finish(IndexOutput treeOutput) throws IOException
    {
        result = writer.finishBlocks(treeOutput);
        writeDataFooter(wordsOutput);
        writeDataFooter(rowsOutput);
        if (positionsOutput != null)
            writeDataFooter(positionsOutput);
    }

    long blocksEnd()
    {
        return result.blocksEnd;
    }

    long treeRoot()
    {
        return result.trieRoot;
    }

    int numBlocks()
    {
        return result.numBlocks;
    }

    long wordsLength()
    {
        return wordsOutput.getFilePointer();
    }

    long wordsChecksum() throws IOException
    {
        return wordsOutput.getChecksum();
    }

    long rowsLength()
    {
        return rowsOutput.getFilePointer();
    }

    long rowsChecksum() throws IOException
    {
        return rowsOutput.getChecksum();
    }

    /**
     * @return {@code null} if no path keeps positions
     */
    @Nullable
    IndexOutput positionsOutput()
    {
        return positionsOutput;
    }

    @Override
    public void close() throws IOException
    {
        Throwable fail = Throwables.close(null, writer, positions, wordsOutput, rowsOutput, positionsOutput);
        Throwables.maybeFail(fail, IOException.class);
    }
}
