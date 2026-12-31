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

import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import java.util.BitSet;
import javax.annotation.Nullable;

import org.agrona.collections.LongArrayList;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v1.trie.TrieTermsDictionaryReader;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.tries.IncrementalTrieWriter;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.util.LSBRadixSorter;

import static org.apache.cassandra.index.sai.disk.json.SegmentFiles.Component;

/**
 * Writes a segment from its keys in ascending order.
 * <p>
 * The keys are in blocks of a page, or more pages for a very long key, each key without the bytes that it shares with the one before. After the keys of a block come their rows, one
 * number for each key: its row if it has only one, as most have, or where in the rest of the block its rows are. A list of more than a few rows is in a file of its own, and
 * that of the rows with a document, which many keys have, is there once. After the values of a path comes an entry with the rows that have the
 * path. If they are not few, each row has the rank of its value among the values of the path, from 1 on: beside it in the list, or, if more than half of the rows have the path, in a
 * column with a number for each row of the segment. If no more documents lack the path than have it, there is an entry with them, too.
 */
public final class SegmentWriter implements Closeable
{
    private static final byte[] NOT_WHOLE_KEY = SegmentKeys.prefix("", SegmentKeys.NOT_WHOLE);
    static final int MAX_ROWS_IN_BLOCK = 16;
    /** Up to one row in so many the rows of a path are sorted, and not looked for among all. */
    private static final int SORTED_SHARE = 64;
    /** Instead of the place of a column: the ranks are beside the rows. */
    static final int RANKS_BESIDE_ROWS = 0;
    /** Of the ranks of a column, one in so many has the place of the block with its key. */
    static final int RANK_INTERVAL_SHIFT = 7;

    private static final int MAX_VINT_BYTES = 5;
    /** Of the head of a block, and of an entry the two lengths, the number of rows and the place of their list. */
    private static final int MAX_OTHER_BYTES = 11 * MAX_VINT_BYTES;
    /** Fewer rows can't fill the blocks of a list that has marks. More have the sum of their hashes beside the place of the list, by which two lists can be compared without reading them. */
    static final int MAX_ROWS_WITHOUT_SUM = 1024;
    /** What the entry of a path has more. */
    private static final int MAX_PATH_BYTES = 12 * MAX_VINT_BYTES;

    private final SegmentFiles files;
    private final int rowCount;
    private final int blockBytes;
    @Nullable
    private final CompressionParams compression;
    private final IndexOutput keysOutput;
    private final KeyBlockWriter keyBlocks;
    private final IndexOutputWriter blocksOutput;
    private final IndexOutput ranksOutput;
    private final PackedNumbers.Writer numbersWriter;
    private final IncrementalTrieWriter<Long> blocksWriter;
    private final RowListWriter listWriter;

    /** The keys of the block, a number for each, and what doesn't fit in it. */
    private final ByteCollector block;
    private final ByteCollector blockRows = new ByteCollector(1024);
    private final ByteCollector others = new ByteCollector(1024);
    private final int rowBytes;
    private final ByteCollector blockHeader = new ByteCollector(32);
    private int blockEntries;
    private int blockFirstRank;
    /**
     * How many rows have a value of a lower rank than the first one of the block. They tell the size of a range. The TermsDistribution of the other indexes has values
     * of one type, and a path can have several.
     */
    private int rowsBeforeBlock;
    private int previousBlockLength;
    private byte[] pathKey;
    /** In the last key. */
    private int endOfPath = -1;

    /** The rank of the value of each row at the current path. */
    private final int[] ranks;
    /** The rows with a value at the current path, as long as they are few. */
    private int[] pathRows = new int[1024];
    private final LSBRadixSorter sorter = new LSBRadixSorter();
    private int[] missingRows = new int[1024];
    private int pathCount;
    private int rank;
    /** The blocks of the ranks 1, 1 + the interval, and so on. */
    private final LongArrayList blocksOfRanks = new LongArrayList();
    private long keyCount;
    /** For the head. */
    @Nullable
    private int[] notWhole = new int[0];
    /** The rows with a document, which is the first path of all, and their number, 0 as long as it isn't known. */
    private final BitSet documents;
    private int documentCount;
    /** The longest list of the first path, and in the end that of all documents. */
    private int documentsListed;
    private long documentsStart;
    private int documentsBytes;
    private int[] documentsMarks = SegmentCursor.NO_MARKS;
    private boolean isClosed;

    public SegmentWriter(SegmentFiles files, int rowCount, int blockBytes) throws IOException
    {
        this(files, rowCount, blockBytes, null);
    }

    /**
     * @param compression of the keys, whose chunks are the blocks
     */
    public SegmentWriter(SegmentFiles files, int rowCount, CompressionParams compression) throws IOException
    {
        this(files, rowCount, compression.chunkLength(), compression);
    }

    private SegmentWriter(SegmentFiles files, int rowCount, int blockBytes, @Nullable CompressionParams compression) throws IOException
    {
        this.files = files;
        this.rowCount = rowCount;
        this.blockBytes = blockBytes;
        this.compression = compression;
        this.block = new ByteCollector(blockBytes * 2);
        this.rowBytes = rowBytes(rowCount, blockBytes);
        this.ranks = new int[rowCount];
        this.documents = new BitSet(rowCount);
        keysOutput = files.create(Component.KEYS);
        blocksOutput = SegmentFiles.create(files.metaWriter().create(MetaWriter.BLOCKS));
        ranksOutput = files.create(Component.RANKS);
        SAICodecUtils.writeHeader(keysOutput);
        keyBlocks = new KeyBlockWriter(keysOutput, blockBytes, compression);
        SAICodecUtils.writeHeader(blocksOutput);
        SAICodecUtils.writeHeader(ranksOutput);
        numbersWriter = new PackedNumbers.Writer(ranksOutput);
        blocksWriter = IncrementalTrieWriter.open(TrieTermsDictionaryReader.trieSerializer, blocksOutput.asSequentialWriter(), MemorySegment.KEY_VERSION);
        listWriter = new RowListWriter(files.create(Component.ROWS));
    }

    /**
     * @param key greater than the last one, valid during the call only
     * @param shared the number of bytes shared with the last key
     * @param rows ascending, each once, and one at least
     */
    public void add(byte[] key, int length, int shared, int[] rows, int from, int count) throws IOException
    {
        if (shared < endOfPath + 1)
        {
            finishPath();
            // the entry of the path came after the last key
            shared = commonPrefix(key, length);
        }
        if (endOfPath < 0)
        {
            endOfPath = SegmentKeys.endOfPath(key, length);
            pathKey = Arrays.copyOf(key, endOfPath + 2);
        }

        if (key[endOfPath + 1] == SegmentKeys.VALUE)
        {
            rank++;
            addPathRows(rows, from, count);
        }
        else if (Arrays.equals(key, 0, length, NOT_WHOLE_KEY, 0, NOT_WHOLE_KEY.length))
        {
            notWhole = count > SegmentHead.MAX_NOT_WHOLE ? null : Arrays.copyOfRange(rows, from, from + count);
        }
        startEntry(key, length, shared, count);
        if (count == 1)
            blockRows.putFixed(rows[from], rowBytes);
        else
        {
            pointToOthers();
            writeRows(rows, from, count);
        }
    }

    private void addPathRows(int[] rows, int from, int count)
    {
        if (pathCount + count <= rowCount / SORTED_SHARE)
        {
            if (pathCount + count > pathRows.length)
                pathRows = Arrays.copyOf(pathRows, Math.max(pathCount + count, 2 * pathRows.length));
            System.arraycopy(rows, from, pathRows, pathCount, count);
        }
        for (int i = from; i < from + count; i++)
        {
            assert ranks[rows[i]] == 0 : "Two values at one path";
            assert documentCount == 0 || documents.get(rows[i]) : "A value without a document";
            ranks[rows[i]] = rank;
        }
        pathCount += count;
    }

    /**
     * @return the number of the first bytes that the key shares with the last one
     */
    private int commonPrefix(byte[] key, int length)
    {
        int mismatch = Arrays.mismatch(key, 0, length, pathKey, 0, pathKey.length);
        return mismatch < 0 ? length : mismatch;
    }

    private void startEntry(byte[] key, int length, int shared, int rows) throws IOException
    {
        int maxBytes = MAX_VINT_BYTES * (rows <= MAX_ROWS_IN_BLOCK ? rows : 0) + length - shared + MAX_OTHER_BYTES
                       + (rows > MAX_ROWS_WITHOUT_SUM ? RowListWriter.MAX_MARKS * Integer.BYTES + Long.BYTES : 0)
                       + (key[endOfPath + 1] == SegmentKeys.PATH ? MAX_PATH_BYTES : 0);
        if (blockEntries > 0 && block.length + blockRows.length + others.length + maxBytes > keyBlocks.maxBytes())
            finishBlock();
        if (blockEntries == 0)
        {
            startBlock(key, length, shared, rows);
            block.putVInt(shared);
            block.putVInt(length);
            block.put(key, 0, length);
        }
        else
        {
            block.putVInt(shared);
            block.putVInt(length - shared);
            block.put(key, shared, length - shared);
        }
        blockEntries++;
        keyCount++;
        if (key[endOfPath + 1] == SegmentKeys.VALUE && (rank - 1 & (1 << RANK_INTERVAL_SHIFT) - 1) == 0)
            blocksOfRanks.addLong(keyBlocks.position());
    }

    /**
     * The numbers from that of the rows on are places in the rest of the block.
     */
    private void pointToOthers()
    {
        blockRows.putFixed((long) rowCount + others.length, rowBytes);
    }

    static int rowBytes(int rowCount, int blockBytes)
    {
        return (Long.SIZE - Long.numberOfLeadingZeros((long) rowCount + blockBytes) + Byte.SIZE - 1) / Byte.SIZE;
    }

    private void startBlock(byte[] key, int length, int shared, int rows) throws IOException
    {
        // the shortest key that is greater than the last key of the block before
        int separator = Math.min(length, shared + 1);
        blocksWriter.add(ByteComparable.preencoded(MemorySegment.KEY_VERSION, Arrays.copyOf(key, separator)), keyBlocks.position());
        blockFirstRank = key[endOfPath + 1] == SegmentKeys.VALUE ? rank : 0;
        // the path has the rows of this value already
        rowsBeforeBlock = blockFirstRank == 0 ? 0 : pathCount - rows;
    }

    private void finishBlock() throws IOException
    {
        blockHeader.length = 0;
        blockHeader.putVInt(block.length);
        blockHeader.putVInt(previousBlockLength);
        blockHeader.putVInt(blockFirstRank);
        blockHeader.putVInt(rowsBeforeBlock);
        blockHeader.putVInt(blockEntries);
        blockHeader.putVInt(others.length);
        previousBlockLength = keyBlocks.write(blockHeader, block, blockRows, others);
        block.length = 0;
        blockRows.length = 0;
        others.length = 0;
        blockEntries = 0;
    }

    static long roundUp(long position, int blockBytes)
    {
        return (position + blockBytes - 1) / blockBytes * blockBytes;
    }

    private void writeRows(int[] rows, int from, int count) throws IOException
    {
        others.putVInt(count);
        if (hasAllDocuments(count, rowCount, documentCount))
            return;
        if (count > MAX_ROWS_IN_BLOCK)
        {
            long sum = 0;
            for (int i = from; i < from + count; i++)
            {
                listWriter.add(rows[i]);
                if (count > MAX_ROWS_WITHOUT_SUM)
                    sum += hash(rows[i]);
            }
            finishList(count, sum);
            return;
        }
        int previous = 0;
        for (int i = from; i < from + count; i++)
        {
            others.putVInt(rows[i] - previous);
            previous = rows[i];
        }
    }

    /**
     * @return whether the number says which rows they are, because only rows with a document have keys
     */
    static boolean hasAllDocuments(int count, int rowCount, int documentCount)
    {
        return count == rowCount || count == documentCount && count > MAX_ROWS_IN_BLOCK;
    }

    /**
     * @param hasRanks whether the rows of a path have the ranks of their values beside them
     * @return whether the rows are listed for the key alone. The list of all documents, which others have too, has no ranks.
     */
    static boolean hasOwnList(int count, int rowCount, int documentCount, boolean hasRanks, int values)
    {
        return !hasAllDocuments(count, rowCount, documentCount) || hasRanks && values > 1;
    }

    /**
     * Writes the entry of the path: its rows, the number of its values, where their ranks are, and the list of the rows.
     */
    private void finishPath() throws IOException
    {
        if (endOfPath < 0)
            return;
        if (pathCount > 0)
        {
            byte[] key = pathKey;
            key[endOfPath + 1] = SegmentKeys.PATH;
            if (key[0] == SegmentKeys.DOCUMENT)
                addDocuments();
            boolean hasRanks = pathCount > MAX_ROWS_IN_BLOCK;
            boolean hasColumn = hasRanks && rank > 1 && pathCount > rowCount / 2;
            boolean hasRanksBesideRows = hasRanks && !hasColumn;
            startEntry(key, key.length, endOfPath + 1, pathCount);
            pointToOthers();
            others.putVInt(pathCount);
            boolean isSorted = pathCount <= rowCount / SORTED_SHARE;
            if (isSorted)
                sorter.sort(Integer.SIZE - Integer.numberOfLeadingZeros(rowCount), pathRows, pathCount);
            others.putVInt(rank);
            if (hasRanks)
            {
                others.putVLong(hasColumn ? ranksOutput.getFilePointer() : RANKS_BESIDE_ROWS);
                if (hasColumn)
                    writeColumn();
                writeBlocksOfRanks();
            }
            if (hasOwnList(pathCount, rowCount, documentCount, hasRanksBesideRows, rank))
                writePathRows(isSorted, hasRanksBesideRows);
            int missing = documentCount - pathCount;
            if (hasRanks && missing > 0 && missing <= pathCount)
            {
                collectMissing(missing);
                key[endOfPath + 1] = SegmentKeys.MISSING;
                startEntry(key, key.length, endOfPath + 1, missing);
                pointToOthers();
                writeRows(missingRows, 0, missing);
            }
            if (isSorted)
            {
                for (int i = 0; i < pathCount; i++)
                    ranks[pathRows[i]] = 0;
            }
            else
                Arrays.fill(ranks, 0);
        }
        endOfPath = -1;
        pathCount = 0;
        rank = 0;
        blocksOfRanks.clear();
    }

    /**
     * Two lists with as many rows and the same sum of these hashes are taken to have the same rows, whatever keys they are of. That is wrong for two that differ once in 2^64.
     */
    static long hash(int row)
    {
        long hash = (row + 1) * 0x9E3779B97F4A7C15L;
        hash = (hash ^ hash >>> 32) * 0xD6E8FEB86659FD93L;
        return hash ^ hash >>> 32;
    }

    private void finishList(int count, long sum) throws IOException
    {
        long start = listWriter.finishList();
        int bytes = (int) (listWriter.position() - start);
        others.putVLong(start);
        others.putVInt(bytes);
        int[] marks = listWriter.marks(bytes);
        for (int row : marks)
            others.putFixed(row, Integer.BYTES);
        if (count > MAX_ROWS_WITHOUT_SUM)
            others.putFixed(sum, Long.BYTES);
        if (documentCount == 0 && count > documentsListed)
        {
            documentsListed = count;
            documentsStart = start;
            documentsBytes = bytes;
            documentsMarks = marks;
        }
    }

    private void addDocuments() throws IOException
    {
        documentCount = pathCount;
        boolean isListed = documentsListed == documentCount || documentCount == rowCount;
        for (int row = 0; row < rowCount; row++)
        {
            if (ranks[row] == 0)
                continue;
            documents.set(row);
            if (!isListed)
                listWriter.add(row);
        }
        if (isListed)
            return;
        documentsStart = listWriter.finishList();
        documentsBytes = (int) (listWriter.position() - documentsStart);
        documentsMarks = listWriter.marks(documentsBytes);
    }

    private void writePathRows(boolean isSorted, boolean hasRanks) throws IOException
    {
        if (hasRanks)
            listWriter.setNumberBits(PackedNumbers.bits(rank - 1));
        int previous = 0;
        long sum = 0;
        for (int i = 0, row = 0; i < pathCount; i++, row++)
        {
            if (isSorted)
                row = pathRows[i];
            while (ranks[row] == 0)
                row++;
            if (pathCount > MAX_ROWS_IN_BLOCK)
            {
                listWriter.add(row, hasRanks ? ranks[row] - 1 : 0);
                if (pathCount > MAX_ROWS_WITHOUT_SUM)
                    sum += hash(row);
            }
            else
                others.putVInt(row - previous);
            previous = row;
        }
        if (pathCount > MAX_ROWS_IN_BLOCK)
            finishList(pathCount, sum);
    }

    /**
     * @param missing how many documents lack the path
     */
    private void collectMissing(int missing)
    {
        if (missing > missingRows.length)
            missingRows = new int[missing];
        for (int row = 0, next = 0; next < missing; row++)
        {
            if (ranks[row] == 0 && documents.get(row))
                missingRows[next++] = row;
        }
    }

    private void writeColumn() throws IOException
    {
        int bits = PackedNumbers.bits(rank);
        for (int row = 0; row < rowCount; row++)
            numbersWriter.add(ranks[row], bits);
        numbersWriter.finish();
    }

    /**
     * The last block is the farthest. The places are in relation to the first one.
     */
    private void writeBlocksOfRanks() throws IOException
    {
        long first = blocksOfRanks.getLong(0);
        long last = blocksOfRanks.getLong(blocksOfRanks.size() - 1) - first;
        others.putVLong(first);
        others.putVLong(last);
        others.putVLong(ranksOutput.getFilePointer());
        int bits = PackedNumbers.bits(last);
        assert bits <= PackedNumbers.MAX_BITS;
        for (int i = 0; i < blocksOfRanks.size(); i++)
            numbersWriter.add(blocksOfRanks.getLong(i) - first, bits);
        numbersWriter.finish();
    }

    public void finish() throws IOException
    {
        finishPath();
        if (blockEntries > 0)
            finishBlock();
        long root = blocksWriter.complete();
        long endOfKeys = keysOutput.getFilePointer();
        SAICodecUtils.writeFooter(keysOutput);
        SAICodecUtils.writeFooter(ranksOutput);
        listWriter.finish();
        close();
        SegmentHead head = new SegmentHead();
        head.column = files.column;
        head.patternPaths = files.patternPaths();
        head.rowCount = rowCount;
        head.documents = documentCount;
        head.documentsStart = documentsStart;
        head.documentsBytes = documentsBytes;
        head.documentsMarks = documentsMarks;
        head.keyCount = keyCount;
        head.endOfKeys = endOfKeys;
        head.root = root;
        head.blockBytes = blockBytes;
        if (compression != null)
        {
            head.maxChunkLength = keyBlocks.maxChunkLength();
            head.compression = compression.asMap();
        }
        head.notWhole = notWhole;
        files.metaWriter().finish(head);
    }

    @Override
    public void close() throws IOException
    {
        if (isClosed)
            return;
        isClosed = true;
        FileUtils.close(blocksWriter::close, keyBlocks, keysOutput, blocksOutput, listWriter, ranksOutput);
    }
}
