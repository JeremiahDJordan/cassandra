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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import javax.annotation.Nullable;

import org.agrona.collections.IntArrayList;
import org.agrona.collections.LongArrayList;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v1.trie.TrieTermsDictionaryReader;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.tries.IncrementalTrieWriter;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FastByteOperations;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Writes the keys of the rows of an sstable, each with its token, the write time of its document and a hash of the text, and for tables with clustering columns the
 * clusterings and partition deletions.
 * <p>
 * The rows are in pages of 4 KB, of which only one with a long key is longer, see {@link RowKeysPage}. In a table without clustering columns each row is a partition and
 * nothing that only clusterings need is written. The last file of the segment has an entry for each page by which a page is found by row number or token, and a trie only
 * if a token spans more than two pages.
 */
public final class RowKeysWriter implements Closeable
{
    static final int PAGE_BYTES = RowKeysPage.BYTES;
    static final int DIRECTORY_ENTRY_BYTES = 2 * Integer.BYTES + Long.BYTES;
    /** The first and the last key of a segment are in its head, no longer than that. */
    static final int MAX_BOUND_BYTES = 100;

    private final SegmentFiles files;
    private final boolean hasClusterings;
    private final IndexOutput output;
    /** The parts of the last file with the places of the pages and with the trie. */
    private final String directoryPart;
    private final String triePart;
    @Nullable
    private IndexOutputWriter trieOutput;
    @Nullable
    private IncrementalTrieWriter<Long> trie;

    /** For clustered tables: first row in the page, token and deletion time of each partition of the page. */
    private final LongArrayList partitions = new LongArrayList();
    private final IntArrayList keyEnds = new IntArrayList();
    private final ByteCollector keys = new ByteCollector(RowKeysPage.BYTES);
    /** For clustered tables: write time, age of the oldest value and hash of each row. For plain tables: token and the same of each row. */
    private final LongArrayList rowsOfPage = new LongArrayList();
    private final IntArrayList clusteringEnds = new IntArrayList();
    private final ByteCollector clusterings = new ByteCollector(RowKeysPage.BYTES);
    private final ByteCollector pageBuffer = new ByteCollector(RowKeysPage.BYTES);
    private long minTimestamp;
    private long maxTimestamp;
    /** The most that the oldest time of a row is less than its own, without a sign. */
    private long maxAge;
    private boolean isContinued;
    private boolean pageHasDeletions;

    /** Of the partition that was started last. */
    private boolean hasPartition;
    private long token;
    private final ByteCollector currentKey = new ByteCollector(64);
    @Nullable
    private ByteBuffer plainKey;
    private long deletion = RowKeysReader.NO_DELETION;
    private boolean partitionHasRows;
    private boolean isPartitionCovered;
    private final ByteCollector lastClustering = new ByteCollector(64);

    /** WholeKey of the last entry of the previous page, and scratch for page separators and bounds. */
    private final ByteCollector lastOfPage = new ByteCollector(128);
    private final ByteCollector pageStartKey = new ByteCollector(128);
    private final ByteCollector pendingSep = new ByteCollector(128);
    private boolean hasPendingSep;
    private long pendingPlace;

    private final IntArrayList firstRows = new IntArrayList();
    private final IntArrayList places = new IntArrayList();
    private final LongArrayList firstTokens = new LongArrayList();
    private int rows;
    private long oldest = Long.MAX_VALUE;
    private int longestPage;
    @Nullable
    private byte[] firstBound;
    private boolean hasDeletions;

    public RowKeysWriter(SegmentFiles files) throws IOException
    {
        this(files, false);
    }

    public RowKeysWriter(SegmentFiles files, boolean hasClusterings) throws IOException
    {
        this(files, hasClusterings, files.create(SegmentFiles.Component.ROW_KEYS), MetaWriter.PAGES_OF_ROW_KEYS, MetaWriter.WHOLE_KEYS);
        SAICodecUtils.writeHeader(output);
        int padding = (int) (RowKeysPage.BYTES - output.getFilePointer());
        output.writeBytes(new byte[padding], 0, padding);
    }

    private RowKeysWriter(SegmentFiles files, boolean hasClusterings, IndexOutput output, String directoryPart, String triePart)
    {
        this.files = files;
        this.hasClusterings = hasClusterings;
        this.output = output;
        this.directoryPart = directoryPart;
        this.triePart = triePart;
    }

    /**
     * @return for the bounds of deletions in place of rows, in a part of the last file
     */
    static RowKeysWriter ofDeletions(SegmentFiles files) throws IOException
    {
        return new RowKeysWriter(files, true, SegmentFiles.create(files.metaWriter().create(MetaWriter.DELETIONS)), MetaWriter.PAGES_OF_DELETIONS, MetaWriter.KEYS_OF_DELETIONS);
    }

    public void startPartition(long token, ByteBuffer key, long deletion) throws IOException
    {
        if (!hasClusterings)
        {
            assert deletion == RowKeysReader.NO_DELETION : "The deletion of a partition is that of its row";
            assert !hasPartition || token > this.token || (token == this.token && compareLastPlainKey(key) < 0) : "The partitions aren't in their order";
            this.token = token;
            this.plainKey = key;
            return;
        }
        assert !hasPartition || token > this.token || (token == this.token && FastByteOperations.compareUnsigned(currentKey.bytes, 0, currentKey.length, key) < 0)
            : "The partitions aren't in their order";
        int keyBytes = key.remaining();
        if (!keyEnds.isEmpty() && clusteredPageBytes(1, keyBytes, 0, 0, minTimestamp, maxTimestamp, maxAge, pageHasDeletions || deletion != RowKeysReader.NO_DELETION) > maxPageBytes())
            writePage();
        this.hasPartition = true;
        this.token = token;
        currentKey.length = 0;
        currentKey.putCopy(key);
        this.deletion = deletion;
        this.partitionHasRows = false;
        this.isPartitionCovered = false;
        hasDeletions |= deletion != RowKeysReader.NO_DELETION;
        if (deletion != RowKeysReader.NO_DELETION)
            coverPartition();
        isContinued = isContinued && !keyEnds.isEmpty();
        addPartition(null);
    }

    /**
     * To be called if the sstable deletes rows of the last partition that it doesn't have, so that the segment is compared with others that can have them.
     */
    public void coverPartition()
    {
        isPartitionCovered = true;
        if (firstBound != null)
            return;
        WholeKey.set(pageStartKey, token, currentKey.bytes, 0, currentKey.length, null);
        firstBound = Arrays.copyOf(pageStartKey.bytes, Math.min(pageStartKey.length, MAX_BOUND_BYTES));
    }

    private int compareLastPlainKey(ByteBuffer key)
    {
        if (!keyEnds.isEmpty())
        {
            int lastIdx = keyEnds.size() - 1;
            int start = lastIdx == 0 ? 0 : keyEnds.getInt(lastIdx - 1);
            return FastByteOperations.compareUnsigned(keys.bytes, start, keyEnds.getInt(lastIdx) - start, key);
        }
        return FastByteOperations.compareUnsigned(currentKey.bytes, 0, currentKey.length, key);
    }

    /**
     * Convenience method for tables without clustering columns.
     */
    public void add(long token, ByteBuffer key, long timestamp, long oldestTimestamp, long hash) throws IOException
    {
        assert !hasClusterings : "The table has clustering columns";
        startPartition(token, key, RowKeysReader.NO_DELETION);
        add(ByteBufferUtil.EMPTY_BYTE_BUFFER, timestamp, oldestTimestamp, hash);
    }

    /**
     * Adds the last partition to the page, which is a new one if it goes on.
     */
    private void addPartition(@Nullable ByteBuffer continuedClustering) throws IOException
    {
        if (keyEnds.isEmpty())
            startPage(token, ByteBuffer.wrap(currentKey.bytes, 0, currentKey.length), continuedClustering);
        partitions.addLong(clusteringEnds.size());
        partitions.addLong(token);
        partitions.addLong(deletion);
        pageHasDeletions |= deletion != RowKeysReader.NO_DELETION;
        keys.put(currentKey.bytes, 0, currentKey.length);
        keyEnds.addInt(keys.length);
    }

    private void startPage(long pageToken, ByteBuffer key, @Nullable ByteBuffer firstClustering) throws IOException
    {
        int pageIndex = places.size();
        long place = output.getFilePointer() / RowKeysPage.BYTES;
        if (pageIndex > 0)
        {
            WholeKey.set(pageStartKey, pageToken, key, firstClustering);
            recordSeparator(pageIndex, pageToken, place);
        }
        firstRows.addInt(rows);
        places.addInt(Math.toIntExact(place));
        firstTokens.addLong(pageToken);
        minTimestamp = Long.MAX_VALUE;
        maxTimestamp = Long.MIN_VALUE;
        maxAge = 0;
    }

    /**
     * Indexes only tokens that appear as the starting token of two consecutive pages after their first possible page,
     * so no trie is built when {@link PagesOfRowKeys} alone resolves every look-up.
     */
    private void recordSeparator(int pageIndex, long pageToken, long place) throws IOException
    {
        int shared = Arrays.mismatch(lastOfPage.bytes, 0, lastOfPage.length, pageStartKey.bytes, 0, pageStartKey.length);
        int sepLen = shared < 0 ? pageStartKey.length : Math.min(pageStartKey.length, shared + 1);
        long prevFirstToken = firstTokens.getLong(pageIndex - 1);
        if (pageIndex >= 2 && pageToken == prevFirstToken)
        {
            if (trie == null)
            {
                trieOutput = SegmentFiles.create(files.metaWriter().create(triePart));
                trie = IncrementalTrieWriter.open(TrieTermsDictionaryReader.trieSerializer, trieOutput.asSequentialWriter(), MemorySegment.KEY_VERSION);
            }
            if (hasPendingSep)
            {
                trie.add(ByteComparable.preencoded(MemorySegment.KEY_VERSION, Arrays.copyOf(pendingSep.bytes, pendingSep.length)), pendingPlace);
                hasPendingSep = false;
            }
            trie.add(ByteComparable.preencoded(MemorySegment.KEY_VERSION, Arrays.copyOf(pageStartKey.bytes, sepLen)), place);
        }
        else
        {
            pendingSep.length = 0;
            pendingSep.put(pageStartKey.bytes, 0, sepLen);
            pendingPlace = place;
            hasPendingSep = true;
        }
    }

    /**
     * @param oldestTimestamp the least write time of anything in the row, not after the other one
     */
    public void add(ByteBuffer clustering, long timestamp, long oldestTimestamp, long hash) throws IOException
    {
        assert oldestTimestamp <= timestamp : "The oldest time of a row is after its newest one";
        long age = timestamp - oldestTimestamp;
        oldest = Math.min(oldest, oldestTimestamp);
        assert hash >>> RowKeysPage.HASH_BYTES * Byte.SIZE == 0 : "The hash has more than " + RowKeysPage.HASH_BYTES + " bytes";
        if (!hasClusterings)
        {
            assert !clustering.hasRemaining() : "The table has clustering columns";
            addPlain(plainKey, timestamp, age, hash);
            return;
        }
        assert !partitionHasRows || FastByteOperations.compareUnsigned(lastClustering.bytes, 0, lastClustering.length, clustering) < 0 : "The rows aren't in their order";
        if (firstBound == null)
        {
            WholeKey.set(pageStartKey, token, currentKey.bytes, 0, currentKey.length, clustering);
            firstBound = Arrays.copyOf(pageStartKey.bytes, Math.min(pageStartKey.length, MAX_BOUND_BYTES));
        }
        int shared = sharedBytes(clustering);
        boolean hasOthers = keyEnds.size() > 1 || !clusteringEnds.isEmpty();
        if (hasOthers && clusteredPageBytes(0, 0, 1, 1 + clustering.remaining() - shared, Math.min(minTimestamp, timestamp), Math.max(maxTimestamp, timestamp), maxOf(maxAge, age), pageHasDeletions) > maxPageBytes())
        {
            writePage();
            isContinued = true;
            addPartition(clustering);
            shared = 0;
        }
        minTimestamp = Math.min(minTimestamp, timestamp);
        maxTimestamp = Math.max(maxTimestamp, timestamp);
        maxAge = maxOf(maxAge, age);
        rowsOfPage.addLong(timestamp);
        rowsOfPage.addLong(age);
        rowsOfPage.addLong(hash);
        clusterings.putFixed(shared, 1);
        clusterings.putSlice(clustering, shared, clustering.remaining() - shared);
        clusteringEnds.addInt(clusterings.length);
        lastClustering.length = 0;
        lastClustering.putCopy(clustering);
        partitionHasRows = true;
        rows++;
    }

    private void addPlain(ByteBuffer key, long timestamp, long age, long hash) throws IOException
    {
        if (!keyEnds.isEmpty() && plainPageBytes(keyEnds.size() + 1, keys.length + key.remaining(), Math.min(minTimestamp, timestamp), Math.max(maxTimestamp, timestamp), maxOf(maxAge, age)) > RowKeysPage.BYTES)
            writePage();
        if (keyEnds.isEmpty())
            startPage(token, key, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        if (firstBound == null)
        {
            WholeKey.set(pageStartKey, token, key, ByteBufferUtil.EMPTY_BYTE_BUFFER);
            firstBound = Arrays.copyOf(pageStartKey.bytes, Math.min(pageStartKey.length, MAX_BOUND_BYTES));
        }
        minTimestamp = Math.min(minTimestamp, timestamp);
        maxTimestamp = Math.max(maxTimestamp, timestamp);
        maxAge = maxOf(maxAge, age);
        rowsOfPage.addLong(token);
        rowsOfPage.addLong(timestamp);
        rowsOfPage.addLong(age);
        rowsOfPage.addLong(hash);
        keys.putCopy(key);
        keyEnds.addInt(keys.length);
        hasPartition = true;
        rows++;
    }

    /**
     * @return how many bytes of the clustering are left out, as the row before in the page has them
     */
    private int sharedBytes(ByteBuffer clustering)
    {
        int row = clusteringEnds.size();
        if (row % RowKeysPage.ROWS_BETWEEN_WHOLE == 0 || partitions.getLong(partitions.size() - 3) == row)
            return 0;
        int limit = Math.min(Math.min(lastClustering.length, clustering.remaining()), RowKeysPage.MAX_SHARED);
        int pos = clustering.position();
        if (clustering.hasArray())
        {
            int arrOff = clustering.arrayOffset() + pos;
            int shared = Arrays.mismatch(lastClustering.bytes, 0, limit, clustering.array(), arrOff, arrOff + limit);
            return shared < 0 ? limit : shared;
        }
        for (int i = 0; i < limit; i++)
        {
            if (lastClustering.bytes[i] != clustering.get(pos + i))
                return i;
        }
        return limit;
    }

    /**
     * A page whose first partition has a long key has rows beside it, as else each row would have a page of its own with the key.
     */
    private int maxPageBytes()
    {
        int fixed = pageHasDeletions ? RowKeysPage.PARTITION_WITH_DELETION_BYTES : RowKeysPage.PARTITION_BYTES;
        int own = RowKeysPage.HEADER_BYTES + fixed + Integer.BYTES + keyEnds.getInt(0);
        return own <= RowKeysPage.BYTES / 2 ? RowKeysPage.BYTES : (int) SegmentWriter.roundUp(own, RowKeysPage.BYTES) + RowKeysPage.BYTES;
    }

    private int clusteredPageBytes(int morePartitions, int moreKeyBytes, int moreRows, int moreClusteringBytes, long minTs, long maxTs, long ofAge, boolean withDeletions)
    {
        int pCount = keyEnds.size() + morePartitions;
        int rCount = clusteringEnds.size() + moreRows;
        int pFixed = withDeletions ? RowKeysPage.PARTITION_WITH_DELETION_BYTES : RowKeysPage.PARTITION_BYTES;
        int bytes = RowKeysPage.HEADER_BYTES + pCount * pFixed + rCount * (timeBytes(minTs, maxTs) + bytesOf(ofAge) + RowKeysPage.HASH_BYTES)
                    + keys.length + moreKeyBytes + clusterings.length + moreClusteringBytes;
        int length = (int) SegmentWriter.roundUp(bytes + (pCount + rCount) * Short.BYTES, RowKeysPage.BYTES);
        return RowKeysPage.endBytes(length) == Short.BYTES ? length : (int) SegmentWriter.roundUp(bytes + (pCount + rCount) * Integer.BYTES, RowKeysPage.BYTES);
    }

    private static int plainPageBytes(int rowCount, int keyBytes, long minTs, long maxTs, long ofAge)
    {
        int bytes = RowKeysPage.HEADER_BYTES + rowCount * (Long.BYTES + timeBytes(minTs, maxTs) + bytesOf(ofAge) + RowKeysPage.HASH_BYTES) + keyBytes;
        int length = (int) SegmentWriter.roundUp(bytes + rowCount * Short.BYTES, RowKeysPage.BYTES);
        return RowKeysPage.endBytes(length) == Short.BYTES ? length : (int) SegmentWriter.roundUp(bytes + rowCount * Integer.BYTES, RowKeysPage.BYTES);
    }

    private static int timeBytes(long min, long max)
    {
        return min >= max ? 0 : bytesOf(max - min);
    }

    private static int bytesOf(long number)
    {
        return (Long.SIZE - Long.numberOfLeadingZeros(number) + Byte.SIZE - 1) / Byte.SIZE;
    }

    private static long maxOf(long age, long other)
    {
        return Long.compareUnsigned(age, other) < 0 ? other : age;
    }

    private void writePage() throws IOException
    {
        int length = hasClusterings
                     ? clusteredPageBytes(0, 0, 0, 0, minTimestamp, maxTimestamp, maxAge, pageHasDeletions)
                     : plainPageBytes(keyEnds.size(), keys.length, minTimestamp, maxTimestamp, maxAge);
        longestPage = Math.max(longestPage, length);
        int endBytes = RowKeysPage.endBytes(length);
        int timeBytes = timeBytes(minTimestamp, maxTimestamp);
        int ageBytes = bytesOf(maxAge);
        int rowCount = hasClusterings ? clusteringEnds.size() : keyEnds.size();
        int flags = (isContinued ? RowKeysPage.FLAG_CONTINUED : 0)
                    | (hasClusterings ? RowKeysPage.FLAG_HAS_CLUSTERINGS : 0)
                    | (pageHasDeletions ? RowKeysPage.FLAG_HAS_DELETIONS : 0)
                    | ageBytes << RowKeysPage.SHIFT_OF_AGE_BYTES;

        pageBuffer.length = 0;
        pageBuffer.reserve(length);
        pageBuffer.putFixed(length, Integer.BYTES);
        pageBuffer.putFixed(firstRows.getInt(firstRows.size() - 1), Integer.BYTES);
        pageBuffer.putFixed(rowCount, Short.BYTES);
        pageBuffer.putFixed(keyEnds.size(), Short.BYTES);
        pageBuffer.putFixed(minTimestamp, Long.BYTES);
        pageBuffer.putFixed(timeBytes, 1);
        pageBuffer.putFixed(flags, 1);

        if (hasClusterings)
        {
            for (int i = 0; i < keyEnds.size(); i++)
            {
                pageBuffer.putFixed(partitions.getLong(3 * i), Short.BYTES);
                pageBuffer.putFixed(partitions.getLong(3 * i + 1), Long.BYTES);
                if (pageHasDeletions)
                    pageBuffer.putFixed(partitions.getLong(3 * i + 2), Long.BYTES);
                pageBuffer.putFixed(keyEnds.getInt(i), endBytes);
            }
            for (int i = 0; i < clusteringEnds.size(); i++)
            {
                pageBuffer.putFixed(rowsOfPage.getLong(3 * i) - minTimestamp, timeBytes);
                pageBuffer.putFixed(rowsOfPage.getLong(3 * i + 1), ageBytes);
                pageBuffer.putFixed(rowsOfPage.getLong(3 * i + 2), RowKeysPage.HASH_BYTES);
                pageBuffer.putFixed(clusteringEnds.getInt(i), endBytes);
            }
            pageBuffer.put(keys.bytes, 0, keys.length);
            pageBuffer.put(clusterings.bytes, 0, clusterings.length);
            if (partitionHasRows)
                WholeKey.set(lastOfPage, token, currentKey.bytes, 0, currentKey.length, lastClustering.bytes, 0, lastClustering.length);
            else
                WholeKey.set(lastOfPage, token, currentKey.bytes, 0, currentKey.length, null);
        }
        else
        {
            for (int i = 0; i < keyEnds.size(); i++)
            {
                pageBuffer.putFixed(rowsOfPage.getLong(4 * i), Long.BYTES);
                pageBuffer.putFixed(rowsOfPage.getLong(4 * i + 1) - minTimestamp, timeBytes);
                pageBuffer.putFixed(rowsOfPage.getLong(4 * i + 2), ageBytes);
                pageBuffer.putFixed(rowsOfPage.getLong(4 * i + 3), RowKeysPage.HASH_BYTES);
                pageBuffer.putFixed(keyEnds.getInt(i), endBytes);
            }
            pageBuffer.put(keys.bytes, 0, keys.length);
            int lastIdx = keyEnds.size() - 1;
            long lastToken = rowsOfPage.getLong(4 * lastIdx);
            int lastKeyStart = lastIdx == 0 ? 0 : keyEnds.getInt(lastIdx - 1);
            int lastKeyEnd = keyEnds.getInt(lastIdx);
            currentKey.length = 0;
            currentKey.put(keys.bytes, lastKeyStart, lastKeyEnd - lastKeyStart);
            WholeKey.set(lastOfPage, lastToken, keys.bytes, lastKeyStart, lastKeyEnd, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        }
        Arrays.fill(pageBuffer.bytes, pageBuffer.length, length, (byte) 0);
        output.writeBytes(pageBuffer.bytes, 0, length);

        partitions.clear();
        keyEnds.clear();
        keys.length = 0;
        rowsOfPage.clear();
        clusteringEnds.clear();
        clusterings.length = 0;
        isContinued = false;
        pageHasDeletions = false;
    }

    /**
     * @return a place after the last row, or after all that the last partition can have if rows of it are deleted. It has no bytes if none is short enough
     */
    private byte[] endBound()
    {
        if (hasClusterings && isPartitionCovered)
            WholeKey.setAfter(pageStartKey, token, currentKey.bytes, 0, currentKey.length);
        else
        {
            pageStartKey.length = 0;
            pageStartKey.put(lastOfPage.bytes, 0, lastOfPage.length);
            pageStartKey.putFixed(0, 1);
        }
        if (pageStartKey.length <= MAX_BOUND_BYTES)
            return Arrays.copyOf(pageStartKey.bytes, pageStartKey.length);
        int length = MAX_BOUND_BYTES;
        while (length > 0 && pageStartKey.bytes[length - 1] == (byte) 0xFF)
            length--;
        // a place has a whole token
        if (length < Long.BYTES)
            return new byte[0];
        byte[] bound = Arrays.copyOf(pageStartKey.bytes, length);
        bound[length - 1]++;
        return bound;
    }

    /**
     * Ends the file, and writes where its pages are for the last file of the segment.
     */
    public void finish() throws IOException
    {
        files.metaWriter().setRowKeys(end());
    }

    /**
     * @return what the head of the segment says of it
     */
    SegmentHead.RowKeys end() throws IOException
    {
        if (!keyEnds.isEmpty())
            writePage();
        long checksum = SAICodecUtils.writeFooter(output);
        output.close();
        long root = -1;
        if (trie != null)
        {
            root = trie.complete();
            FileUtils.close(trie::close, trieOutput);
            trie = null;
            trieOutput = null;
        }
        writeDirectory();
        boolean isEmpty = places.isEmpty();
        return new SegmentHead.RowKeys(rows, places.size(), isEmpty ? 0 : firstTokens.getLong(0), isEmpty ? 0 : token, oldest, checksum, hasClusterings, hasDeletions, longestPage, root,
                                       isEmpty ? new byte[0] : firstBound, isEmpty ? new byte[0] : endBound());
    }

    /**
     * Writes an entry for each page.
     */
    private void writeDirectory() throws IOException
    {
        try (IndexOutputWriter directory = SegmentFiles.create(files.metaWriter().create(directoryPart)))
        {
            ByteBuffer entry = ByteBuffer.allocate(DIRECTORY_ENTRY_BYTES).order(ByteOrder.LITTLE_ENDIAN);
            for (int i = 0; i < places.size(); i++)
            {
                entry.clear();
                entry.putInt(firstRows.getInt(i)).putInt(places.getInt(i)).putLong(firstTokens.getLong(i));
                directory.writeBytes(entry.array(), 0, entry.capacity());
            }
        }
    }

    public int rows()
    {
        return rows;
    }

    @Override
    public void close() throws IOException
    {
        FileUtils.close(trie == null ? null : trie::close, trieOutput, output);
    }
}
