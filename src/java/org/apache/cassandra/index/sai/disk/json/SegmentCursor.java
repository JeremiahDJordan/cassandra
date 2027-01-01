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
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import io.netty.util.concurrent.FastThreadLocal;

import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.postings.IntArrayPostingList;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.RandomAccessReader;

import static org.apache.cassandra.index.sai.disk.json.RowListWriter.INT;
import static org.apache.cassandra.index.sai.disk.json.RowListWriter.LONG;
import static org.apache.cassandra.index.sai.disk.json.SegmentWriter.MAX_ROWS_IN_BLOCK;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * A place among the keys of a segment on disk, which moves in both directions. One block of keys is in memory.
 */
public final class SegmentCursor implements KeySource
{
    static final int[] NO_MARKS = new int[0];
    private static final int MAX_READ_BYTES = 1 << 18;
    /** So many keys are read in the time of a look-up in the index of the blocks. */
    private static final int KEYS_BEFORE_SEEK = 32;
    private static final int ENTRIES_AT_ONCE = 16;
    /** If the arrays of a cursor are longer than this together, they aren't kept for the next one. */
    private static final int MAX_KEPT_BYTES = 1 << 16;
    private static final FastThreadLocal<Buffers> FREE = new FastThreadLocal<>();
    /** Of a walk from block to block, whose end nobody knows. It is doubled each time. */
    private static final int FIRST_WALK_BYTES = 1 << 13;

    private final SegmentReader segment;
    private final RandomAccessReader input;
    /** What is stored of the block if the keys are compressed. */
    @Nullable
    private final KeyBlockChunk chunk;
    private boolean hasKeys;

    /** Opened when it is needed. */
    @Nullable
    private RowList lists;

    /** The shared list of all documents can be behind the last list read by a merge. */
    @Nullable
    private RowList documents;
    private boolean isForMerge;
    private long entriesOpened;

    private long blockStart = -1;
    private long blockEnd;
    private int previousBlockLength;
    /** The end of the blocks that will be read one after the other, and of those that were asked for. */
    private long endOfRun;
    private long endOfRead;
    /** Whether a block had to be read from the disk. From then on blocks are asked for before they are read. */
    private boolean isSlow;
    /** The blocks that a walk has asked for last. */
    private long walkFrom;
    private long walkTo;
    /** Of the keys. */
    private int blockLength;
    private int blockEntries;
    private int blockFirstRank;
    private int rowsBeforeBlock;
    private byte[] block;

    /** For the entries of the block read so far: the shared bytes, where the rest of the key is, and its length. */
    private int[] sharedOf;
    private int[] restOf;
    private int[] lengthOf;
    private int[] rankOf;
    /** The entries read so far, and the end of the last one. */
    private int entries;
    private int entriesEnd;
    private int endOfPath;
    private byte kind;

    private int entry = -1;
    /** The block that can have the last target of {@link #findNext}, or -1 if nobody needed to know it. */
    private long blockOfTarget;
    /** Whether {@link #findNext} goes from block to block, as most of them have a target. */
    private boolean areTargetsDense;
    /** Whether {@link #findNext} has found that no key is greater than the last target. */
    private boolean isAfterLastKey;
    private byte[] key;
    /** What {@link #keyAt} has returned last, and for which key. */
    private byte[] lastKey;
    private long lastStart = -1;
    private int lastIndex;
    private int lastFrom;
    /** Has the arrays above when they aren't in use, {@code null} as long as nothing was read or since {@link #release}. */
    @Nullable
    private Buffers buffers;
    private int length;

    /** Of the block, where the numbers for the rows are, and the rest; the bits that belong to a number. */
    private int rowsAt;
    private int othersAt;
    private final int rowBytes;
    private final long rowMask;
    /** The row of the current key if it has one only, else -1, and where the rows are. */
    private int onlyRow;
    private int rowsPosition;
    private int count;

    SegmentCursor(SegmentReader segment, RandomAccessReader input)
    {
        this.segment = segment;
        this.input = input;
        this.chunk = segment.chunk(input);
        this.rowBytes = segment.rowBytes();
        this.rowMask = -1L >>> Long.SIZE - rowBytes * Byte.SIZE;
        this.isSlow = segment.isAsking();
    }

    /**
     * The arrays of a cursor, which the next one of the same thread uses again.
     */
    private static final class Buffers
    {
        private byte[] block = new byte[8192];
        private byte[] chunk = new byte[4096];
        private byte[] key = new byte[2048];
        private int[] sharedOf = new int[256];
        private int[] restOf = new int[256];
        private int[] lengthOf = new int[256];
        private int[] rankOf = new int[256];
    }

    private void takeBuffers()
    {
        buffers = FREE.get();
        if (buffers == null)
            buffers = new Buffers();
        else
            FREE.set(null);
        block = buffers.block;
        key = buffers.key;
        sharedOf = buffers.sharedOf;
        restOf = buffers.restOf;
        lengthOf = buffers.lengthOf;
        rankOf = buffers.rankOf;
        if (chunk != null)
            chunk.chunk = buffers.chunk;
    }

    /**
     * Leaves the arrays to other cursors. Afterwards this one has to be moved with a seek.
     */
    void release()
    {
        if (buffers == null)
            return;
        int bytes = block.length + key.length + (chunk == null ? 0 : chunk.chunk.length) + 4 * Integer.BYTES * sharedOf.length;
        if (bytes <= MAX_KEPT_BYTES)
        {
            buffers.block = block;
            buffers.key = key;
            buffers.sharedOf = sharedOf;
            buffers.restOf = restOf;
            buffers.lengthOf = lengthOf;
            buffers.rankOf = rankOf;
            if (chunk != null)
                buffers.chunk = chunk.chunk;
            FREE.set(buffers);
        }
        buffers = null;
        block = null;
        key = null;
        blockStart = -1;
    }

    /**
     * Says that all blocks up to one will be read one after the other.
     */
    void expectRunTo(long lastBlock)
    {
        endOfRun = segment.endOfBlock(lastBlock);
        endOfRead = 0;
    }

    boolean isSlow()
    {
        return isSlow;
    }

    /**
     * Goes to the first key that is not less than the given one.
     *
     * @return whether there is one
     */
    public boolean seek(byte[] target, int targetLength) throws IOException
    {
        return seek(segment.blockOf(target, targetLength), target, targetLength);
    }

    /**
     * @param start of the block that has the key, if any has
     */
    boolean seek(long start, byte[] target, int targetLength) throws IOException
    {
        openBlock(start);
        if (seekInBlock(0, 0, target, targetLength, Integer.MAX_VALUE))
        {
            // the target isn't less than the separator of the block, which is the start of its first key
            if (entry == 0 && start != segment.firstBlock() && Arrays.compareUnsigned(target, 0, targetLength, key, 0, separatorLength()) < 0)
                throw wrongBlock(start);
            return true;
        }
        entry = entries - 1;
        if (!advance())
            return false;
        // but less than that of the next one
        if (Arrays.compareUnsigned(target, 0, targetLength, key, 0, separatorLength()) >= 0)
            throw wrongBlock(start);
        return true;
    }

    /**
     * Goes to the first key of the block from an entry on that isn't less than the target.
     *
     * @param same the number of the first bytes in which the entry before is the same as the target, which is greater; 0 for the first entry
     * @param keysBeforeSeek after so many it looks whether the block can have the target at all
     * @return whether there is one, otherwise the cursor stays where it is
     */
    private boolean seekInBlock(int from, int same, byte[] target, int targetLength, int keysBeforeSeek) throws IOException
    {
        int index = findInBlock(from, same, target, targetLength, keysBeforeSeek);
        return index >= 0 && moveTo(index);
    }

    /**
     * @return the position in the block of the first key that isn't less than the target, or the number of the keys. The cursor stays where it is
     */
    int entryOf(byte[] target) throws IOException
    {
        int index = findInBlock(0, 0, target, target.length, Integer.MAX_VALUE);
        return index < 0 ? blockEntries : index;
    }

    /**
     * @return as {@link #seekInBlock}, the position of the key, or -1
     */
    private int findInBlock(int from, int same, byte[] target, int targetLength, int keysBeforeSeek) throws IOException
    {
        for (int read = from; read < entries || readEntries(ENTRIES_AT_ONCE); read++)
        {
            if (read - from == keysBeforeSeek)
            {
                blockOfTarget = segment.blockOf(target, targetLength);
                if (blockOfTarget != blockStart)
                    return -1;
            }
            int shared = sharedOf[read];
            if (read > 0 && shared != same)
            {
                if (shared > same)
                    continue;
                return read;
            }
            int rest = restOf[read];
            int end = lengthOf[read];
            int mismatch = Arrays.mismatch(block, rest + same - shared0(read), rest + end - shared0(read), target, same, targetLength);
            if (mismatch < 0)
                return read;
            same += mismatch;
            if (same == targetLength || same < end && (block[rest + same - shared0(read)] & 0xFF) > (target[same] & 0xFF))
                return read;
        }
        return -1;
    }

    /**
     * @return how much of the first key of the block tells it from the last one of the block before
     */
    private int separatorLength()
    {
        return Math.min(lengthOf[0], sharedOf[0] + 1);
    }

    private CorruptSSTableException wrongBlock(long start)
    {
        return segment.damagedBlocks("The block at " + start + " isn't that of a key");
    }

    /**
     * @return whether the key is there; if not, the cursor is at the next greater one or at the end
     */
    public boolean find(byte[] target, int targetLength) throws IOException
    {
        return seek(target, targetLength) && Arrays.equals(key, 0, length, target, 0, targetLength);
    }

    /**
     * @param start of the block that has the key, if any has
     */
    boolean find(long start, byte[] target) throws IOException
    {
        return seek(start, target, target.length) && Arrays.equals(key, 0, length, target, 0, target.length);
    }

    /**
     * Goes to the first key that the pattern accepts.
     *
     * @param blocks {@code null} if any block of the path can have one, which are read one after the other then
     * @return whether there is one
     */
    boolean firstMatch(KeyPattern wanted, @Nullable BlocksOfPattern blocks) throws IOException
    {
        byte[] start = wanted.start();
        if (blocks == null)
        {
            byte[] end = KeyPattern.end(start);
            expectRunTo(segment.blockOf(end, end.length));
        }
        return seek(blocks == null ? segment.blockOf(start, start.length) : blocks.first(), start, start.length) && (wanted.test(key, 0, 0, length) || nextMatch(wanted, blocks));
    }

    /**
     * Goes to the next key that the pattern accepts. Blocks that can't have one aren't read.
     *
     * @param blocks as of {@link #firstMatch}
     * @return whether there is one
     */
    boolean nextMatch(KeyPattern wanted, @Nullable BlocksOfPattern blocks) throws IOException
    {
        while (true)
        {
            while (!wanted.isOver() && (entry + 1 < entries || readEntry()))
            {
                entry++;
                if (wanted.test(block, restOf[entry], shared0(entry), lengthOf[entry]))
                {
                    loadKey(entry, 0);
                    return true;
                }
                int dead = wanted.deadLength();
                if (dead > 0)
                    wanted.countSkipped(skipKeys(dead));
            }
            byte[] next = wanted.next();
            if (wanted.isOver() || blockEnd == segment.endOfKeys())
                return false;

            if (next == null && blocks != null && isSlow)
                blocks.readAhead(blockEnd);
            long following = next == null ? blockEnd : blocks.blockOf(next, isSlow);
            boolean isJump = following > blockEnd;
            openBlock(Math.max(blockEnd, following));
            // a match in the blocks between would be lost
            if (isJump && readEntry() && Arrays.compareUnsigned(next, 0, next.length, block, restOf[0], restOf[0] + separatorLength()) < 0)
                throw wrongBlock(following);
            entry = -1;
            if (entries == 0 && wanted.canBeginWithAny())
            {
                readKeys();
                if (!wanted.canMatchIn(block, blockLength))
                    entriesEnd = blockLength;
            }
        }
    }

    /**
     * As {@link #findNext(byte[], boolean)} for each of the keys in their order. If there are as many as blocks, no block is looked up besides the first and the last one.
     */
    boolean findNext(List<byte[]> keys, int index) throws IOException
    {
        byte[] target = keys.get(index);
        if (index > 0)
            return findNext(target, false);
        boolean isFound = findNext(target, true);
        if (keys.size() <= 2)
            return isFound;
        long lastBlock = segment.blockOf(keys.get(keys.size() - 1));
        if (segment.areDense(blockStart, lastBlock, keys.size()))
        {
            areTargetsDense = true;
            expectRunTo(lastBlock);
        }
        return isFound;
    }

    /**
     * Goes to the last of the next keys in the block that all share so many bytes with the current one.
     *
     * @return how many they are
     */
    private int skipKeys(int shared) throws IOException
    {
        int skipped = 0;
        while ((entry + 1 < entries || readEntries(ENTRIES_AT_ONCE)) && sharedOf[entry + 1] >= shared)
        {
            entry++;
            skipped++;
        }
        return skipped;
    }

    /**
     * Finds one key after the other, which takes less than {@link #find} if they are near to each other.
     *
     * @param target greater than the target before it
     * @param isFirst whether there was none before it
     * @return whether the segment has the key
     */
    boolean findNext(byte[] target, boolean isFirst) throws IOException
    {
        // the cursor is at the first key from the last target on, unless there was none
        if (isFirst)
            areTargetsDense = false;
        else
        {
            if (isAfterLastKey)
                return false;
            int same = Arrays.mismatch(key, 0, length, target, 0, target.length);
            if (same < 0 || same == target.length || same < length && (key[same] & 0xFF) > (target[same] & 0xFF))
                return same < 0;
            blockOfTarget = -1;
            if (seekInBlock(entry + 1, same, target, target.length, areTargetsDense ? Integer.MAX_VALUE : KEYS_BEFORE_SEEK))
                return Arrays.equals(key, 0, length, target, 0, target.length);
            if (areTargetsDense)
                return findInNextBlocks(target);
        }
        isAfterLastKey = !seek(isFirst || blockOfTarget < 0 ? segment.blockOf(target, target.length) : blockOfTarget, target, target.length);
        return !isAfterLastKey && Arrays.equals(key, 0, length, target, 0, target.length);
    }

    private boolean findInNextBlocks(byte[] target) throws IOException
    {
        while (blockEnd != segment.endOfKeys())
        {
            openBlock(blockEnd);
            if (seekInBlock(0, 0, target, target.length, Integer.MAX_VALUE))
                return Arrays.equals(key, 0, length, target, 0, target.length);
        }
        moveToLast();
        isAfterLastKey = true;
        return false;
    }

    /**
     * Goes to the value of a path that has the rank.
     *
     * @param block one that has a value of the path, and isn't after that of the rank
     */
    void seekRank(long block, byte[] prefix, int rank) throws IOException
    {
        openBlock(block);
        // each block has a key at least
        int blocksLeft = 1 << SegmentWriter.RANK_INTERVAL_SHIFT;
        while (true)
        {
            while (!readEntry())
            {
                if (blockEnd == segment.endOfKeys() || blocksLeft-- == 0)
                    throw segment.damagedKeys("The value " + rank + " of a path isn't after " + block);
                openBlock(blockEnd);
            }
            if (rankOf[entries - 1] != rank)
                continue;
            // other paths in the block have the same ranks
            moveTo(entries - 1);
            if (hasPrefix(prefix))
                return;
        }
    }

    boolean hasPrefix(byte[] prefix)
    {
        return length >= prefix.length && Arrays.equals(key, 0, prefix.length, prefix, 0, prefix.length);
    }

    /** The first entry of a block has its whole key, whatever it shares with the block before. */
    private int shared0(int index)
    {
        return index == 0 ? 0 : sharedOf[index];
    }

    /**
     * Before the first key.
     */
    void start() throws IOException
    {
        isForMerge = true;
        openBlock(segment.firstBlock());
        entry = -1;
    }

    @Override
    public boolean advance() throws IOException
    {
        if (entry + 1 == entries && !readEntry())
        {
            if (blockEnd == segment.endOfKeys())
                return false;
            openBlock(blockEnd);
            readEntry();
            entry = 0;
            // the first key of a block is there in full
            loadKey(0, 0);
            return true;
        }
        entry++;
        int shared = shared0(entry);
        length = lengthOf[entry];
        reserve(length);
        System.arraycopy(block, restOf[entry], key, shared, length - shared);
        loadRows();
        return true;
    }

    /**
     * Collects the rows of the current key and the ones after it, which are all values of one path. Afterwards the cursor has to be moved with a seek.
     *
     * @param values the number of the keys
     * @param rowsOfAll the number of their rows
     * @param endOfLists the end of the list of the last one that has one, 0 if it isn't known
     * @param found gets the rows, until it refuses them
     */
    void rowsOfValues(int values, long rowsOfAll, long endOfLists, RowSet.Builder found, StepCounter steps) throws IOException
    {
        long rowsLeft = rowsOfAll;
        long asked = 0;
        int rowCount = segment.rowCount();
        int[] rows = new int[0];
        int next = entry;
        int left = values;
        while (!found.isRefused())
        {
            int end = Math.min(blockEntries, next + left);
            left -= end - next;
            // of each value and of its only row
            steps.add(2L * (end - next) * SearchSteps.ENTRY);
            for (; next < end; next++)
            {
                long number = (long) LONG.get(block, rowsAt + next * rowBytes) & rowMask;
                if (number < rowCount)
                {
                    found.add((int) number);
                    rowsLeft--;
                    continue;
                }
                if (found.isRefused())
                    return;
                entry = next;
                loadRows();
                if (count > rows.length)
                    rows = new int[count];
                if (count > MAX_ROWS_IN_BLOCK)
                    asked = askForLists(asked, rowsLeft, endOfLists);
                rowsLeft -= count;
                steps.add((long) count * SearchSteps.ENTRY);
                rows(rows, 0);
                found.add(rows, 0, count);
            }
            if (left == 0)
                return;
            openBlock(blockEnd);
            if (chunk != null)
                chunk.readRest(blockLength, block);
            next = 0;
        }
    }

    /**
     * The lists of the values are one after the other, so the first one asks for all of them. If their end isn't known, its length tells about where it is.
     *
     * @param asked the place up to which they were asked for
     * @param rowsLeft the rows of the current value and the ones after it
     * @return the place up to which they are asked for with those of the current value
     */
    private long askForLists(long asked, long rowsLeft, long endOfLists)
    {
        if (!SegmentWriter.hasOwnList(count, segment.rowCount(), segment.documents(), false, 1))
            return asked;
        goToRows();
        long start = readVLong();
        int bytes = readVInt();
        if (start + bytes <= asked)
            return asked;
        long end = endOfLists > 0 ? endOfLists : start + (long) ((double) bytes * rowsLeft / count);
        if (end - start <= PageAware.PAGE_SIZE)
            return end;
        end = start + Math.min(end - start, segment.maxAskedBytes());
        asked = segment.askForRows(PageAware.pageStart(start), PageAware.pageLimit(end - 1));
        segment.startAsked();
        return asked;
    }

    /**
     * @param block the one where the key is, or would be
     * @param values how many values before the key count
     * @return the end of the last list of rows of these values, 0 if none in the last block of them has one
     */
    long endOfLists(long block, byte[] key, int values) throws IOException
    {
        if (!seek(block, key, key.length))
            moveToLast();
        else if (!previous())
            return 0;
        for (int first = Math.max(0, entry - values + 1); entry >= first; entry--)
        {
            loadRows();
            if (count <= MAX_ROWS_IN_BLOCK || !SegmentWriter.hasOwnList(count, segment.rowCount(), segment.documents(), false, 1))
                continue;
            goToRows();
            long start = readVLong();
            return start + readVInt();
        }
        return 0;
    }

    /**
     * Goes to the last key, when {@link #seek} has found none.
     */
    void moveToLast()
    {
        moveTo(entries - 1);
    }

    /**
     * Goes to the key before the current one.
     */
    public boolean previous() throws IOException
    {
        if (entry == 0)
        {
            if (previousBlockLength == 0)
            {
                if (blockStart != segment.firstBlock())
                    throw segment.damagedKeys("The block at " + blockStart + " has none before it");
                return false;
            }
            openBlock(blockStart - previousBlockLength);
            while (readEntry())
            {
            }
            return moveTo(entries - 1);
        }
        int same = shared0(entry);
        entry--;
        loadKey(entry, same);
        return true;
    }

    private boolean moveTo(int index)
    {
        entry = index;
        loadKey(index, 0);
        return true;
    }

    /**
     * @param same the number of the first bytes of {@link #key} that are right already
     */
    private void loadKey(int index, int same)
    {
        length = lengthOf[index];
        reserve(length);
        copyKey(index, same, key, 0);
        loadRows();
    }

    /**
     * @param from the first byte of the key to copy
     * @param before how many bytes of the key aren't in the array
     */
    private void copyKey(int index, int from, byte[] to, int before)
    {
        int needed = lengthOf[index];
        for (int i = index; needed > from; i--)
        {
            int shared = shared0(i);
            if (shared < needed)
            {
                int first = Math.max(shared, from);
                System.arraycopy(block, restOf[i] + first - shared, to, first - before, needed - first);
                needed = shared;
            }
        }
    }

    long block()
    {
        return blockStart;
    }

    /**
     * @return the position of the current key in the block
     */
    int entry()
    {
        return entry;
    }

    /**
     * Goes to a key of the block.
     */
    void goTo(int index) throws IOException
    {
        readTo(index);
        if (index != entry)
            moveTo(index);
    }

    /**
     * Goes to a key of any block.
     */
    void goTo(long start, int index) throws IOException
    {
        if (start != blockStart)
        {
            openBlock(start);
            entry = -1;
        }
        goTo(index);
    }

    private void readTo(int index) throws IOException
    {
        while (entries <= index)
        {
            if (!readEntry())
                throw segment.damagedKeys("The block at " + blockStart + " has " + entries + " keys and not " + blockEntries);
        }
    }

    /**
     * Reads the rows of keys next to each other without a look at the keys, up to the first one that has several rows.
     *
     * @param index of the first key in the block
     * @return how many were read
     */
    int singleRows(int index, boolean isBackward, int size, int[] rows, int offset)
    {
        for (int i = 0; i < size; i++)
        {
            long number = numberOf(isBackward ? index - i : index + i);
            if (number >= segment.rowCount())
                return i;
            rows[offset + i] = (int) number;
        }
        return size;
    }

    /**
     * Goes to the block if it isn't the current one, else the cursor stays where it is.
     *
     * @return a key of the block, from one of its bytes on. It must not be changed
     */
    byte[] keyAt(long start, int index, int from) throws IOException
    {
        if (start != blockStart)
        {
            // not on a walk, for which more blocks would be asked for
            blockStart = -1;
            openBlock(start);
        }
        readTo(index);
        int length = lengthOf[index];
        byte[] bytes = new byte[length - from];
        int same = from;
        if (lastStart == start && lastFrom == from && lastIndex < entries)
        {
            // all keys from one to the other start with this, so a walk needn't look for it in the entries before them
            same = Math.min(length, lengthOf[lastIndex]);
            for (int i = Math.min(index, lastIndex) + 1; i <= Math.max(index, lastIndex); i++)
                same = Math.min(same, sharedOf[i]);
            same = Math.max(same, from);
            System.arraycopy(lastKey, 0, bytes, 0, same - from);
        }
        copyKey(index, same, bytes, from);
        lastStart = start;
        lastIndex = index;
        lastFrom = from;
        lastKey = bytes;
        return bytes;
    }

    private void reserve(int size)
    {
        if (size > key.length)
            key = Arrays.copyOf(key, size * 2);
    }

    /**
     * @return how many rows have a value of a lower rank at the path of the current value
     */
    long rowsBefore(StepCounter steps)
    {
        int current = entry;
        long rows = 0;
        for (entry = current - 1; entry >= 0 && rankOf[entry + 1] > 1; entry--)
        {
            loadRows();
            rows += count;
        }
        if (entry < 0)
            rows += rowsBeforeBlock;
        steps.add((long) (current - entry) * SearchSteps.VALUE_COUNTED);
        entry = current;
        loadRows();
        return rows;
    }

    private void loadRows()
    {
        long number = numberOf(entry);
        if (number < segment.rowCount())
        {
            onlyRow = (int) number;
            count = 1;
            return;
        }
        onlyRow = -1;
        position = othersAt + (int) (number - segment.rowCount());
        count = readVInt();
        if (count < 1 || count > segment.rowCount())
            throw segment.damagedKeys("A key in the block at " + blockStart + " has " + count + " rows of " + segment.rowCount());
        rowsPosition = position;
    }

    private long numberOf(int index)
    {
        return (long) LONG.get(block, rowsAt + index * rowBytes) & rowMask;
    }

    private void openBlock(long start) throws IOException
    {
        entries = 0;
        entriesEnd = 0;
        if (start == blockStart)
            return;
        if (buffers == null)
            takeBuffers();
        long before = blockStart;
        blockStart = -1;
        if (start == segment.endOfKeys())
        {
            blockStart = start;
            blockEnd = start;
            blockLength = 0;
            blockEntries = 0;
            return;
        }
        if (segment.isAsking() && start >= endOfRun)
            askForWalk(before, start);
        boolean isInRun = start < endOfRun && start >= endOfRead;
        if (isInRun && isSlow)
            readRunAhead(start);
        if (!segment.canStartBlock(start))
            throw segment.damagedKeys("No block starts at " + start);
        if (isForMerge)
            checkTo(input, start);
        long started = isSlow ? 0 : nanoTime();
        if (chunk != null)
            openChunk(start);
        else
            openUncompressed(start);
        blockStart = start;
        if (!isSlow && SegmentReader.isSlow(started))
        {
            isSlow = true;
            if (isInRun)
                readRunAhead(blockEnd);
        }
        if (isForMerge)
            entriesOpened += blockEntries;
    }

    /**
     * Asks for more and more blocks when one after the other is read, forward or backward.
     *
     * @param before the block that was read last, or -1
     */
    private void askForWalk(long before, long start)
    {
        if (start >= walkFrom && start < walkTo)
            return;
        boolean isForward = start == blockEnd;
        if (before < 0 || !isForward && start != before - previousBlockLength)
        {
            walkFrom = 0;
            walkTo = 0;
            return;
        }
        long bytes = Math.min(MAX_READ_BYTES, Math.max(FIRST_WALK_BYTES, 2 * (walkTo - walkFrom)));
        walkFrom = isForward ? start : Math.max(segment.firstBlock(), before - bytes);
        walkTo = isForward ? Math.min(segment.endOfKeys(), start + bytes) : before;
        segment.askForKeys(walkFrom, walkTo);
        segment.startAsked();
    }

    private void readRunAhead(long from)
    {
        endOfRead = Math.min(endOfRun, from + MAX_READ_BYTES);
        segment.readKeysAhead(from, endOfRead);
    }

    private void openUncompressed(long start) throws IOException
    {
        input.seek(start);
        blockLength = readVInt(input);
        previousBlockLength = readVInt(input);
        blockFirstRank = readVInt(input);
        rowsBeforeBlock = readVInt(input);
        blockEntries = readVInt(input);
        int others = readVInt(input);
        long left = segment.endOfKeys() - input.getFilePointer();
        if (blockLength < 1 || blockEntries < 1 || others < 0 || blockLength + (long) blockEntries * rowBytes + others > left)
            throw segment.damagedKeys("The block at " + start + " is longer than the file");
        reserveBlock(others);
        input.readFully(block, 0, othersAt + others);
        blockEnd = segment.nextBlock(input.getFilePointer());
    }

    private void openChunk(long start) throws IOException
    {
        // the last chunk of what was read ahead can be there in part only
        long end = segment.endOfBlock(start);
        if (start < endOfRead && end > endOfRead)
            segment.readKeysAhead(PageAware.pageStart(start), PageAware.pageLimit(end - 1));
        chunk.load(start);
        blockLength = chunk.readVInt();
        previousBlockLength = chunk.readVInt();
        blockFirstRank = chunk.readVInt();
        rowsBeforeBlock = chunk.readVInt();
        blockEntries = chunk.readVInt();
        int others = chunk.readVInt();
        reserveBlock(others);
        blockEnd = chunk.endOfBlock(blockEntries * rowBytes + others);
        hasKeys = false;
    }

    private void reserveBlock(int others)
    {
        rowsAt = blockLength;
        othersAt = rowsAt + blockEntries * rowBytes;
        if (othersAt + others + Long.BYTES > block.length)
            block = new byte[(othersAt + others) * 2];
    }

    /**
     * Reads one more entry of the block into the arrays.
     */
    private boolean readEntry() throws IOException
    {
        return readEntries(1);
    }

    /**
     * @return whether there were any left
     */
    private boolean readEntries(int most) throws IOException
    {
        if (entriesEnd == blockLength)
            return false;
        if (entries == 0)
            readKeys();
        // a search goes over hundreds of them, so the fields aren't written for each
        byte[] bytes = block;
        int index = entries;
        int place = entriesEnd;
        int length = index == 0 ? 0 : lengthOf[index - 1];
        int rank = index == 0 ? blockFirstRank - 1 : rankOf[index - 1];
        for (int end = index + most; index < end && place < blockLength; index++)
        {
            if (index == sharedOf.length)
                grow();
            int shared = bytes[place++];
            int rest = shared < 0 ? -1 : bytes[place++];
            if (shared < 0 || rest < 0)
            {
                position = place - (shared < 0 ? 1 : 2);
                shared = readVInt();
                rest = readVInt();
                place = position;
            }
            if (shared < 0 || rest < 0 || rest > blockLength - place || index > 0 && shared > length)
                throw segment.damagedKeys("A key in the block at " + blockStart + " has a wrong length");
            length = index == 0 ? rest : shared + rest;
            if (index == 0 || shared < endOfPath + 2)
            {
                position = place;
                readKind(index == 0 ? 0 : shared, rest, index);
            }
            rank = index == 0 || kind == SegmentKeys.VALUE ? rank + 1 : 0;
            sharedOf[index] = shared;
            restOf[index] = place;
            lengthOf[index] = length;
            rankOf[index] = rank;
            place += rest;
        }
        entries = index;
        entriesEnd = place;
        position = place;
        return true;
    }

    private void readKeys() throws IOException
    {
        if (chunk == null || hasKeys)
            return;
        chunk.readKeys(blockLength, block);
        hasKeys = true;
    }

    private void readKind(int shared, int rest, int index)
    {
        // the path is the same if its end is among the shared bytes
        if (index == 0 || shared <= endOfPath)
        {
            int i = position;
            while (block[i] != SegmentKeys.END_OF_PATH)
                i++;
            endOfPath = shared + i - position;
        }
        kind = block[position + endOfPath + 1 - shared];
    }

    private void grow()
    {
        int size = sharedOf.length * 2;
        sharedOf = Arrays.copyOf(sharedOf, size);
        restOf = Arrays.copyOf(restOf, size);
        lengthOf = Arrays.copyOf(lengthOf, size);
        rankOf = Arrays.copyOf(rankOf, size);
    }

    @Override
    public byte[] key()
    {
        return key;
    }

    @Override
    public int length()
    {
        return length;
    }

    @Override
    public int shared()
    {
        return sharedOf[entry];
    }

    @Override
    public int count()
    {
        return count;
    }

    @Override
    public boolean isDerived()
    {
        return key[SegmentKeys.endOfPath(key, length) + 1] >= SegmentKeys.PATH;
    }

    /**
     * @return the rank of the value among those of its path, from 1 on
     */
    public int rank()
    {
        return rankOf[entry];
    }

    @Override
    public void rows(int[] rows, int offset) throws IOException
    {
        if (onlyRow >= 0)
            rows[offset] = onlyRow;
        else if (count == segment.rowCount())
        {
            for (int row = 0; row < count; row++)
                rows[offset + row] = row;
        }
        else if (count > MAX_ROWS_IN_BLOCK)
        {
            if (lists == null)
                lists = segment.rowList();
            openList(lists).next(rows, offset, offset + count);
        }
        else
        {
            goToRows();
            int row = 0;
            for (int i = 0; i < count; i++)
            {
                row += readVInt();
                rows[offset + i] = row;
            }
        }
    }

    PostingList postingList() throws IOException
    {
        if (count == segment.rowCount())
            return new SegmentMatches.AllRows(count);
        if (count > MAX_ROWS_IN_BLOCK)
            return openList(segment.rowList());
        int[] rows = new int[count];
        rows(rows, 0);
        return new IntArrayPostingList(rows);
    }

    /**
     * Lets the list read the rows of the key, which has more than fit beside it, but not all.
     */
    private RowList openList(RowList list) throws IOException
    {
        PathEntry path = goToRows();
        int values = path == null ? 1 : path.values;
        boolean hasRanks = path != null && path.column == SegmentWriter.RANKS_BESIDE_ROWS;
        if (!SegmentWriter.hasOwnList(count, segment.rowCount(), segment.documents(), hasRanks, values))
        {
            if (!isForMerge)
                return segment.openDocuments(list);
            if (documents == null)
                documents = segment.rowList();
            return segment.openDocuments(documents);
        }
        long start = readVLong();
        int bytes = readVInt();
        if (isForMerge)
            checkTo(list.input, start);
        int markCount = RowListWriter.markCount(bytes);
        int[] marks = markCount == 0 ? NO_MARKS : new int[markCount];
        for (int i = 0; i < markCount; i++)
            marks[i] = (int) INT.get(block, position + i * Integer.BYTES);
        return list.open(start, bytes, count, hasRanks ? PackedNumbers.bits(values - 1) : 0, marks);
    }

    /**
     * Goes to the rows of the current key, or the place of their list.
     *
     * @return what the entry of a path has before that, or {@code null} for other keys
     */
    @Nullable
    private PathEntry goToRows()
    {
        position = rowsPosition;
        if (key[SegmentKeys.endOfPath(key, length) + 1] != SegmentKeys.PATH)
            return null;
        PathEntry path = new PathEntry(count, readVInt());
        if (count > MAX_ROWS_IN_BLOCK)
            path.setColumn(readVLong(), readVLong(), readVLong(), readVLong());
        return path;
    }

    boolean isOfAllDocuments()
    {
        return SegmentWriter.hasAllDocuments(count, segment.rowCount(), segment.documents());
    }

    /**
     * @return the sum of the {@link SegmentWriter#hash} of the rows of the key, which are more than {@link SegmentWriter#MAX_ROWS_WITHOUT_SUM} and not all documents
     */
    long sum()
    {
        goToRows();
        readVLong();
        int marks = RowListWriter.markCount(readVInt());
        return (long) LONG.get(block, position + marks * Integer.BYTES);
    }

    /**
     * @return what the current entry of a path says
     */
    PathEntry path()
    {
        return goToRows();
    }

    @Override
    public void finish() throws IOException
    {
        if (!isForMerge)
            return;
        if (entriesOpened != segment.keyCount())
            throw segment.damagedKeys("There are " + entriesOpened + " keys and not " + segment.keyCount());
        checkTo(input, input.length());
        if (lists == null)
            lists = segment.rowList();
        checkTo(lists.input, lists.input.length());
    }

    /** Touch each page skipped over by the decoder, including padding and lists of derived keys. */
    private static void checkTo(RandomAccessReader reader, long end)
    {
        for (long page = PageAware.padded(reader.getFilePointer()); page < end; page += PageAware.PAGE_SIZE)
            reader.seek(page);
    }

    @Override
    public void close()
    {
        release();
        FileUtils.closeQuietly(input, lists, documents);
    }

    private int position;

    private int readVInt()
    {
        return (int) readVLong();
    }

    private long readVLong()
    {
        byte b = block[position++];
        long value = b & 0x7FL;
        for (int shift = 7; b < 0; shift += 7)
        {
            b = block[position++];
            value |= (b & 0x7FL) << shift;
        }
        return value;
    }

    static int readVInt(RandomAccessReader input) throws IOException
    {
        byte b = input.readByte();
        int value = b & 0x7F;
        for (int shift = 7; b < 0; shift += 7)
        {
            b = input.readByte();
            value |= (b & 0x7F) << shift;
        }
        return value;
    }

    static final class PathEntry
    {
        /** The rows that have the path. */
        final int rows;
        final int values;
        /** Where the ranks are, or that they are beside the rows of the list, or -1 if there are none. */
        long column = -1;
        /** The first block with a value of the path, how far the last is from it, and where the places between are. */
        long firstBlock;
        long lastBlock;
        long blocks;

        private PathEntry(int rows, int values)
        {
            this.rows = rows;
            this.values = values;
        }

        private void setColumn(long column, long firstBlock, long lastBlock, long blocks)
        {
            this.column = column;
            this.firstBlock = firstBlock;
            this.lastBlock = lastBlock;
            this.blocks = blocks;
        }
    }
}
