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

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.function.ObjIntConsumer;

import javax.annotation.Nullable;

import com.google.common.base.Predicates;

import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TrieEntriesIterator;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.index.json.text.MemoryText;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.OpOrder;

/**
 * The index of the documents that one shard of a memtable has, in the trie that the memtable itself uses. Rows are numbered as
 * they come. A document replaced by a newer one keeps its entries and its number; the reader and the flush know from the
 * memtable which numbers count.
 * <p>
 * One thread writes at a time. A reader takes {@link #rows} first and leaves out rows from there on, so a document shows up with all
 * its keys or not at all. A document that couldn't be added keeps its number as well, and the reader leaves out those that {@link #isFailed}
 * tells.
 */
public final class MemorySegment
{
    static final ByteComparable.Version KEY_VERSION = ByteComparable.Version.OSS50;
    /** A longer key would need too much of the stack. */
    private static final int MAX_RECURSIVE_LENGTH = 128;

    private final InMemoryTrie<MemoryRows> trie;
    private final RowSlices slices = new RowSlices();
    private final MemoryRows.Adder adder = new MemoryRows.Adder(slices);
    private final Set<String> patternPaths;
    @Nullable
    private final TextPaths textPaths;
    /** Gets the texts of each row before the row is visible, {@code null} for a row without one. */
    @Nullable
    private final ObjIntConsumer<TextDocument> texts;
    /** The words of the same rows, if some paths are analyzed and nobody else has them. */
    @Nullable
    private final MemoryText text;
    /** Written last. */
    private volatile int rows;
    /** The number of the next document. Later than {@link #rows} only while a document is added, or after one that couldn't be. */
    private int nextRow;
    /** The numbers before {@link #rows} without a whole document, ascending. */
    private volatile int[] failed = new int[0];
    private volatile ValuesByRow[] valuesByRow = new ValuesByRow[0];
    private volatile int[] notWhole = new int[0];

    /**
     * @param readOrder the order of the readers, which hold a group of it
     */
    public MemorySegment(OpOrder readOrder)
    {
        this(readOrder, BufferType.OFF_HEAP, Collections.emptySet(), null);
    }

    /**
     * @param patternPaths as {@link DocumentKeys} has them
     * @param textPaths the analyzed paths, or {@code null} if there are none
     */
    public MemorySegment(OpOrder readOrder, BufferType bufferType, Set<String> patternPaths, @Nullable TextPaths textPaths)
    {
        this(readOrder, bufferType, patternPaths, textPaths, textPaths == null ? null : new MemoryText(textPaths), null);
    }

    /**
     * @param texts gets the texts of each row before the row is visible, or {@code null} for a row without one
     */
    public MemorySegment(OpOrder readOrder, BufferType bufferType, Set<String> patternPaths, @Nullable TextPaths textPaths, ObjIntConsumer<TextDocument> texts)
    {
        this(readOrder, bufferType, patternPaths, textPaths, null, texts);
    }

    private MemorySegment(OpOrder readOrder, BufferType bufferType, Set<String> patternPaths, @Nullable TextPaths textPaths, @Nullable MemoryText text,
                          @Nullable ObjIntConsumer<TextDocument> texts)
    {
        this.patternPaths = patternPaths;
        this.textPaths = textPaths;
        this.text = text;
        this.texts = text == null ? texts : (document, row) -> text.add(document);
        trie = InMemoryTrie.longLivedOrdered(KEY_VERSION, bufferType, readOrder, new MemoryRows.Serializer());
    }

    /**
     * @param json the document, or {@code null} when the row has none
     * @return the number of the row
     */
    public int add(@Nullable ByteBuffer json)
    {
        PreparedDocument document = new PreparedDocument(json, patternPaths, textPaths);
        int row = add(document);
        document.release();
        return row;
    }

    /**
     * If this fails, no search finds the document.
     *
     * @param document prepared with the paths of this segment
     * @return the number of the row
     * @throws IllegalStateException if there is no space for the document
     */
    public synchronized int add(PreparedDocument document)
    {
        // some keys can have it when this fails, so no other document gets it
        int row = nextRow++;
        adder.row = row;
        if (textPaths != null)
            texts.accept(document.texts(), row);
        for (int start = 0; start < document.size; )
        {
            int length = ByteArrayUtil.getUnsignedShort(document.keys, start);
            start += Short.BYTES;
            add(document.keys, start, start + length);
            start += length;
        }
        int[] allFailed = failed;
        int before = rows;
        if (row > before)
        {
            allFailed = Arrays.copyOf(failed, failed.length + row - before);
            for (int i = before; i < row; i++)
                allFailed[failed.length + i - before] = i;
        }
        int[] allNotWhole = notWhole;
        if (document.isDocument() && !document.isWhole() && notWhole.length <= SegmentReader.MAX_NOT_WHOLE)
        {
            allNotWhole = Arrays.copyOf(notWhole, notWhole.length + 1);
            allNotWhole[notWhole.length] = row;
        }
        // nothing fails from here on
        failed = allFailed;
        notWhole = allNotWhole;
        rows = row + 1;
        return row;
    }

    /**
     * @return the number of the row that the next document gets
     */
    public int nextRow()
    {
        return nextRow;
    }

    /**
     * @param row before {@link #rows}
     * @return whether its document couldn't be added, so that only some of its keys are there
     */
    public boolean isFailed(int row)
    {
        int[] current = failed;
        return current.length > 0 && Arrays.binarySearch(current, row) >= 0;
    }

    /**
     * Doesn't wait for a document that is being added.
     *
     * @return whether there is so little space for more keys or their rows that a new memtable should take them
     */
    public boolean isNearlyFull()
    {
        return trie.reachedAllocatedSizeThreshold() || slices.isNearlyFull();
    }

    private void add(byte[] key, int start, int end)
    {
        for (ValuesByRow values : valuesByRow)
            values.add(key, start, end, adder.row);
        try
        {
            if (end - start <= MAX_RECURSIVE_LENGTH)
                trie.putRecursive(key, start, end, adder, adder);
            else
                trie.putSingleton(ByteComparable.preencoded(KEY_VERSION, key, start, end - start), adder, adder);
        }
        catch (TrieSpaceExhaustedException e)
        {
            // the memtable is flushed long before
            throw new IllegalStateException(e);
        }
    }

    public int rows()
    {
        return rows;
    }

    /**
     * @return as {@link SegmentReader#notWhole}
     */
    public int[] notWhole()
    {
        return notWhole;
    }

    /**
     * Makes the values by row of a path when it is asked for the first time.
     *
     * @param prefix the {@link SegmentKeys#prefix} of its values
     * @return {@code null} while another thread makes them
     */
    @Nullable
    ValuesByRow valuesByRow(byte[] prefix)
    {
        ValuesByRow values = find(prefix);
        if (values != null)
            return values.isComplete ? values : null;

        int rowsBefore;
        synchronized (this)
        {
            values = find(prefix);
            if (values != null)
                return values.isComplete ? values : null;
            // the writer adds those of later rows from now on
            rowsBefore = nextRow;
            values = new ValuesByRow(prefix);
            ValuesByRow[] all = Arrays.copyOf(valuesByRow, valuesByRow.length + 1);
            all[all.length - 1] = values;
            valuesByRow = all;
        }
        fill(values, prefix, rowsBefore);
        values.isComplete = true;
        return values;
    }

    @Nullable
    private ValuesByRow find(byte[] prefix)
    {
        for (ValuesByRow values : valuesByRow)
        {
            if (values.isOf(prefix))
                return values;
        }
        return null;
    }

    private void fill(ValuesByRow values, byte[] prefix, int rowsBefore)
    {
        ByteComparable first = ByteComparable.preencoded(KEY_VERSION, prefix);
        ByteComparable end = ByteComparable.preencoded(KEY_VERSION, SegmentMatches.withKind(prefix, (byte) (SegmentKeys.VALUE + 1)));
        Iterator<Map.Entry<ByteComparable.Preencoded, MemoryRows>> entries = trie.slice(first, true, end, false).entryIterator();
        int[] found = new int[1];
        while (entries.hasNext())
        {
            Map.Entry<ByteComparable.Preencoded, MemoryRows> entry = entries.next();
            byte[] key = entry.getKey().asByteComparableArray(KEY_VERSION);
            MemoryRows ofValue = entry.getValue();
            if (found.length < ofValue.count)
                found = new int[ofValue.count];
            ofValue.copyTo(found, 0, slices);
            byte[] value = Arrays.copyOfRange(key, prefix.length, key.length);
            values.countBytes(value);
            for (int i = 0; i < ofValue.count && found[i] < rowsBefore; i++)
                values.set(found[i], value);
        }
    }

    public long usedBytes()
    {
        return usedBytesOffHeap() + usedBytesOnHeap();
    }

    public long usedBytesOffHeap()
    {
        return trie.usedSizeOffHeap();
    }

    public long usedBytesOnHeap()
    {
        long bytes = trie.usedSizeOnHeap() + slices.size() + (text == null ? 0 : text.usedBytes());
        for (ValuesByRow values : valuesByRow)
            bytes += values.usedBytes();
        return bytes;
    }

    /**
     * Frees the memory of a segment that has no readers.
     */
    public void discard()
    {
        trie.discardBuffers();
    }

    /**
     * @return the words of the rows, {@code null} if no path is analyzed or others have them
     */
    @Nullable
    public MemoryText text()
    {
        return text;
    }

    Trie<MemoryRows> trie()
    {
        return trie;
    }

    RowSlices slices()
    {
        return slices;
    }

    /**
     * All keys. For a segment that isn't written to any more.
     */
    public KeySource source()
    {
        return new Source(trie, slices);
    }

    /**
     * The keys from one on and before another one, which can be read while others are added.
     */
    Source source(byte[] from, byte[] end)
    {
        return new Source(trie.slice(ByteComparable.preencoded(KEY_VERSION, from), true, ByteComparable.preencoded(KEY_VERSION, end), false), slices);
    }

    static final class Source extends TrieEntriesIterator<MemoryRows, MemoryRows> implements KeySource
    {
        private final RowSlices slices;
        private MemoryRows current;
        private int shared;
        private int lowest;

        private Source(Trie<MemoryRows> trie, RowSlices slices)
        {
            super(trie, Direction.FORWARD, Predicates.alwaysTrue());
            this.slices = slices;
        }

        @Override
        public void resetPathLength(int newLength)
        {
            super.resetPathLength(newLength);
            lowest = Math.min(lowest, newLength);
        }

        @Override
        protected MemoryRows mapContent(MemoryRows content, byte[] bytes, int byteLength)
        {
            return content;
        }

        @Override
        public boolean advance()
        {
            lowest = keyPos;
            if (!hasNext())
                return false;
            shared = lowest;
            current = next();
            return true;
        }

        @Override
        public byte[] key()
        {
            return keyBytes;
        }

        @Override
        public int length()
        {
            return keyPos;
        }

        @Override
        public int shared()
        {
            return shared;
        }

        @Override
        public int count()
        {
            return current.count;
        }

        @Override
        public void rows(int[] rows, int offset)
        {
            current.copyTo(rows, offset, slices);
        }

        void addRows(RowSet.Builder rows)
        {
            current.addTo(rows, slices);
        }

        @Override
        public boolean isDerived()
        {
            return keyBytes[SegmentKeys.endOfPath(keyBytes, keyPos) + 1] >= SegmentKeys.PATH;
        }

        @Override
        public void close()
        {
        }
    }
}
