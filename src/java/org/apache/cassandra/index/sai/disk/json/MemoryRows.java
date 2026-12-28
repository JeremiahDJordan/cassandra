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

import org.agrona.concurrent.UnsafeBuffer;
import org.apache.cassandra.db.tries.ContentSerializer;
import org.apache.cassandra.db.tries.InMemoryTrie;

/**
 * The rows of a key of a {@link MemorySegment}, as one reader sees them: ascending, each once. A single row is part of the
 * pointer in the trie. More are in {@link RowSlices}, and a cell of the trie has their number and where they start.
 */
final class MemoryRows
{
    int count;
    /** The row if there is one only, else the address of the first slice. */
    int start;
    /** The address of the last slice. */
    int last;

    MemoryRows(int count, int start, int last)
    {
        this.count = count;
        this.start = start;
        this.last = last;
    }

    void copyTo(int[] rows, int offset, RowSlices slices)
    {
        if (count == 1)
            rows[offset] = start;
        else
            slices.read(start, count, rows, offset);
    }

    void addTo(RowSet.Builder rows, RowSlices slices)
    {
        if (count == 1)
            rows.add(start);
        else
            slices.read(start, count, rows);
    }

    /**
     * Adds the current row of a segment. For the one writer of the trie.
     */
    static final class Adder implements InMemoryTrie.UpsertTransformer<MemoryRows, Adder>
    {
        private final RowSlices slices;
        // The trie serializes the result of a write before it returns.
        private final MemoryRows result = new MemoryRows(0, 0, 0);
        int row;

        Adder(RowSlices slices)
        {
            this.slices = slices;
        }

        @Override
        public MemoryRows apply(MemoryRows existing, Adder ignored)
        {
            if (existing == null)
            {
                result.count = 1;
                result.start = row;
                return result;
            }
            if (existing.count == 1)
            {
                if (existing.start == row)
                    return existing;
                result.start = result.last = slices.first(existing.start, row);
            }
            else
            {
                result.last = slices.append(existing.last, existing.count, row);
                if (result.last == -1)
                    return existing;
                result.start = existing.start;
            }
            result.count = existing.count + 1;
            return result;
        }
    }

    static final class Serializer implements ContentSerializer<MemoryRows>
    {
        private static final int COUNT = 0;
        private static final int START = 4;
        private static final int LAST = 8;

        @Override
        public int idIfSpecial(MemoryRows rows, boolean shouldPresentAfterBranch)
        {
            return rows.count == 1 ? rows.start : -1;
        }

        @Override
        public MemoryRows special(int id)
        {
            return new MemoryRows(1, id, 0);
        }

        @Override
        public int serialize(MemoryRows rows, boolean shouldPresentAfterBranch, UnsafeBuffer buffer, int position)
        {
            buffer.putInt(position + START, rows.start);
            buffer.putInt(position + LAST, rows.last);
            buffer.putIntVolatile(position + COUNT, rows.count);
            return 0;
        }

        @Override
        public MemoryRows deserialize(UnsafeBuffer buffer, int position, int offsetBits)
        {
            // the count is written last and read first, so a reader finds as many rows in the slices as it says
            int count = buffer.getIntVolatile(position + COUNT);
            return new MemoryRows(count, buffer.getInt(position + START), buffer.getInt(position + LAST));
        }

        @Override
        public int updateInPlace(UnsafeBuffer buffer, int position, int offsetBits, MemoryRows rows)
        {
            buffer.putInt(position + LAST, rows.last);
            buffer.putIntVolatile(position + COUNT, rows.count);
            return offsetBits;
        }

        @Override
        public void releaseSpecial(int id)
        {
        }

        @Override
        public boolean releaseNeeded(int offsetBits)
        {
            return false;
        }

        @Override
        public void release(UnsafeBuffer buffer, int position, int offsetBits)
        {
        }

        @Override
        public boolean shouldPreserveSpecialWithoutChildren(int id)
        {
            return true;
        }

        @Override
        public boolean shouldPreserveWithoutChildren(int offsetBits)
        {
            return true;
        }

        @Override
        public boolean shouldPreserveWithoutChildren(UnsafeBuffer buffer, int position, int offsetBits)
        {
            return true;
        }

        @Override
        public boolean shouldPresentSpecialAfterBranch(int id)
        {
            return false;
        }

        @Override
        public boolean shouldPresentAfterBranch(int offsetBits)
        {
            return false;
        }

        @Override
        public void completeMutation()
        {
        }

        @Override
        public void abortMutation()
        {
        }

        @Override
        public long usedSizeOffHeap()
        {
            return 0;
        }

        @Override
        public long usedSizeOnHeap()
        {
            return 0;
        }

        @Override
        public long unusedReservedOnHeapMemory()
        {
            return 0;
        }

        @Override
        public void releaseReferencesUnsafe()
        {
        }

        @Override
        public String dumpSpecial(int id)
        {
            return Integer.toString(id);
        }

        @Override
        public String dumpContent(UnsafeBuffer buffer, int position, int offsetBits)
        {
            return buffer.getInt(position + COUNT) + " rows";
        }
    }
}
