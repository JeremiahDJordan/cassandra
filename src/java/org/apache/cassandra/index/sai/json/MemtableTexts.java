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

package org.apache.cassandra.index.sai.json;

import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.text.MemoryText;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The words of the documents of several shards of a memtable. A search looks for each word in each part, so there are fewer of these than shards.
 * <p>
 * A writer holds the lock of the shard of its memtable around everything, then that of its shard here, then that of the part. Nobody takes them the other
 * way round.
 */
final class MemtableTexts
{
    private static final int CORES_FOR_A_PART = 4;
    /** Of all memtables on the heap, for each part. The addresses in a part end at 2 GiB. */
    private static final int MAX_MEBIBYTES = 1024;
    private static final int PAGE_SHIFT = 10;
    private static final int PAGE_ROWS = 1 << PAGE_SHIFT;

    final MemoryText text;
    /** By row the shard, and in the lower half the row there. */
    private volatile long[][] places = new long[4][];
    /** Those that {@link #newBytes} has returned. */
    private final AtomicLong returnedBytes = new AtomicLong();

    private MemtableTexts(TextPaths paths)
    {
        text = new MemoryText(paths);
    }

    @VisibleForTesting
    static int count(int shards)
    {
        int byCores = FBUtilities.getAvailableProcessors() / CORES_FOR_A_PART;
        long needed = (DatabaseDescriptor.getMemtableHeapSpaceInMiB() + MAX_MEBIBYTES - 1) / MAX_MEBIBYTES;
        return (int) Math.min(shards, Math.max(1, Math.max(needed, byCores)));
    }

    /**
     * Neighbours share a part, as a search for some of the tokens needs few parts then.
     *
     * @return the part of a shard
     */
    static int part(int shard, int shards, int parts)
    {
        return (int) ((long) shard * parts / shards);
    }

    /**
     * @return the first shard index owned by {@code part} (exclusive end when {@code part == parts})
     */
    static int firstShard(int part, int shards, int parts)
    {
        return (int) (((long) part * shards + parts - 1) / parts);
    }

    static MemtableTexts[] of(TextPaths paths, int shards)
    {
        MemtableTexts[] parts = new MemtableTexts[count(shards)];
        for (int i = 0; i < parts.length; i++)
            parts[i] = new MemtableTexts(paths);
        return parts;
    }

    /**
     * @param row of the shard, greater than the one that it has added before
     * @return the row in this part
     */
    int add(int shard, int row, TextDocument document)
    {
        return text.add(document, added -> setPlace(added, (long) shard << Integer.SIZE | row));
    }

    /**
     * Called for one row at a time, as {@link MemoryText} has its lock.
     */
    private void setPlace(int row, long place)
    {
        long[][] current = places;
        int page = row >>> PAGE_SHIFT;
        if (page == current.length)
            current = Arrays.copyOf(current, 2 * page);
        if (current[page] == null)
        {
            current[page] = new long[PAGE_ROWS];
            places = current;
        }
        current[page][row & PAGE_ROWS - 1] = place;
    }

    private long place(int row)
    {
        return places[row >>> PAGE_SHIFT][row & PAGE_ROWS - 1];
    }

    int shard(int row)
    {
        return (int) (place(row) >>> Integer.SIZE);
    }

    int rowOfShard(int row)
    {
        return (int) place(row);
    }

    /**
     * @return the bytes in use beyond those that were returned before
     */
    long newBytes()
    {
        long used = text.usedBytes() + (long) text.rows() * Long.BYTES;
        return Math.max(0, used - returnedBytes.getAndAccumulate(used, Math::max));
    }
}
