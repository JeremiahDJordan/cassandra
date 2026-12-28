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

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.json.text.TextSource;
import org.apache.cassandra.index.sai.disk.json.KeySource;
import org.apache.cassandra.index.sai.disk.json.KeyedRows;
import org.apache.cassandra.index.sai.disk.json.RowNumbers;
import org.apache.cassandra.utils.MurmurHash;

/**
 * A segment whose documents go into new sstables, by a flush or a compaction.
 */
interface SegmentSource extends Closeable
{
    /** The row cursor of an sstable. A flush looks up each row in its shard instead. */
    @Nullable
    default KeyedRows rows() throws IOException
    {
        return null;
    }

    KeySource keys() throws IOException;

    /**
     * @return the words of the analyzed paths, {@code null} if there are none
     */
    @Nullable
    TextSource text();

    /**
     * @return an empty map for the rows of the source
     */
    RowNumbers numbers();

    /**
     * Reads all of the source to find out.
     *
     * @return whether it isn't as it was written
     */
    default boolean isDamaged()
    {
        return false;
    }

    @Override
    void close();

    /**
     * Tells documents with the same key and write time apart.
     *
     * @return a number of 6 bytes that isn't {@link KeyedRows#DELETION}
     */
    static long hash(ByteBuffer json)
    {
        long[] hash = new long[2];
        MurmurHash.hash3_x64_128(json, json.position(), json.remaining(), 0, hash);
        return numberOf(hash[0]);
    }

    @VisibleForTesting
    static long numberOf(long hash)
    {
        long number = hash & 0xFFFF_FFFF_FFFFL;
        return number == KeyedRows.DELETION ? 1 : number;
    }
}
