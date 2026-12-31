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

import java.util.Arrays;

import org.apache.cassandra.utils.ObjectSizes;

/**
 * The positions of the words of one text. Those of a word are ascending, and each is stored as the difference to the one before it in 7 bits a byte, as the files of a
 * segment have them.
 */
final class WordPositions
{
    private static final int MAX_BYTES = 5;

    final byte[] bytes;
    /** Where the positions of each word begin, and where the last ones end. */
    final int[] offsets;

    private WordPositions(byte[] bytes, int[] offsets)
    {
        this.bytes = bytes;
        this.offsets = offsets;
    }

    /**
     * @param ends where the positions of each word begin, with the end of the last ones. The array is kept
     */
    static WordPositions of(int[] positions, int[] ends)
    {
        // nearly all differences have one or two bytes
        byte[] bytes = new byte[2 * positions.length + MAX_BYTES];
        int size = 0;
        int next = 0;
        for (int word = 0; word < ends.length - 1; word++)
        {
            int end = ends[word + 1];
            ends[word] = size;
            for (int before = 0; next < end; before = positions[next++])
            {
                if (size + MAX_BYTES > bytes.length)
                    bytes = Arrays.copyOf(bytes, 2 * bytes.length);
                size = write(bytes, size, positions[next] - before);
            }
        }
        ends[ends.length - 1] = size;
        return new WordPositions(Arrays.copyOf(bytes, size), ends);
    }

    private static int write(byte[] bytes, int place, int value)
    {
        while ((value & ~0x7F) != 0)
        {
            bytes[place++] = (byte) (value | 0x80);
            value >>>= 7;
        }
        bytes[place++] = (byte) value;
        return place;
    }

    long memory()
    {
        return ObjectSizes.sizeOfArray(bytes) + ObjectSizes.sizeOfArray(offsets);
    }
}
