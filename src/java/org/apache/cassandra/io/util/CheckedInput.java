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

package org.apache.cassandra.io.util;

import java.io.IOException;
import java.util.Arrays;

/**
 * Reads the lengths and counts of paging states and messages, and checks them before memory is taken for what follows.
 */
public final class CheckedInput
{
    private static final int CHUNK_SIZE = 1 << 16;

    private CheckedInput()
    {
    }

    /**
     * @return an unsigned number that is at most the limit
     */
    public static int readNumber(DataInputPlus in, int limit) throws IOException
    {
        long number = in.readUnsignedVInt();
        if (number < 0 || number > limit)
            throw new IOException("A number is larger than it can be");
        return (int) number;
    }

    /**
     * @return a count of bytes that follow, or of things that take a byte or more. The input of a message in several frames
     * doesn't know what is left, so a list without a limit of its own has to grow with what is read
     */
    public static int readCount(DataInputPlus in, int limit) throws IOException
    {
        int count = readNumber(in, limit);
        if (in instanceof DataInputBuffer && count > ((DataInputBuffer) in).available())
            throw new IOException("A length or count is larger than what is left");
        return count;
    }

    /**
     * @return bytes that follow their length
     */
    public static byte[] readBytes(DataInputPlus in, int limit) throws IOException
    {
        int length = readCount(in, limit);
        // the input of a message in several frames can't say that it has fewer bytes
        byte[] bytes = new byte[in instanceof DataInputBuffer ? length : Math.min(length, CHUNK_SIZE)];
        in.readFully(bytes);
        while (bytes.length < length)
        {
            int read = bytes.length;
            bytes = Arrays.copyOf(bytes, (int) Math.min(length, 2L * read));
            in.readFully(bytes, read, bytes.length - read);
        }
        return bytes;
    }
}
