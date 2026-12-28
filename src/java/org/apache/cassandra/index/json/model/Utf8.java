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

package org.apache.cassandra.index.json.model;

/**
 * The UTF-8 form of well-formed strings, written in place. The parser leaves no lone surrogate in a document.
 */
public final class Utf8
{
    private Utf8()
    {
    }

    /**
     * @return the number of bytes of the string, or the maximum when it has more
     */
    static int length(String string, int max)
    {
        int chars = string.length();
        // a char has one byte at least
        int length = Math.min(chars, max);
        for (int i = 0; i < chars && length < max; i++)
        {
            char c = string.charAt(i);
            if (c >= 0x80)
                length += c < 0x800 || Character.isSurrogate(c) ? 1 : 2;
        }
        return Math.min(length, max);
    }

    /**
     * Writes the characters between two indexes, up to the end given for the bytes. The last character may be cut.
     *
     * @return the offset after the last byte
     * @throws IllegalArgumentException if there is a lone surrogate before the end given for the bytes
     */
    public static int write(String string, int from, int to, byte[] bytes, int offset, int end)
    {
        for (int i = from; i < to && offset < end; i++)
        {
            char c = string.charAt(i);
            if (c < 0x80)
            {
                bytes[offset++] = (byte) c;
                continue;
            }

            int character = c;
            int continuations = c < 0x800 ? 1 : 2;
            int first = c < 0x800 ? 0xC0 : 0xE0;
            if (Character.isSurrogate(c))
            {
                i++;
                if (Character.isLowSurrogate(c) || i == to || !Character.isLowSurrogate(string.charAt(i)))
                    throw new IllegalArgumentException("The string has a lone surrogate");
                character = Character.toCodePoint(c, string.charAt(i));
                continuations = 3;
                first = 0xF0;
            }
            bytes[offset++] = (byte) (first | character >> 6 * continuations);
            while (continuations > 0 && offset < end)
            {
                continuations--;
                bytes[offset++] = (byte) (0x80 | character >> 6 * continuations & 0x3F);
            }
        }
        return offset;
    }
}
