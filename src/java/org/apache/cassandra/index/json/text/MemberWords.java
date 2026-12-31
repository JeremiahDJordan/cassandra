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

import java.nio.charset.StandardCharsets;

/**
 * An analyzed path that ends in a wildcard has the words of all members of an object in one field. Each word is there with the name of its member before it, and the
 * name is there by itself for a member that has any word.
 */
final class MemberWords
{
    /** Of a key before a pattern or a word with typing errors, whose automaton has a state for each byte. */
    static final int MAX_KEY_BYTES_OF_PATTERN = 500;
    /** After the name, which doesn't have it, so that no name begins with another one. */
    private static final char END = '\u0000';
    /** Before 1 for {@link #END} in a name, and before 2 for itself. */
    private static final char ESCAPE = '\u0001';

    private MemberWords()
    {
    }

    /**
     * @return the member of a {@link #key}
     */
    static String member(byte[] key)
    {
        String escaped = new String(key, StandardCharsets.UTF_8);
        StringBuilder member = new StringBuilder(escaped.length());
        for (int i = 0; i < escaped.length() - 1; i++)
            member.append(escaped.charAt(i) == ESCAPE ? (char) (escaped.charAt(++i) - 1) : escaped.charAt(i));
        return member.toString();
    }

    /**
     * @throws InvalidTextQueryException if the key is too long to be before a pattern
     */
    static void checkIsShort(byte[] key) throws InvalidTextQueryException
    {
        if (key.length > MAX_KEY_BYTES_OF_PATTERN)
            throw new InvalidTextQueryException("The name of the member is too long for a pattern or typing errors, it has " + (key.length - 1) + " bytes and can have " +
                                                (MAX_KEY_BYTES_OF_PATTERN - 1));
    }

    static boolean isKey(byte[] bytes)
    {
        return bytes.length == 0 || bytes[bytes.length - 1] == END && startOfWord(bytes, 0, bytes.length) == bytes.length;
    }

    /**
     * @return where the word after the key begins
     */
    static int startOfWord(byte[] bytes, int offset, int end)
    {
        while (offset < end && bytes[offset] != END)
            offset++;
        return Math.min(end, offset + 1);
    }

    static byte[] key(String member)
    {
        StringBuilder key = new StringBuilder(member.length() + 1);
        for (int i = 0; i < member.length(); i++)
        {
            char next = member.charAt(i);
            if (next == END || next == ESCAPE)
                key.append(ESCAPE).append((char) (next + 1));
            else
                key.append(next);
        }
        return key.append(END).toString().getBytes(StandardCharsets.UTF_8);
    }
}
