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

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.EscapedPaths;

/**
 * Counts the different words of a document at all analyzed paths and the different pieces of its strings for patterns, and refuses a write with more of them
 * than an index takes.
 */
public final class KeyCount
{
    private static final int MAX_KEYS = 1_000_000;
    private static final int MAX_BYTES = 32_000_000;
    /**
     * Usual documents are shorter, so that they are analyzed once. A word has at most 1,024 bytes in the index, so 20 KB with a word for each byte stay below
     * {@link #MAX_BYTES}. Only an analyzer that makes several words of each byte can exceed a limit with less. Such a document is indexed with all its words.
     * It is less if paths have the words of others once more.
     */
    private static final int MIN_BYTES_FOR_LONG_WORDS = 20_000;

    private final String place;
    private final int maxKeys;
    private final int maxBytes;
    private int keys;
    private long bytes;

    /**
     * @param place where the document is, for messages
     */
    public KeyCount(String place)
    {
        this(place, MAX_KEYS, MAX_BYTES);
    }

    @VisibleForTesting
    KeyCount(String place, int maxKeys, int maxBytes)
    {
        this.place = place;
        this.maxKeys = maxKeys;
        this.maxBytes = maxBytes;
    }

    /**
     * @param paths the analyzed paths, or {@code null} if there are none
     * @return the bytes of a document from which on its words and pieces have to be counted
     */
    public static int minBytesToCount(@Nullable TextPaths paths, boolean hasPatterns)
    {
        // a character gives at most one word of an analyzer that is built in, one for typing, one for each path that collects others, and one piece for patterns
        int perCharacter = (paths == null ? 0 : (paths.hasTyping() ? 2 : 1) + paths.collectingPaths()) + (hasPatterns ? 1 : 0);
        int most = Integer.MAX_VALUE;
        if (paths != null && (paths.hasCustomAnalyzer() || paths.hasMembers()))
            most = Math.min(MIN_BYTES_FOR_LONG_WORDS, MAX_BYTES / TextPaths.MAX_WORD_BYTES / (1 + paths.collectingPaths()));
        return perCharacter == 0 ? most : Math.min(most, MAX_KEYS / perCharacter);
    }

    /**
     * @param path in the form of {@link EscapedPaths}, where the last one was found
     * @param length of its bytes, without the path
     * @throws InvalidRequestException if there are too many now
     */
    public void add(String path, int length)
    {
        keys++;
        bytes += length;
        if (keys > maxKeys)
            throw tooMany(path, maxKeys + " different words and pieces for patterns");
        if (bytes > maxBytes)
            throw tooMany(path, maxBytes + " bytes of different words and pieces for patterns");
    }

    private InvalidRequestException tooMany(String path, String limit)
    {
        return new InvalidRequestException("Invalid document in " + place + ": it has more than " + limit + ", counted up to the path " + EscapedPaths.quote(path) +
                                           ". Use an analyzer that makes fewer of them, or leave the path out of the options of the index");
    }
}
