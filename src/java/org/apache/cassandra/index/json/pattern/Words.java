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

package org.apache.cassandra.index.json.pattern;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.function.IntPredicate;

/**
 * Different words, in the order of their UTF-8 bytes: those of a text path in one segment, or the short strings at a path.
 */
public interface Words
{
    /**
     * Moves to the first word that is not before the given bytes.
     *
     * @return whether there is one
     */
    boolean seek(ByteBuffer from) throws IOException;

    /**
     * Moves to the next word.
     *
     * @return whether there is one
     */
    boolean next() throws IOException;

    /**
     * @return the UTF-8 bytes of the current word, until the next move
     */
    ByteBuffer word() throws IOException;

    /**
     * @return the number of rows with the current word, also of those that are deleted or replaced
     */
    long documents() throws IOException;

    /**
     * @return whether a ranked search looks at each row of a word, as nothing tells which ones it can pass over
     */
    default boolean areAllRowsRead()
    {
        return false;
    }

    /**
     * @return the number of those that count for the search, which can take longer to find out. Never more than {@link #documents}
     */
    default long documentsCounted() throws IOException
    {
        return documents();
    }

    /**
     * Asks for what {@link #documentsCounted} reads, before it is called for the current word of several sources.
     */
    default void askForCount() throws IOException
    {
    }

    /**
     * @return the steps that the last {@link #documentsCounted} has taken, which the caller spends
     */
    default int stepsOfCount()
    {
        return 0;
    }

    /**
     * @return whether this source can walk matches of {@code pattern} directly via
     *         {@link #startMatching(StringPattern, IntPredicate)} and {@link #nextMatch(IntPredicate)}
     */
    default boolean supportsPatternWalk(StringPattern pattern)
    {
        return false;
    }

    /**
     * Moves to the first word that matches {@code pattern}, charging work steps to {@code spendSteps} and
     * stopping if it returns {@code false}.
     */
    default boolean startMatching(StringPattern pattern, IntPredicate spendSteps) throws IOException
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Moves to the next word matching the pattern started by {@link #startMatching(StringPattern, IntPredicate)}.
     */
    default boolean nextMatch(IntPredicate spendSteps) throws IOException
    {
        throw new UnsupportedOperationException();
    }
}
