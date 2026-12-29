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

import java.io.IOException;
import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.json.words.V10SectionB;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The words of a segment that begin with what somebody types, up to a length. A single letter can match very many, and most of them are too long to be among the best, so the
 * walk jumps over those that begin alike.
 */
final class WordsOfStart
{
    /** That are too long, before a jump over the others, which takes as long as the walk to so many. */
    private static final int WORDS_BEFORE_JUMP = 32;

    private final RowText.RowWords words;
    private final byte[] start;
    private final int most;
    private final LimitedWords.Steps steps;
    private final int charactersOfShort;
    private boolean isStarted;
    private int tooLong;
    private boolean hasLonger;

    /**
     * @param most by so many characters the words are longer than the start at most
     */
    WordsOfStart(RowText.RowWords words, byte[] start, int most, LimitedWords.Steps steps)
    {
        this.words = words;
        this.start = start;
        this.most = most;
        this.steps = steps;
        this.charactersOfShort = RankedText.characters(ByteBuffer.wrap(start)) + most;
    }

    /**
     * @param after the word that the walk goes on after, or {@code null} at the start
     * @return by how many characters the next word is longer than the start, or -1 if there is none
     */
    int next(@Nullable ByteBuffer after) throws IOException
    {
        boolean hasWord;
        if (isStarted)
            hasWord = words.next();
        else
        {
            steps.add(SearchSteps.JUMP);
            hasWord = words.seek(after == null ? ByteBuffer.wrap(start) : after.duplicate());
            if (hasWord && after != null && words.word().equals(after))
                hasWord = words.next();
        }
        isStarted = true;
        while (hasWord)
        {
            int longer = words.charactersAfter(start, most);
            if (longer < 0)
                return -1;
            steps.add(SearchSteps.MIN_WALKED);
            steps.checkIsNotStopped();
            if (longer <= most)
            {
                tooLong = 0;
                return longer;
            }
            hasLonger = true;
            if (++tooLong < WORDS_BEFORE_JUMP)
            {
                hasWord = words.next();
                continue;
            }
            tooLong = 0;
            steps.add(SearchSteps.JUMP);
            hasWord = words.seek(afterAllThatBeginLike(words.word()));
        }
        return -1;
    }

    /**
     * @return the current word
     */
    ByteBuffer word() throws IOException
    {
        return ByteBuffer.wrap(ByteBufferUtil.getArray(words.word()));
    }

    /**
     * @return where the rows of the current word are
     */
    V10SectionB.Entry entry() throws IOException
    {
        return words.entry();
    }

    /**
     * @return whether a longer word was there
     */
    boolean hasLonger()
    {
        return hasLonger;
    }

    /**
     * @param word that is too long, as all others with these first characters
     */
    private ByteBuffer afterAllThatBeginLike(ByteBuffer word)
    {
        byte[] bytes = ByteBufferUtil.getArray(word);
        int end = 0;
        for (int i = 0; i < charactersOfShort; i++)
        {
            end++;
            while (end < bytes.length && (bytes[end] & 0xC0) == 0x80)
                end++;
        }
        // no byte of UTF-8 is the largest one
        bytes[end - 1]++;
        return ByteBuffer.wrap(bytes, 0, end);
    }
}
