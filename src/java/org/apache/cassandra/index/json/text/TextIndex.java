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
import java.util.Arrays;

import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The counts of one segment, on disk or in memory. Rows that were deleted or replaced are in them.
 */
public interface TextIndex
{
    /**
     * @param path its place in the {@link TextPaths}
     * @param i its place in the query
     */
    void addPath(TextStatistics statistics, int i, int path) throws IOException;

    /**
     * @return the rows that have the word at the path, or 0
     */
    long documents(int path, byte[] word) throws IOException;

    interface WordCounts
    {
        long documents(int path, byte[] word) throws IOException;
    }

    /** One reader for the terms of a query. */
    default WordCounts wordCounts()
    {
        return this::documents;
    }

    /**
     * @param steps gets those to count rows, if the index has to do that for each word
     */
    default WordCounts wordCounts(LimitedWords.Steps steps)
    {
        return wordCounts();
    }

    /**
     * @return the different words at the path
     */
    Words wordList(int path) throws IOException;

    /**
     * @param start one to three characters in UTF-8
     * @param steps of the walk through the words, if there is one
     */
    default StartCounts.Counts countsOfStart(int path, byte[] start, LimitedWords.Steps steps) throws IOException
    {
        StartCounts.Start counts = new StartCounts.Start();
        Words all = wordList(path);
        LimitedWords words = new LimitedWords(all, steps);
        for (boolean hasWord = words.seek(ByteBuffer.wrap(start)); hasWord; hasWord = words.next())
        {
            byte[] word = ByteBufferUtil.getArray(words.word());
            if (word.length < start.length || !Arrays.equals(word, 0, start.length, start, 0, start.length))
                break;
            counts.add(word, 0, word.length, (int) words.documents());
        }
        if (all.areAllRowsRead())
            counts.rowsOfRare = counts.entries;
        return counts.counts();
    }

    /**
     * @return what one reader of the files holds of them at most, 0 if they are mapped or there are none
     */
    default int bytesOfReader()
    {
        return 0;
    }

    /**
     * @return the smallest page size that file reads can return in parts, or 0 if mapped without page checks or in memory
     */
    default int bytesOfPagePart()
    {
        return bytesOfReader();
    }
}
