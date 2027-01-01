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
import java.util.List;

import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;

/**
 * The files of one segment. The engine that has the segment stores them.
 */
public interface TextFiles
{
    /** It is written last and makes the segment complete. */
    String META = "text.meta";
    /** With the rows of the words. */
    String ROWS = "text.rows";
    /** With the positions of the words at the paths that keep them, but not of a word that only one text has, and only once. */
    String POSITIONS = "text.positions";
    /** With the leaf blocks of words. */
    String WORDS = "text.words";
    /** With the separator trie pointing to the leaf blocks of words. */
    String TREE = "text.tree";
    /** With the lengths of the texts. */
    String LENGTHS = "text.lengths";
    /** With the most frequent words for the first characters of words. */
    String STARTS = "text.starts";
    /** With a bit for each row for very frequent words. */
    String BITS = "text.bits";

    /**
     * Lets the system read parts of a file before they are used.
     */
    interface Ahead
    {
        /**
         * Doesn't wait for the read, and doesn't fail.
         */
        void ask(long from, long to);

        long length();

        /**
         * @return the place of the first byte in the file on disk, which can have others in front of it
         */
        default long start()
        {
            return 0;
        }

        /**
         * @return whether the file is read through the chunk cache, which knows what is there
         */
        default boolean isCached()
        {
            return false;
        }

        /**
         * As {@link #ask(long, long)}, by the loads of a search if the file {@link #isCached}.
         *
         * @return as {@link Prefetches#ask}
         */
        default long ask(Prefetches loads, long from, long to)
        {
            ask(from, to);
            return to;
        }
    }

    /**
     * @return the names of all files that a segment has, whatever is in it
     */
    static List<String> names(TextPaths paths)
    {
        return paths.havePositions() ? List.of(ROWS, WORDS, TREE, LENGTHS, STARTS, BITS, POSITIONS, META) : List.of(ROWS, WORDS, TREE, LENGTHS, STARTS, BITS, META);
    }

    IndexOutput create(String name) throws IOException;

    IndexInput open(String name) throws IOException;

    /**
     * @return whether the pages of the open files are compared with their checksums before use
     */
    default boolean areCompared()
    {
        return false;
    }

    /**
     * To read all of a file, in its order. It needn't be closed before the others. When {@link #areCompared} is
     * {@code true}, pages are compared against their checksums as they are read. Otherwise the caller compares the
     * checksum of the file, as {@link TextSegment#validate} does.
     */
    IndexInput openWhole(String name) throws IOException;

    /**
     * @return to ask for parts of a file, as long as the files are open
     */
    Ahead openAhead(String name) throws IOException;

    /**
     * @param name of a file that was created and closed
     */
    void sync(String name) throws IOException;
}
