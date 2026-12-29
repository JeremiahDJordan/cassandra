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
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.json.words.V10PostingList;
import org.apache.cassandra.index.sai.disk.json.words.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.store.IndexInput;

/**
 * Finds out where a segment has the words of a search and their rows, without waiting for its files. A look-up gives up at the first part that isn't in memory.
 */
final class TextProbe
{
    static final String WORDS = TextFiles.WORDS;
    /** A tree from the starts of words to their blocks. */
    static final String TREE = TextFiles.TREE;
    /** As of {@link Prefetches}. */
    static final int MAX_GAP = 32 << 10;
    /** Sentinel entry returned when a word is known not to exist in the segment. */
    static final V10SectionB.Entry ABSENT = V10SectionB.Entry.external(0, 0L, 0L, 0L);

    private final TextFiles files;
    private final TextFiles.Ahead words;
    private final TextFiles.Ahead rows;
    private final TextFiles.Ahead tree;

    TextProbe(TextFiles files, TextFiles.Ahead words, TextFiles.Ahead rows, TextFiles.Ahead tree)
    {
        this.tree = tree;
        this.files = files;
        this.words = words;
        this.rows = rows;
    }

    /**
     * What one search looks for. For one thread.
     */
    final class Search implements TextInput.Probe
    {
        private final TextWordsReader reader;
        private final TextWordsReader.Lookup lookup;
        private final Prefetches loads;
        @Nullable
        private V10PageCursor rowsCursor;
        /** The pages of files that aren't cached, whose pages in memory nobody knows. */
        private final Set<Integer> askedOfWords = new HashSet<>();
        private final Set<Integer> askedOfRows = new HashSet<>();
        /** Since the last start, for files that aren't cached: the first byte and the one after the last by the first one. */
        private final TreeMap<Long, Long> partsOfWords = new TreeMap<>();
        private final TreeMap<Long, Long> partsOfRows = new TreeMap<>();

        /** What the last probe was stopped by. */
        private boolean isOfRows;
        private boolean isTreeMissing;
        private long missing;

        Search(TextWordsReader reader, Prefetches loads)
        {
            this.reader = reader;
            this.lookup = reader.newLookup();
            this.loads = loads;
        }

        /**
         * @return where the rows of the word are, {@link #ABSENT} if no row has it, or {@code null} if a part has to
         * be {@link #askForMissing asked for} first
         */
        @Nullable
        V10SectionB.Entry find(int path, byte[] word) throws IOException
        {
            TextInput.setProbe(this);
            try
            {
                V10SectionB.Entry entry = lookup.find(path, word);
                return entry == null ? ABSENT : entry;
            }
            catch (MissingPart e)
            {
                return null;
            }
            finally
            {
                TextInput.setProbe(null);
            }
        }

        /**
         * @return whether the first word from this one on can be read without waiting. If not, a part has to be {@link #askForMissing asked for}
         */
        boolean canStartAt(int path, byte[] from) throws IOException
        {
            TextInput.setProbe(this);
            try
            {
                lookup.seekStart(path, from);
                return true;
            }
            catch (MissingPart e)
            {
                return false;
            }
            finally
            {
                TextInput.setProbe(null);
            }
        }

        /**
         * @param list external list with a skip directory
         * @return the place of the block with the first row from this one on, {@code list.footerOffset} if there is none,
         * or -1 if a part of the skip directory has to be {@link #askForMissing asked for} first
         */
        long placeOf(V10SectionB.Entry list, int row) throws IOException
        {
            TextInput.setProbe(this);
            try
            {
                if (rowsCursor == null)
                    rowsCursor = reader.newRowsCursor();
                return V10PostingList.open(list, rowsCursor, false).blockStartForRow(row);
            }
            catch (MissingPart e)
            {
                return -1;
            }
            finally
            {
                TextInput.setProbe(null);
            }
        }

        @Override
        public boolean canRead(String name, long place, boolean isLoaded)
        {
            boolean isRows = name.equals(TextFiles.ROWS);
            if (!isRows && !name.equals(WORDS))
            {
                // if it isn't mapped
                isTreeMissing = !isLoaded;
                missing = place - tree.start();
                return isLoaded;
            }
            boolean isThere = (isRows ? rows : words).isCached() ? isLoaded : (isRows ? askedOfRows : askedOfWords).contains(PageAware.pageNum(place));
            if (!isThere)
            {
                isOfRows = isRows;
                missing = place;
            }
            return isThere;
        }

        /**
         * @param bytesAfter that the search reads after the place, about
         * @return the place where a part is missing that has to be read before the next probe
         */
        Missing askForMissing(int bytesAfter)
        {
            if (isTreeMissing)
            {
                isTreeMissing = false;
                tree.ask(loads, 0, tree.length());
                return new Missing(TREE, missing);
            }
            ask(isOfRows, missing, missing + Math.max(PageAware.PAGE_SIZE, bytesAfter));
            return new Missing(isOfRows ? TextFiles.ROWS : WORDS, missing);
        }

        /**
         * @return as {@link Prefetches#ask}
         */
        long ask(boolean isRows, long from, long to)
        {
            TextFiles.Ahead file = isRows ? rows : words;
            if (!file.isCached())
            {
                (isRows ? partsOfRows : partsOfWords).merge(from, to, Math::max);
                return to;
            }
            return file.ask(loads, from, to);
        }

        /**
         * Asks for the parts of files that aren't cached, those that are near each other with one read.
         */
        void start()
        {
            start(words, partsOfWords, askedOfWords);
            start(rows, partsOfRows, askedOfRows);
        }

        private void start(TextFiles.Ahead file, TreeMap<Long, Long> parts, Set<Integer> asked)
        {
            long from = 0;
            long to = 0;
            for (Map.Entry<Long, Long> part : parts.entrySet())
            {
                // not before, or the next look-up would read them alone
                for (int page = PageAware.pageNum(part.getKey()); page <= PageAware.pageNum(part.getValue() - 1); page++)
                    asked.add(page);
                if (to > 0 && part.getKey() > to + MAX_GAP)
                {
                    file.ask(from, to);
                    to = 0;
                }
                if (to == 0)
                    from = part.getKey();
                to = Math.max(to, part.getValue());
            }
            if (to > 0)
                file.ask(from, to);
            parts.clear();
        }
    }

    /**
     * Equal to others in the same page.
     */
    final class Missing
    {
        private final String file;
        private final long place;
        /** As in {@link TextAhead}. */
        private final byte[] read = new byte[1];

        private Missing(String file, long place)
        {
            this.file = file;
            this.place = place;
        }

        private TextProbe segment()
        {
            return TextProbe.this;
        }

        @Override
        public boolean equals(Object other)
        {
            if (!(other instanceof Missing))
                return false;
            Missing missing = (Missing) other;
            return segment() == missing.segment() && file.equals(missing.file) && PageAware.pageNum(place) == PageAware.pageNum(missing.place);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(file, PageAware.pageNum(place));
        }

        /**
         * Waits until the part is there.
         */
        void read() throws IOException
        {
            try (IndexInput in = files.open(file))
            {
                in.seek(Math.min(place, in.length() - 1));
                in.readBytes(read, 0, 1);
            }
        }
    }
}
