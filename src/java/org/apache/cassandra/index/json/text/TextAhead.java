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

import java.io.Closeable;
import java.io.IOException;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.IOUtils;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Asks for what a search is going to read of a segment, as soon as its words are found. Otherwise each part is a read of its
 * own that the search waits for. Asking for pages that are already in memory adds overhead, so nothing is asked for before
 * a read was slow.
 */
final class TextAhead implements Closeable
{
    private static final int PAGE = 1 << 12;
    /** So much is asked for from the start of a list of rows, and of the table to skip its blocks. */
    private static final int BYTES_OF_START = 1 << 16;
    /** Parts that are as near as that are asked for in one call. */
    private static final int BYTES_BETWEEN = 1 << 14;
    /** The lengths of a path are asked for if so many of their pages have a row that matches on average. */
    private static final int PAGES_OF_ROW = 16;

    /** A read that takes longer may not be one from memory. */
    @VisibleForTesting
    static volatile long slowReadNanos = 20_000;

    /** Of the lists of words that are counted one after the other. */
    private static final int FIRST_BYTES_OF_LISTS = 1 << 14;
    private static final int MAX_BYTES_OF_LISTS = 1 << 18;

    private final File rows;
    private final File lengths;
    /** {@code null} if no path keeps them. */
    @Nullable
    private final File positions;
    /** By path, where its lengths are. */
    private final long[] from;
    private final long[] to;
    private final boolean[] isDense;
    private final TextProbe probe;
    /** For a byte that nobody needs. The compiler leaves out a read of a mapped file whose result isn't stored where others can see it. */
    private final byte[] read = new byte[1];

    private static final class File implements Closeable
    {
        private final IndexInput input;
        private final TextFiles.Ahead ahead;

        private File(TextFiles files, String name) throws IOException
        {
            input = files.open(name);
            try
            {
                ahead = files.openAhead(name);
            }
            catch (Throwable t)
            {
                IOUtils.closeWhileHandlingException(input);
                throw t;
            }
        }

        @Override
        public void close() throws IOException
        {
            input.close();
        }
    }

    private TextAhead(File rows, File lengths, @Nullable File positions, long[] from, long[] to, boolean[] isDense, TextProbe probe)
    {
        this.probe = probe;
        this.rows = rows;
        this.lengths = lengths;
        this.positions = positions;
        this.from = from;
        this.to = to;
        this.isDense = isDense;
    }

    static TextAhead open(TextFiles files, TextLengths textLengths, TextPaths paths) throws IOException
    {
        int pathCount = paths.size();
        long[] from = new long[pathCount];
        long[] to = new long[pathCount];
        boolean[] isDense = new boolean[pathCount];
        for (int path = 0; path < pathCount; path++)
        {
            TextLengths.PathMeta meta = textLengths.meta(path);
            from[path] = meta.start;
            to[path] = meta.end();
            isDense[path] = meta.isDense();
        }
        File rows = null;
        File lengthsOfTexts = null;
        File positions = null;
        try
        {
            rows = new File(files, TextFiles.ROWS);
            lengthsOfTexts = new File(files, TextFiles.LENGTHS);
            if (paths.havePositions())
                positions = new File(files, TextFiles.POSITIONS);
            return new TextAhead(rows, lengthsOfTexts, positions, from, to, isDense,
                                 new TextProbe(files, files.openAhead(TextProbe.WORDS), rows.ahead, files.openAhead(TextProbe.TREE)));
        }
        catch (Throwable t)
        {
            IOUtils.closeWhileHandlingException(rows, lengthsOfTexts, positions);
            throw t;
        }
    }

    static boolean isSlow(long started)
    {
        return nanoTime() - started > slowReadNanos;
    }

    boolean isCached()
    {
        return rows.ahead.isCached();
    }

    TextProbe probe()
    {
        return probe;
    }

    /**
     * @param runs the first row of each run and the one after its last
     */
    void askForLengths(Prefetches loads, int path, int[] runs, int rowsOfSegment)
    {
        if (from[path] == to[path] || runs.length == 0)
            return;
        if (!isDense[path])
        {
            lengths.ahead.ask(loads, from[path], to[path]);
            return;
        }
        long start = from[path] + runs[0];
        for (int i = 2; i < runs.length; i += 2)
        {
            if (runs[i] - runs[i - 1] <= TextProbe.MAX_GAP)
                continue;
            lengths.ahead.ask(loads, start, from[path] + runs[i - 1]);
            start = from[path] + runs[i];
        }
        lengths.ahead.ask(loads, start, from[path] + runs[runs.length - 1]);
    }

    /**
     * The lists of rows of words that follow each other, which are asked for in parts, as nobody knows how many of the words are counted. For files that are read through the
     * chunk cache.
     */
    final class Lists
    {
        private long endOfAsked;
        private long bytes = FIRST_BYTES_OF_LISTS;

        /**
         * @param first of the rows that are looked for
         */
        void ask(Prefetches loads, V10SectionB.Entry entry, int first, int last, int rowsOfSegment)
        {
            if (!entry.isExternal())
                return;
            long start = entry.blocksStart;
            long table = entry.footerOffset;
            long end = entry.listEnd;
            if (end <= endOfAsked)
                return;
            if (end - start > MAX_BYTES_OF_LISTS && entry.hasSkipTable())
            {
                double bytesOfRow = (double) (table - start) / rowsOfSegment;
                rows.ahead.ask(loads, Math.max(start, start + (long) (bytesOfRow * first) - PAGE), Math.min(table, start + (long) (bytesOfRow * last) + 2 * PAGE));
                rows.ahead.ask(loads, table, end);
                loads.start();
                return;
            }
            long from = Math.max(start, endOfAsked);
            if (start > endOfAsked + bytes)
                bytes = FIRST_BYTES_OF_LISTS;
            endOfAsked = rows.ahead.ask(loads, from, Math.max(end, from + bytes));
            bytes = Math.min(MAX_BYTES_OF_LISTS, 2 * bytes);
            loads.start();
        }
    }

    /**
     * What one search asks for.
     */
    final class Search
    {
        private boolean isSlow;
        /** Of the lists that follow each other, which are beside each other in the file. */
        private long listsFrom;
        private long listsTo;

        /**
         * Reads something in the middle of the part first, unless a read was slow before. The ends of a file are in memory
         * since it was opened.
         */
        private void ask(File file, long from, long to) throws IOException
        {
            long limit = Math.min(to, file.input.length());
            // the search finds out what is wrong with a place that isn't in the file
            if (from < 0 || from >= limit)
                return;
            if (!isSlow)
            {
                IndexInput input = file.input.clone();
                try
                {
                    input.seek(from + (limit - from) / 2);
                    long started = nanoTime();
                    input.readBytes(read, 0, 1);
                    isSlow = isSlow(started);
                }
                finally
                {
                    if (input instanceof TextInput)
                        ((TextInput) input).release();
                }
                // the caller asks for all segments then
                if (isSlow && TextInput.stopsAtMissing())
                    throw MissingPart.INSTANCE;
            }
            if (isSlow)
                file.ahead.ask(from, limit);
        }

        /**
         * @param matching how many rows of the range have a word at the path, about
         */
        void askForLengths(int path, int first, int end, int rowsOfSegment, long matching) throws IOException
        {
            if (from[path] == to[path])
                return;
            boolean isRange = isDense[path];
            if (!isRange && end - first < rowsOfSegment / 2)
                return;
            long start = isRange ? from[path] + first : from[path];
            long limit = isRange ? from[path] + end : to[path];
            if (matching * PAGES_OF_ROW >= (limit - start) / PAGE)
                ask(lengths, start, limit);
        }

        void addList(V10SectionB.Entry entry) throws IOException
        {
            if (!entry.isExternal())
                return;
            if (entry.listEnd - entry.blocksStart <= BYTES_OF_START || !entry.hasSkipTable())
            {
                addPart(entry.blocksStart, entry.listEnd);
                return;
            }
            addPart(entry.blocksStart, Math.min(entry.blocksStart + BYTES_OF_START, entry.footerOffset));
            addPart(entry.footerOffset, Math.min(entry.footerOffset + BYTES_OF_START, entry.listEnd));
        }

        /**
         * Of one list, whose positions are read in the order of its rows.
         */
        final class Positions
        {
            private long endOfAsked;
            private long bytes = FIRST_BYTES_OF_LISTS;

            /**
             * Asks for more each time while the rows are near each other.
             */
            void ask(long start, long end) throws IOException
            {
                if (end <= endOfAsked)
                    return;
                boolean isNear = endOfAsked > 0 && start <= endOfAsked + bytes;
                long from = isNear ? Math.max(start, endOfAsked) : start;
                bytes = isNear ? Math.min(MAX_BYTES_OF_LISTS, 2 * bytes) : FIRST_BYTES_OF_LISTS;
                endOfAsked = isNear ? Math.max(end, from + bytes) : end;
                Search.this.ask(positions, from, endOfAsked);
            }
        }

        private void addPart(long start, long end) throws IOException
        {
            if (start < listsFrom || start > listsTo + BYTES_BETWEEN)
            {
                askForLists();
                listsFrom = start;
                listsTo = end;
            }
            listsTo = Math.max(listsTo, end);
        }

        /**
         * Asks for the lists that were added.
         */
        void askForLists() throws IOException
        {
            ask(rows, listsFrom, listsTo);
            listsFrom = 0;
            listsTo = 0;
        }
    }

    @Override
    public void close() throws IOException
    {
        IOUtils.close(rows, lengths, positions);
    }
}
