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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.io.util.Prefetches;

/**
 * What a search asks for in all of its segments before it reads them one after the other: the words, then the places of their rows, then these rows and the
 * lengths of the texts. So it waits once for each of these steps, and not for each word in each segment.
 * <p>
 * For one thread. It has to be closed before the segments are.
 */
public final class WordsAhead implements Closeable
{
    /** The words that begin with the same letters lie together in ascending leaf blocks. */
    private static final int BYTES_OF_PATTERN = 1 << 16;
    private static final int BYTES_OF_BLOCK = 512;
    /** A shorter list is asked for whole, whatever rows of it are wanted. */
    @VisibleForTesting
    static volatile int bytesOfShortList = 1 << 16;

    private final List<TextSegment> segments;
    private final RepeatableWork work;
    /** From the first part on that wasn't in memory. */
    @Nullable
    private Prefetches loads;
    /** If the caller has none. */
    @Nullable
    private Prefetches own;
    private List<TextProbe.Search> searches;
    /** The segments before this one were asked for. */
    private int asked;
    /** The one after the segment that is searched now. */
    private int next;

    /**
     * @param loads those of the search, which closes them, {@code null} if it has none
     * @param work of all reads
     */
    public WordsAhead(List<TextSegment> segments, @Nullable Prefetches loads, RepeatableWork work)
    {
        this.segments = segments;
        this.work = work;
        this.loads = loads;
    }

    /**
     * @return for parts that a read of the words asks for itself, {@code null} if the files aren't read through the chunk cache
     */
    @Nullable
    public Prefetches loads()
    {
        if (segments.isEmpty() || !segments.get(0).ahead().isCached())
            return null;
        if (loads == null)
            loads = own = new Prefetches();
        return loads;
    }

    public interface Read<T>
    {
        T read() throws IOException;
    }

    /**
     * @param read of the words of a query in all segments, which can begin again
     */
    public <T> T readWords(TextQuery query, Read<T> read) throws IOException
    {
        return read(read, () -> {
            askForWords(query);
            return null;
        });
    }

    /**
     * The same if the words are counted in some rows, for which their lists are read. The words that match a pattern ask for theirs as they are found.
     *
     * @param runs as in {@link #readRows}
     */
    public <T> T readWords(TextQuery query, Runs runs, Read<T> read) throws IOException
    {
        return read(read, () -> {
            List<WordList> lists = askForWords(query);
            int[][] wantedOf = new int[segments.size()][];
            for (int segment = 0; segment < wantedOf.length; segment++)
            {
                wantedOf[segment] = runs.of(segment);
                for (int i = 0; i < query.pathCount() && wantedOf[segment].length > 0; i++)
                    segments.get(segment).ahead().askForLengths(loads, query.path(i), wantedOf[segment], segments.get(segment).rows());
            }
            lists.removeIf(list -> list.list == null || list.list.docFreq == 0 || wantedOf[list.segment].length == 0);
            askForLists(lists, wantedOf);
            return null;
        });
    }

    /**
     * @param segment the next one to be searched
     * @param read of this segment, which can begin again
     * @param runs for a segment the first row of each run that is searched and the one after its last, ascending
     */
    public <T> T readRows(int segment, RankedText ranked, Runs runs, Read<T> read) throws IOException
    {
        if (segment < asked)
            return read.read();
        return read(read, () -> {
            askForRows(segment, ranked, runs);
            return null;
        });
    }

    public interface Runs
    {
        int[] of(int segment) throws IOException;
    }

    /**
     * As long as all is in memory nothing is asked for. A read that would wait ends, and begins again when the rest was asked for, too.
     */
    private <T> T read(Read<T> read, Read<Void> ask) throws IOException
    {
        if (segments.isEmpty() || !segments.get(0).ahead().isCached())
            return read.read();
        work.start();
        TextInput.stopAtMissing(true);
        try
        {
            return read.read();
        }
        catch (MissingPart e)
        {
            work.giveBack();
        }
        finally
        {
            TextInput.stopAtMissing(false);
        }
        if (loads == null)
            loads = own = new Prefetches();
        if (searches == null)
        {
            searches = new ArrayList<>(segments.size());
            for (TextSegment segment : segments)
                searches.add(segment.ahead().probe().new Search(segment.words(), loads));
        }
        ask.read();
        // the read looks for the same words
        work.giveBack();
        return read.read();
    }

    /**
     * One thing to find out in one segment.
     */
    private abstract class Probed
    {
        final int segment;

        private Probed(int segment)
        {
            this.segment = segment;
        }

        /**
         * @return whether it is done, else a part of a file has to be read first
         */
        abstract boolean probe(TextProbe.Search search) throws IOException;

        int bytesAfterMissing()
        {
            return 0;
        }
    }

    /**
     * Asks for all parts that are missing at once, waits for them, and tries again. A part that the search can't ask for now is read by the wait. One that is missing
     * again doesn't stay in the cache, so what needs it is left to the search.
     */
    private void probe(List<? extends Probed> all) throws IOException
    {
        List<Probed> left = new ArrayList<>(all);
        Set<TextProbe.Missing> read = new HashSet<>();
        while (!left.isEmpty())
        {
            List<Probed> stopped = new ArrayList<>();
            Set<TextProbe.Missing> parts = new LinkedHashSet<>();
            for (Probed probed : left)
            {
                TextProbe.Search search = searches.get(probed.segment);
                if (probed.probe(search))
                    continue;
                TextProbe.Missing missing = search.askForMissing(probed.bytesAfterMissing());
                if (read.contains(missing))
                    continue;
                parts.add(missing);
                stopped.add(probed);
            }
            start();
            for (TextProbe.Missing missing : parts)
            {
                work.spend(0);
                missing.read();
            }
            read.addAll(parts);
            left = stopped;
        }
    }

    private void start()
    {
        loads.start();
        for (TextProbe.Search search : searches)
            search.start();
    }

    /**
     * Finds the words of a query, so that a look-up of them doesn't wait.
     */
    private List<WordList> askForWords(TextQuery query) throws IOException
    {
        List<Probed> all = new ArrayList<>();
        List<WordList> lists = new ArrayList<>();
        for (int segment = 0; segment < segments.size(); segment++)
        {
            for (TextQuery.Word word : query.words())
            {
                for (int i = 0; i < query.pathCount(); i++)
                {
                    if (!word.isAt(i))
                        continue;
                    int path = query.path(i);
                    for (byte[] term : word.terms())
                        lists.add(new WordList(segment, path, term));
                    if (word.pattern() != null)
                        all.add(new Start(segment, path, word.pattern().prefix()));
                }
            }
        }
        all.addAll(lists);
        probe(all);
        return lists;
    }

    /**
     * The first word of a pattern.
     */
    private final class Start extends Probed
    {
        private final int path;
        private final byte[] from;

        private Start(int segment, int path, byte[] from)
        {
            super(segment);
            this.path = path;
            this.from = from;
        }

        @Override
        boolean probe(TextProbe.Search search) throws IOException
        {
            return search.canStartAt(path, from);
        }

        @Override
        int bytesAfterMissing()
        {
            return BYTES_OF_PATTERN;
        }
    }

    /**
     * The rows of a word.
     */
    private final class WordList extends Probed
    {
        private final int path;
        private final byte[] word;
        @Nullable
        private V10SectionB.Entry list;

        private WordList(int segment, int path, byte[] word)
        {
            super(segment);
            this.path = path;
            this.word = word;
        }

        @Override
        boolean probe(TextProbe.Search search) throws IOException
        {
            list = search.find(path, word);
            return list != null;
        }

        private boolean isShort()
        {
            return !list.hasSkipTable() || (list.listEnd - list.blocksStart) <= bytesOfShortList;
        }

        private void askForAll()
        {
            if (list.isExternal())
                ask(segment, list.blocksStart, list.listEnd);
        }
    }

    /**
     * The part of a list with a run of rows.
     */
    private final class Part extends Probed
    {
        private final WordList of;
        private final int first;
        private final int last;
        private long from = -1;
        private long to = -1;

        private Part(WordList of, int first, int last)
        {
            super(of.segment);
            this.of = of;
            this.first = first;
            this.last = last;
        }

        @Override
        boolean probe(TextProbe.Search search) throws IOException
        {
            if (from < 0)
                from = search.placeOf(of.list, first);
            if (from >= 0 && to < 0)
                to = search.placeOf(of.list, last);
            return isFound();
        }

        private boolean isFound()
        {
            return from >= 0 && to >= 0;
        }

        private void ask()
        {
            if (from < of.list.footerOffset)
                WordsAhead.this.ask(segment, from, Math.min(to + BYTES_OF_BLOCK, of.list.footerOffset));
        }
    }

    /**
     * Asks for the rows of all words that a search is going to rank, and for the lengths of their texts.
     */
    private void askForRows(int from, RankedText ranked, Runs runs) throws IOException
    {
        int[][] wantedOf = new int[segments.size()][];
        List<WordList> lists = new ArrayList<>();
        for (int segment = from; segment < segments.size(); segment++)
        {
            wantedOf[segment] = runs.of(segment);
            if (wantedOf[segment].length == 0)
                continue;
            TextSegment text = segments.get(segment);
            for (List<RankedText.Term> word : ranked.termsIn(text, PartialText.fewRows(wantedOf[segment], text.rows()), work, text.ahead().isCached() ? loads : null))
            {
                for (RankedText.Term term : word)
                    lists.add(new WordList(segment, term.path(), term.bytes()));
            }
        }
        next = from + 1;
        asked = segments.size();
        probe(lists);
        lists.removeIf(list -> list.list == null || list.list.docFreq == 0);
        for (int segment = from; segment < segments.size(); segment++)
            askForLengths(segment, lists, wantedOf[segment]);
        askForLists(lists, wantedOf);
    }

    /**
     * Asks for the parts of the lists that have the wanted rows.
     */
    private void askForLists(List<WordList> lists, int[][] wantedOf) throws IOException
    {
        List<Part> parts = new ArrayList<>();
        for (WordList list : lists)
        {
            if (!list.list.isExternal())
                continue;
            int[] wanted = wantedOf[list.segment];
            if (list.isShort() || isMostOf(wanted, segments.get(list.segment).rows()))
            {
                list.askForAll();
                continue;
            }
            ask(list.segment, list.list.footerOffset, list.list.listEnd);
            for (int i = 0; i < wanted.length; i += 2)
                parts.add(new Part(list, wanted[i], wanted[i + 1] - 1));
        }
        start();

        probe(parts);
        for (Part part : parts)
        {
            if (part.isFound())
                part.ask();
        }
        start();
    }

    /**
     * If the search can't ask for more now, the segments that come later ask again when it is their turn.
     */
    private void ask(int segment, long from, long to)
    {
        if (searches.get(segment).ask(true, from, to) < to)
            asked = Math.min(asked, Math.max(segment, next));
    }

    private static boolean isMostOf(int[] runs, int rows)
    {
        long wanted = 0;
        for (int i = 0; i < runs.length; i += 2)
            wanted += runs[i + 1] - runs[i];
        return wanted > rows / 2;
    }

    private void askForLengths(int segment, List<WordList> lists, int[] runs)
    {
        Set<Integer> asked = new HashSet<>();
        for (WordList list : lists)
        {
            if (list.segment == segment && list.list.docFreq > 0 && asked.add(list.path))
                segments.get(segment).ahead().askForLengths(loads, list.path, runs, segments.get(segment).rows());
        }
    }

    @Override
    public void close()
    {
        if (own != null)
            own.close();
    }
}
