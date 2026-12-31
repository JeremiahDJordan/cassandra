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

package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.io.util.LoadedPages;
import org.apache.cassandra.io.util.Prefetches;

/**
 * Look-ups in the row keys of the segments of a search. One that needs a page that isn't in the chunk cache asks for it and waits until the others have run, then it runs
 * again. So they end in any order. If no more pages can be asked for, those that have asked end before others go on.
 */
public final class RowKeyLookUps
{
    /** How many wait at most, and for how many rows or keys callers hold what they look for. */
    public static final int AT_ONCE = 1024;
    /**
     * A look-up asks for a few entries of pages, pages of the trie and the page with the key, each of which leads to the next. Usually it needs far fewer runs. With so many the
     * cache loses its pages before it comes to them again, and it would never end.
     */
    private static final int MAX_RUNS = 16;

    public interface LookUp
    {
        /**
         * Can run again for the same one, so it changes nothing before its last read.
         */
        void run(int number) throws IOException;
    }

    private static final class Missed
    {
        private final int number;
        private int runs;
        private LoadedPages.NotLoadedException page;

        private Missed(int number)
        {
            this.number = number;
        }
    }

    private final List<? extends TableRows> segments;
    private final Prefetches prefetches;
    private final LookUp lookUp;
    private final SearchLimit work;
    private final Queue<Missed> asked = new ArrayDeque<>();
    /** Those whose page couldn't be asked for. */
    private final Queue<Missed> refused = new ArrayDeque<>();

    private RowKeyLookUps(List<? extends TableRows> segments, Prefetches prefetches, LookUp lookUp, SearchLimit work)
    {
        this.segments = segments;
        this.prefetches = prefetches;
        this.lookUp = lookUp;
        this.work = work;
    }

    /**
     * @param prefetches {@code null} if all files are mapped
     * @param count of the look-ups
     */
    public static void run(List<? extends TableRows> segments, @Nullable Prefetches prefetches, int count, LookUp lookUp, SearchLimit work) throws IOException
    {
        if (prefetches != null)
        {
            new RowKeyLookUps(segments, prefetches, lookUp, work).run(count);
            return;
        }
        for (int i = 0; i < count; i++)
        {
            work.spend(0);
            lookUp.run(i);
        }
    }

    /**
     * The same for look-ups that only load the pages that they need. Who reads these then pays for them, but for the last one of each segment, which stays open.
     */
    public static void load(List<? extends TableRows> segments, @Nullable Prefetches prefetches, int count, LookUp lookUp, SearchLimit work) throws IOException
    {
        int openedBefore = takeOpenedPages(segments);
        if (openedBefore > 0)
            work.spendOnKeys(SearchSteps.lookedUp(openedBefore, SearchSteps.KEY_PAGE));
        run(segments, prefetches, count, lookUp, work);
        takeOpenedPages(segments);
    }

    /**
     * The same for the tokens of some rows of each segment.
     *
     * @param counts how many there are of each
     */
    public static void loadTokens(List<? extends TableRows> segments, @Nullable Prefetches prefetches, List<int[]> rows, int[] counts, SearchLimit work) throws IOException
    {
        int count = 0;
        for (int ofSegment : counts)
            count += ofSegment;
        int[] segmentOf = new int[count];
        int[] rowOf = new int[count];
        int size = 0;
        for (int i = 0; i < counts.length; i++)
        {
            Arrays.fill(segmentOf, size, size + counts[i], i);
            System.arraycopy(rows.get(i), 0, rowOf, size, counts[i]);
            size += counts[i];
        }
        load(segments, prefetches, count, i -> segments.get(segmentOf[i]).token(rowOf[i]), work);
    }

    private static int takeOpenedPages(List<? extends TableRows> segments)
    {
        int opened = 0;
        for (int i = 0; i < segments.size(); i++)
            opened += segments.get(i).takeOpenedPages();
        return opened;
    }

    private void run(int count) throws IOException
    {
        setWaiting(false);
        try
        {
            int next = 0;
            while (next < count || !asked.isEmpty() || !refused.isEmpty())
            {
                boolean canAsk = true;
                while (canAsk && !refused.isEmpty() && asked.size() < AT_ONCE)
                {
                    canAsk = refused.peek().page.ask(prefetches);
                    if (canAsk)
                        asked.add(refused.poll());
                }
                while (canAsk && next < count && asked.size() < AT_ONCE)
                    canAsk = run(next++, null);
                // other searches have asked for as much as all of them can
                if (asked.isEmpty() && !refused.isEmpty())
                    runToTheEnd(refused.poll().number);
                // all at once, as pages near each other are loaded with one read
                if (!asked.isEmpty())
                    prefetches.start();
                for (int left = asked.size(); left > 0; left--)
                {
                    Missed first = asked.poll();
                    work.spend(0);
                    first.page.load();
                    run(first.number, first);
                }
            }
        }
        finally
        {
            setWaiting(true);
        }
    }

    /**
     * @param missed {@code null} for the first run
     * @return false if it needs a page that can't be asked for
     */
    private boolean run(int number, @Nullable Missed missed) throws IOException
    {
        if (missed != null && missed.runs == MAX_RUNS - 1)
        {
            runToTheEnd(number);
            return true;
        }
        work.spend(0);
        try
        {
            lookUp.run(number);
            return true;
        }
        catch (LoadedPages.NotLoadedException e)
        {
            Missed again = missed == null ? new Missed(number) : missed;
            again.runs++;
            again.page = e;
            boolean isAsked = e.ask(prefetches);
            (isAsked ? asked : refused).add(again);
            return isAsked;
        }
    }

    private void runToTheEnd(int number) throws IOException
    {
        work.spend(0);
        setWaiting(true);
        lookUp.run(number);
        setWaiting(false);
    }

    private void setWaiting(boolean isWaiting)
    {
        for (int i = 0; i < segments.size(); i++)
            segments.get(i).setWaiting(isWaiting);
    }
}
