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
package org.apache.cassandra.index.sai.disk.v10;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Queue;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.v10.dict.V10BlockCodec;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.util.LoadedPages;
import org.apache.cassandra.io.util.Prefetches;

/**
 * The look-ups of terms that a query does next, in all segments. When one of them has to wait for a page, the pages that
 * the next ones need are loaded together. Nothing is done as long as all pages are in the chunk cache.
 */
public final class TermsAhead implements V10RebuffererPageSource.LoadsAhead
{
    private static final Logger logger = LoggerFactory.getLogger(TermsAhead.class);

    /** How many look-ups go on together at most. */
    private static final int AT_ONCE = 1024;

    /**
     * A look-up needs a page of the filter, those of the trie, the block and the postings, one after another. With more
     * rounds the cache loses its pages before it comes to them again.
     */
    private static final int MAX_ROUNDS = 10;

    private final QueryContext context;
    /** Each adds its look-ups. */
    private final Queue<Runnable> segments = new ArrayDeque<>(4);
    private final Deque<LookUp> lookUps = new ArrayDeque<>(0);

    public TermsAhead(QueryContext context)
    {
        this.context = context;
    }

    private static final class LookUp
    {
        private final V10DictionaryReader reader;
        private final byte[] term;
        private final boolean withPostings;

        private LookUp(V10DictionaryReader reader, byte[] term, boolean withPostings)
        {
            this.reader = reader;
            this.term = term;
            this.withPostings = withPostings;
        }
    }

    /**
     * @param segment adds the look-ups in a segment, when they are needed
     */
    public void add(Runnable segment)
    {
        segments.add(segment);
    }

    void add(V10DictionaryReader reader, byte[] term, boolean withPostings)
    {
        if (reader.loadsAhead())
            lookUps.add(new LookUp(reader, term, withPostings));
    }

    /**
     * Called when the look-ups are done or won't be.
     */
    public void clear()
    {
        segments.clear();
        lookUps.clear();
    }

    @Override
    public void beforeWait(long position)
    {
        load();
    }

    /**
     * Called before a look-up waits for a page. Loads the pages of the next look-ups, of which it is usually the first,
     * as far as the query may load at once. The others follow when one of them has to wait. An error is left to the
     * look-up that needs the page, and ends the loading ahead.
     */
    public void load()
    {
        try
        {
            while (lookUps.size() < AT_ONCE && !segments.isEmpty())
            {
                context.checkpoint();
                segments.remove().run();
            }
            // a single one gains nothing
            if (lookUps.size() > 1)
                loadPages();
            else
                lookUps.clear();
        }
        catch (AbortedOperationException e)
        {
            throw e;
        }
        catch (IOException | RuntimeException | FSReadError e)
        {
            logger.debug("Failed to load the pages of terms ahead", e);
            clear();
        }
    }

    private void loadPages() throws IOException
    {
        List<LookUp> active = new ArrayList<>(Math.min(lookUps.size(), AT_ONCE));
        while (active.size() < AT_ONCE && !lookUps.isEmpty())
            active.add(lookUps.remove());

        try (Prefetches prefetches = context.prefetches().part();
             V10BlockCodec.BlockView view = new V10BlockCodec.BlockView())
        {
            boolean isRefused = false;
            for (int round = 0; round < MAX_ROUNDS && !active.isEmpty() && !isRefused; round++)
            {
                List<LookUp> unfinished = new ArrayList<>();
                List<LoadedPages.NotLoadedException> missing = new ArrayList<>();
                for (int i = 0; i < active.size(); i++)
                {
                    context.checkpointPeriodically(i);
                    LookUp lookUp = active.get(i);
                    LoadedPages.NotLoadedException page = isRefused ? null : lookUp.reader.nextMissingPage(lookUp.term, lookUp.withPostings, view);
                    if (page != null && page.ask(prefetches))
                        missing.add(page);
                    else if (page != null)
                        isRefused = true;
                    if (page != null || isRefused)
                        unfinished.add(lookUp);
                }

                prefetches.start();
                // most wait for the same few pages, and find them in the cache after the first one
                for (LoadedPages.NotLoadedException page : missing)
                {
                    context.checkpoint();
                    page.load();
                }
                context.checkpoint();
                active = unfinished;
            }

            for (int i = active.size() - 1; isRefused && i >= 0; i--)
                lookUps.addFirst(active.get(i));
        }
    }
}
