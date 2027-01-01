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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Walks through several segments for a pattern before a search needs what is found, with the help of threads that no search wants. The search is right
 * whatever part was done, as it looks itself for the rest. It spends the steps of a walk when it uses what was found.
 */
public final class SharedWalk
{
    /** A shorter walk takes less than it costs to wake other threads. */
    @VisibleForTesting
    public static volatile long nanosAlone = TimeUnit.MILLISECONDS.toNanos(1);

    /**
     * The walk through one segment for one pattern. What it finds is kept where the search looks for it.
     */
    public interface Part
    {
        /**
         * @return whether nothing is left to do, as it was found before
         */
        boolean isKnown();

        /**
         * @param limit for this thread only. The walk ends with its exceptions
         */
        void walk(SearchLimit limit) throws IOException;
    }

    /** Ends a walk that the search can do without. */
    private static final class Left extends RuntimeException
    {
        private static final Left instance = new Left();

        private Left()
        {
            super(null, null, false, false);
        }
    }

    private final List<Part> parts;
    private final SearchLimit limit;
    private final boolean isOnWords;
    private final AtomicInteger next = new AtomicInteger();
    private final AtomicLong spent = new AtomicLong();
    /** Whether nobody needs the other walks, as the search has failed or its words take too much. */
    private volatile boolean isStopped;
    private int helpers;
    private boolean isOver;

    private SharedWalk(List<Part> parts, SearchLimit limit, boolean isOnWords)
    {
        this.parts = parts;
        this.limit = limit;
        this.isOnWords = isOnWords;
    }

    /**
     * @param all those that take longest first
     * @param limit that several threads can use
     */
    public static void start(List<? extends Part> all, SearchLimit limit) throws IOException
    {
        start(all, limit, false);
    }

    /**
     * The same for the statistics of words, which have a {@link SearchLimit#spendOnWords limit of their own}.
     */
    static void startOnWords(List<? extends Part> all, SearchLimit limit) throws IOException
    {
        start(all, limit, true);
    }

    private static void start(List<? extends Part> all, SearchLimit limit, boolean isOnWords) throws IOException
    {
        List<Part> parts = new ArrayList<>(all.size());
        for (Part part : all)
        {
            if (!part.isKnown())
                parts.add(part);
        }
        // the search does a single one itself
        if (parts.size() > 1)
            new SharedWalk(parts, limit, isOnWords).run();
    }

    private void run() throws IOException
    {
        long started = nanoTime();
        boolean[] isShared = new boolean[1];
        BooleanSupplier askForHelp = () -> {
            if (!isShared[0] && nanoTime() - started >= nanosAlone)
            {
                isShared[0] = true;
                limit.shareWork(this::help);
            }
            return false;
        };
        try
        {
            while (walkNext(limit, askForHelp));
        }
        catch (Left e)
        {
            // the search goes as far as its limit itself
        }
        catch (UncheckedInterruptedException | Error e)
        {
            isStopped = true;
            throw e;
        }
        catch (IOException | RuntimeException e)
        {
            isStopped = true;
            // it throws this again if the time or the steps are over. Otherwise the search finds the damage when it comes to the segment, and can tell the file
            limit.spend(0);
        }
        finally
        {
            end();
            limit.giveBack(spent.get(), isOnWords ? spent.get() : 0, 0, 0);
        }
    }

    /**
     * @param isWanted whether the thread has to leave the walk, asked between its steps
     */
    private boolean walkNext(SearchLimit limit, BooleanSupplier isWanted) throws IOException
    {
        int i = next.getAndIncrement();
        if (i >= parts.size())
            return false;
        parts.get(i).walk(steps -> {
            spent.addAndGet(steps);
            if (!isOnWords)
                limit.spend(steps);
            else if (!limit.spendOnWords(steps, 0))
                isStopped = true;
            if (isStopped || isWanted.getAsBoolean())
                throw Left.instance;
        });
        return true;
    }

    private boolean help(BooleanSupplier isWanted)
    {
        synchronized (this)
        {
            if (isOver)
                return false;
            helpers++;
        }
        try
        {
            return walkNext(limit.ofHelpers(), isWanted);
        }
        catch (Left e)
        {
            return false;
        }
        catch (Throwable t)
        {
            // the search finds the same when it comes to this segment
            JVMStabilityInspector.inspectThrowable(t);
            return false;
        }
        finally
        {
            synchronized (this)
            {
                helpers--;
                notifyAll();
            }
        }
    }

    /**
     * Waits for those that still read a segment, which can be closed after the search.
     */
    private synchronized void end()
    {
        isOver = true;
        boolean wasInterrupted = false;
        while (helpers > 0)
        {
            try
            {
                wait();
            }
            catch (InterruptedException e)
            {
                wasInterrupted = true;
            }
        }
        if (wasInterrupted)
            Thread.currentThread().interrupt();
    }
}
