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

package org.apache.cassandra.index.json.search;

import java.util.concurrent.atomic.AtomicInteger;

import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.service.reads.CountedRows;
import org.apache.cassandra.service.reads.RowReads;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

/**
 * Lets the searches on JSON indexes take every table for a slow one, so that they read their rows together.
 */
public final class SlowRows
{
    private static final AtomicInteger running = new AtomicInteger();
    private static final AtomicInteger most = new AtomicInteger();
    private static final AtomicInteger count = new AtomicInteger();

    private SlowRows()
    {
    }

    /**
     * Until all injections are deleted.
     */
    public static void inject() throws Throwable
    {
        for (String method : new String[]{ "isSlow", "mayHaveWaited" })
        {
            Injections.inject(Injections.newCustom("slow_rows_" + method)
                                        .add(InvokePointBuilder.newInvokePoint().onClass(RowReads.class).onMethod(method))
                                        .add(ActionBuilder.newActionBuilder().actions().doReturn(true))
                                        .build());
        }
    }

    /**
     * The same, and lets each read take some milliseconds and be counted.
     */
    public static void injectWithDelay() throws Throwable
    {
        inject();
        Expression onRead = Expression.expr(SlowRows.class.getName()).method("onRead").args();
        Expression onEnd = Expression.expr(SlowRows.class.getName()).method("onEnd").args();
        for (Class<?> reader : new Class<?>[]{ CountedRows.class, UnorderedRows.class })
        {
            String method = reader == CountedRows.class ? "read" : "readRow";
            Injections.inject(Injections.newCustom("delay_" + method)
                                        .add(InvokePointBuilder.newInvokePoint().onClass(reader).onMethod(method).atEntry())
                                        .add(ActionBuilder.newActionBuilder().actions().doAction(onRead))
                                        .build(),
                              Injections.newCustom("end_" + method)
                                        .add(InvokePointBuilder.newInvokePoint().onClass(reader).onMethod(method).atExit())
                                        .add(ActionBuilder.newActionBuilder().actions().doAction(onEnd))
                                        .build());
        }
        forget();
    }

    /** Called by the injections. */
    public static void onRead()
    {
        count.incrementAndGet();
        most.accumulateAndGet(running.incrementAndGet(), Math::max);
        sleepUninterruptibly(5, MILLISECONDS);
    }

    /** Called by the injections. */
    public static void onEnd()
    {
        running.decrementAndGet();
    }

    public static void forget()
    {
        most.set(0);
        count.set(0);
    }

    /**
     * @return the reads since the last call of {@link #forget}
     */
    public static int count()
    {
        return count.get();
    }

    /**
     * @return how many of them ran at the same time
     */
    public static int most()
    {
        return most.get();
    }

    /**
     * @return the tasks of the threads that read for the searches
     */
    public static long tasksOfOthers()
    {
        return RowReads.instance.executor.getCompletedTaskCount();
    }
}
