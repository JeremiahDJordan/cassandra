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

package org.apache.cassandra.service.reads;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Map;
import java.util.Queue;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import org.apache.cassandra.concurrent.ExecutorLocals;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.concurrent.SharedExecutorPool;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.util.ThreadWaits;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.utils.Closeable;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Reads rows for the searches of this node. A search reads them itself, one after the other, while that is fast. When a table
 * is slow, the search asks for several rows ahead, and other threads read them at the same time.
 * <p>
 * The search goes on reading as well, and waits only for a row that another thread is reading already. So it ends however few
 * threads there are, and whatever the other searches wait for.
 */
public class RowReads
{
    public static final RowReads instance = new RowReads(newExecutor());

    /** Of the rows that were read for a search and not taken yet. */
    private static final long MAX_BYTES_AHEAD = DatabaseDescriptor.getInternodeMaxMessageSizeInBytes() / 128;

    /** A table stays a slow one for so many reads, more than the rows of a usual page. */
    private static final int SLOW_READS = 32;
    /** It is a slow one when two of so many reads were slow, as a single one can have waited for something else. */
    private static final int NEAR_READS = 8;
    /**
     * A read is slow when it takes so many times as long as to hand work to another thread, and waits. The row has to come
     * back as well, and the threads take CPU from others.
     */
    private static final int SLOW_READ = 4;

    /**
     * The reads of one search, in the order of its rows.
     */
    public interface Source
    {
        /**
         * Called by the thread of the search only, which spends the steps of the read here.
         *
         * @return {@code null} after the last one
         */
        @Nullable
        SinglePartitionReadCommand next() throws IOException;
    }

    public static int staticRowBytes(ImmutableBTreePartition partition)
    {
        Row row = partition.staticRow();
        return row.isEmpty() ? 0 : row.dataSize();
    }

    private static final class Table
    {
        // several threads can lose a read of one of them, which doesn't matter
        private volatile int slowReadsLeft;
        private volatile int sinceSlowRead = NEAR_READS;
        /**
         * How many of the next reads are looked at, as one before them took long. That one doesn't count by itself, because nobody has looked at the thread before
         * it: it may only have had no core. To look before each read costs too much for a row in memory.
         */
        private volatile int watchedReadsLeft;

        private boolean isSlow()
        {
            return slowReadsLeft > 0;
        }

        private boolean isWatched()
        {
            return watchedReadsLeft > 0;
        }

        private void watchNext(boolean isLong)
        {
            int left = watchedReadsLeft;
            if (isLong)
                watchedReadsLeft = NEAR_READS;
            else if (left > 0)
                watchedReadsLeft = left - 1;
        }

        private void onRead(boolean isSlow)
        {
            int left = slowReadsLeft;
            int since = sinceSlowRead;
            if (isSlow && since < NEAR_READS)
                slowReadsLeft = SLOW_READS;
            else if (left > 0)
                slowReadsLeft = left - 1;
            if (isSlow)
                sinceSlowRead = 0;
            else if (since < NEAR_READS)
                sinceSlowRead = since + 1;
        }
    }

    /**
     * How long it takes until another thread begins with what it is given, when there is a core for it.
     */
    private static final class HandOver
    {
        private static final int MEASURED = 9;
        private static final long VALID_NANOS = SECONDS.toNanos(1);

        /** The last ones, of which most can have waited for a core on a busy node. */
        private final long[] nanos = new long[MEASURED];
        private int next;
        private volatile int count;
        private volatile long measuredAt;
        /** The shortest one but the very shortest, or 0 until one is known. */
        private volatile long shortest;

        synchronized void add(long measured, long now)
        {
            nanos[next] = measured;
            next = (next + 1) % MEASURED;
            count = Math.min(count + 1, MEASURED);
            long[] sorted = Arrays.copyOf(nanos, count);
            Arrays.sort(sorted);
            shortest = Math.max(1, sorted[Math.min(1, count - 1)]);
            measuredAt = now;
        }

        /**
         * @return whether it should be measured again, which this expects to be done then
         */
        boolean isDue(long now)
        {
            if (count == MEASURED && now - measuredAt < VALID_NANOS)
                return false;
            measuredAt = now;
            return true;
        }

        long shortest()
        {
            return shortest;
        }
    }

    /** {@code null} when each search reads its rows alone. */
    @Nullable
    @VisibleForTesting
    public final ExecutorPlus executor;
    private final HandOver handOver = new HandOver();
    private final Cache<TableId, Table> tables = Caffeine.newBuilder()
                                                         .maximumSize(10_000)
                                                         .executor(ImmediateExecutor.INSTANCE)
                                                         .build();
    /** The searches with reads that nobody has begun. Each gives one read, and goes behind the others then. */
    private final Queue<Rows> waiting = new ArrayDeque<>();
    /** The threads that read for the searches, or are about to. */
    private int helpers;

    @VisibleForTesting
    RowReads(@Nullable ExecutorPlus executor)
    {
        this.executor = executor;
    }

    @Nullable
    @VisibleForTesting
    static ExecutorPlus newExecutor()
    {
        int threads = CassandraRelevantProperties.JSON_INDEX_CONCURRENT_ROW_READS.getInt(DatabaseDescriptor.getConcurrentReaders());
        return threads <= 0 ? null : SharedExecutorPool.SHARED.newExecutor(threads, "request", "JsonRowRead");
    }

    /**
     * To be called by the thread that searches, whose tracing and client state the reads get.
     *
     * @param reader used by several threads
     * @param isOver whether nobody waits for the search any more. Asked by several threads
     */
    public Rows rows(TableId table, Source source, Function<SinglePartitionReadCommand, ImmutableBTreePartition> reader, BooleanSupplier isOver)
    {
        return rows(table, source, reader, MAX_BYTES_AHEAD, isOver);
    }

    /**
     * @param maxBytes no further read begins while more than these were read and not taken
     */
    @VisibleForTesting
    Rows rows(TableId table, Source source, Function<SinglePartitionReadCommand, ImmutableBTreePartition> reader, long maxBytes, BooleanSupplier isOver)
    {
        return new Rows(tables.get(table, id -> new Table()), source, reader, maxBytes, isOver);
    }

    @VisibleForTesting
    boolean isSlow(long nanos)
    {
        long shortest = handOver.shortest();
        return shortest > 0 && nanos / SLOW_READ > shortest;
    }

    /**
     * A read in memory also takes long when the row is large, or when others get the core on a busy node, where more threads
     * would make that worse.
     */
    @VisibleForTesting
    boolean mayHaveWaited(ThreadWaits waits)
    {
        return waits.mayHaveWaited();
    }

    private void measureHandOver()
    {
        long start = nanoTime();
        if (!handOver.isDue(start))
            return;
        synchronized (this)
        {
            // it would wait for the end of a read
            if (helpers >= executor.getMaximumPoolSize())
                return;
        }
        executor.execute(() -> onHandedOver(start));
    }

    private void onHandedOver(long start)
    {
        long now = nanoTime();
        handOver.add(now - start, now);
    }

    /**
     * @param rows with a read that nobody has begun
     */
    private void help(Rows rows)
    {
        boolean isFirst;
        synchronized (this)
        {
            if (!rows.isWaiting)
            {
                rows.isWaiting = true;
                waiting.add(rows);
            }
            if (helpers >= executor.getMaximumPoolSize())
                return;
            isFirst = helpers++ == 0;
        }
        long start = nanoTime();
        executor.execute(() -> {
            // those that are started together wait for each other
            if (isFirst)
                onHandedOver(start);
            help();
        });
    }

    private void help()
    {
        boolean isEnded = false;
        try
        {
            while (true)
            {
                Rows rows;
                Read read;
                synchronized (this)
                {
                    do
                    {
                        rows = waiting.poll();
                        if (rows == null)
                        {
                            helpers--;
                            isEnded = true;
                            return;
                        }
                        read = rows.isOver.getAsBoolean() ? null : rows.begin();
                        rows.isWaiting = read != null;
                        if (rows.isWaiting)
                            waiting.add(rows);
                    }
                    while (read == null);
                }
                // also when the search has none, as this thread can have those of another one
                try (Closeable ignored = rows.locals.get())
                {
                    rows.run(read);
                }
                // the search may have ended without a look at it
                JVMStabilityInspector.inspectThrowable(read.partition.cause());
            }
        }
        finally
        {
            if (!isEnded)
            {
                synchronized (this)
                {
                    helpers--;
                }
            }
        }
    }

    private static final class Read
    {
        private final SinglePartitionReadCommand command;
        private final AsyncPromise<ImmutableBTreePartition> partition = new AsyncPromise<>();
        /** Written before the partition is there, as the next one. */
        private long bytes;
        private Map<ParamType, Object> params = Map.of();

        private Read(@Nullable SinglePartitionReadCommand command)
        {
            this.command = command;
        }
    }

    /**
     * The rows of one search. Used by its thread, which closes it.
     */
    public final class Rows implements Closeable
    {
        private final Table table;
        private final Source source;
        private final Function<SinglePartitionReadCommand, ImmutableBTreePartition> reader;
        private final long maxBytes;
        private final BooleanSupplier isOver;
        private final ExecutorLocals locals = ExecutorLocals.current();
        /** Asked for and not taken, only for the thread of the search. */
        private final Queue<Read> asked = new ArrayDeque<>();
        private boolean isSourceOver;
        private SinglePartitionReadCommand current;

        public SinglePartitionReadCommand command()
        {
            return current;
        }
        /** Whether this is among those that wait for a thread, for which the lock is that of all. */
        private boolean isWaiting;

        // the others have the lock of this
        private final Queue<Read> notBegun = new ArrayDeque<>();
        private int notTaken;
        private long notTakenBytes;
        private boolean isHeldBack;
        private boolean isClosed;

        private Rows(Table table, Source source, Function<SinglePartitionReadCommand, ImmutableBTreePartition> reader, long maxBytes, BooleanSupplier isOver)
        {
            this.table = table;
            this.source = source;
            this.reader = reader;
            this.maxBytes = maxBytes;
            this.isOver = isOver;
        }

        /**
         * What a read has thrown, or the source instead of it, is thrown here in its place.
         *
         * @param wanted how many rows the search needs at least if it can use all of them, with this one
         * @return the partition of the next read, or {@code null} after the last one
         */
        @Nullable
        public ImmutableBTreePartition next(int wanted) throws IOException
        {
            checkIsWanted();
            if (table.isSlow())
                askAhead(wanted);
            if (!asked.isEmpty())
                return take();
            SinglePartitionReadCommand command = isSourceOver ? null : source.next();
            isSourceOver = command == null;
            if (isSourceOver)
                return null;
            current = command;
            if (executor == null)
                return reader.apply(command);
            measureHandOver();
            return read(command);
        }

        private void checkIsWanted()
        {
            if (isOver.getAsBoolean())
                throw new AbortedOperationException();
        }

        private void askAhead(int wanted)
        {
            // enough that no thread waits for this one to ask for more
            int ahead = Math.min(wanted, 2 * executor.getMaximumPoolSize());
            while (asked.size() < ahead && !isSourceOver)
            {
                Read read;
                try
                {
                    SinglePartitionReadCommand command = source.next();
                    if (command == null)
                    {
                        isSourceOver = true;
                        return;
                    }
                    read = new Read(command);
                }
                catch (Throwable t)
                {
                    isSourceOver = true;
                    read = new Read(null);
                    read.partition.setFailure(t);
                    asked.add(read);
                    return;
                }
                asked.add(read);
                synchronized (this)
                {
                    notBegun.add(read);
                }
                // this thread reads one of them itself
                if (asked.size() > 1)
                    help(this);
            }
        }

        private ImmutableBTreePartition take() throws IOException
        {
            Read first = asked.peek();
            while (!first.partition.isDone())
            {
                checkIsWanted();
                // the first one is begun before the others
                Read next = begin();
                if (next == null)
                    first.partition.awaitUninterruptibly();
                else
                    run(next);
            }
            asked.remove();
            MessageParams.addAll(first.params);
            Throwable failure = first.partition.cause();
            if (failure != null)
            {
                Throwables.throwIfInstanceOf(failure, IOException.class);
                Throwables.throwIfUnchecked(failure);
                throw new RuntimeException(failure);
            }

            boolean needsHelp;
            synchronized (this)
            {
                notTaken--;
                notTakenBytes -= first.bytes;
                needsHelp = isHeldBack && notTakenBytes <= maxBytes;
                if (needsHelp)
                    isHeldBack = false;
            }
            if (needsHelp)
                help(this);
            current = first.command;
            return first.partition.getNow();
        }

        /**
         * @return a read for this thread, or {@code null} when none may begin
         */
        @Nullable
        private synchronized Read begin()
        {
            if (notBegun.isEmpty())
                return null;
            if (notTakenBytes > maxBytes)
            {
                isHeldBack = true;
                return null;
            }
            return notBegun.remove();
        }

        private ImmutableBTreePartition read(SinglePartitionReadCommand command)
        {
            ThreadWaits waits = table.isWatched() ? new ThreadWaits() : null;
            long start = nanoTime();
            ImmutableBTreePartition partition = reader.apply(command);
            boolean isLong = isSlow(nanoTime() - start);
            table.watchNext(isLong);
            table.onRead(isLong && waits != null && mayHaveWaited(waits));
            return partition;
        }

        private void run(Read read)
        {
            // what the read tells the coordinator counts only if its row is taken
            Map<ParamType, Object> others = MessageParams.copy();
            MessageParams.reset();
            try
            {
                ImmutableBTreePartition partition = read(read.command);
                read.bytes = staticRowBytes(partition);
                for (Iterator<Row> rows = partition.rowIterator(); rows.hasNext(); )
                    read.bytes += rows.next().dataSize();
                onRead(read);
                read.params = MessageParams.copy();
                read.partition.setSuccess(partition);
            }
            catch (Throwable t)
            {
                read.params = MessageParams.copy();
                read.partition.setFailure(t);
            }
            finally
            {
                MessageParams.reset();
                MessageParams.addAll(others);
            }
        }

        private synchronized void onRead(Read read)
        {
            if (isClosed)
            {
                JsonSearchMetrics.unusedRows.inc();
                return;
            }
            notTaken++;
            notTakenBytes += read.bytes;
        }

        /**
         * Begins no further read, and doesn't wait for those that others have begun.
         */
        @Override
        public void close()
        {
            synchronized (this)
            {
                if (isClosed)
                    return;
                isClosed = true;
                notBegun.clear();
                JsonSearchMetrics.unusedRows.inc(notTaken);
            }
            // no thread puts it back, as it has no read to begin
            synchronized (RowReads.this)
            {
                if (isWaiting)
                    waiting.remove(this);
                isWaiting = false;
            }
        }
    }
}
