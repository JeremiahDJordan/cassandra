/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.journal;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.util.concurrent.Uninterruptibles;

import org.assertj.core.api.Assertions;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.Util;
import org.apache.cassandra.concurrent.ExecutorFactory;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.JVMKiller;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.KillerForTests;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class JournalTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        ServerTestUtils.prepareServer();
    }

    @Test
    public void testSimpleReadWrite() throws IOException
    {
        File directory = new File(Files.createTempDirectory("JournalTest"));
        directory.deleteRecursiveOnExit();

        Journal<TimeUUID, Long> journal =
            new Journal<>("TestJournal", directory, TestParams.INSTANCE, TimeUUIDKeySupport.INSTANCE, LongSerializer.INSTANCE, SegmentCompactor.noop(), new OpOrder());

        journal.start(0L);

        TimeUUID id1 = nextTimeUUID();
        TimeUUID id2 = nextTimeUUID();
        TimeUUID id3 = nextTimeUUID();
        TimeUUID id4 = nextTimeUUID();

        journal.blockingWrite(id1, 1L);
        journal.blockingWrite(id2, 2L);
        journal.blockingWrite(id3, 3L);
        journal.blockingWrite(id4, 4L);

        assertEquals(1L, (long) journal.readLast(id1));
        assertEquals(2L, (long) journal.readLast(id2));
        assertEquals(3L, (long) journal.readLast(id3));
        assertEquals(4L, (long) journal.readLast(id4));

        journal.stop();

        journal = new Journal<>("TestJournal", directory, TestParams.INSTANCE, TimeUUIDKeySupport.INSTANCE, LongSerializer.INSTANCE, SegmentCompactor.noop(), new OpOrder());
        journal.start(0L);

        assertEquals(1L, (long) journal.readLast(id1));
        assertEquals(2L, (long) journal.readLast(id2));
        assertEquals(3L, (long) journal.readLast(id3));
        assertEquals(4L, (long) journal.readLast(id4));

        journal.stop();
    }

    @Test
    public void testFsyncCoversEarlierWrites() throws IOException
    {
        testFsyncCoversEarlierWrites(Params.FlushMode.GROUP);
        testFsyncCoversEarlierWrites(Params.FlushMode.PERIODIC);
    }

    private static void testFsyncCoversEarlierWrites(Params.FlushMode flushMode) throws IOException
    {
        Journal<TimeUUID, Long> journal = startJournal(new TestParams()
        {
            @Override
            public FlushMode flushMode()
            {
                return flushMode;
            }
        });

        for (long i = 0; i < 10; i++)
        {
            RecordPointer pointer = journal.asyncWrite(nextTimeUUID(), i);
            journal.fsync();
            assertTrue(journal.currentActiveSegment().fsyncedTo() > pointer.position);
        }

        journal.stop();
    }

    @Test
    public void testRecordIsNotDurableBeforeSync() throws IOException
    {
        Journal<TimeUUID, Long> journal = startJournalWithoutPeriodicSync(Params.FailurePolicy.STOP);
        try
        {
            RecordPointer first = journal.asyncWrite(nextTimeUUID(), 1L);
            journal.fsync();
            Util.spinAssertEquals(true, () -> journal.flusher.isDurable(first), 10);

            AtomicBoolean durable = new AtomicBoolean();
            RecordPointer pointer = journal.asyncWrite(nextTimeUUID(), 2L);
            journal.onDurable(pointer, () -> durable.set(true));
            assertFalse(durable.get());

            journal.fsync();
            Util.spinAssertEquals(true, durable::get, 10);
        }
        finally
        {
            journal.stop();
        }
    }

    @Test(timeout = 60_000)
    public void testOnDurableDuringSync() throws Exception
    {
        Journal<TimeUUID, Long> journal = startJournalWithoutPeriodicSync(Params.FailurePolicy.STOP);
        try
        {
            journal.asyncWrite(nextTimeUUID(), 1L);
            RecordPointer pointer = journal.asyncWrite(nextTimeUUID(), 2L);
            CountDownLatch synced = new CountDownLatch(1);
            journal.onDurable(pointer, synced::countDown);

            AtomicBoolean checked = new AtomicBoolean();
            CountDownLatch durable = new CountDownLatch(1);
            journal.onDurable(new RecordPointer(pointer)
            {
                @Override
                public int compareTo(RecordPointer that)
                {
                    // the sync ends between the first check and the submission of the callback
                    if (checked.compareAndSet(false, true))
                    {
                        journal.fsync();
                        Uninterruptibles.awaitUninterruptibly(synced);
                        return 1;
                    }
                    return super.compareTo(that);
                }
            }, durable::countDown);
            assertTrue(durable.await(10, SECONDS));
        }
        finally
        {
            journal.stop();
        }
    }

    @Test
    public void testSyncRunsAllCallbacks() throws IOException
    {
        Journal<TimeUUID, Long> journal = startJournalWithoutPeriodicSync(Params.FailurePolicy.STOP);
        try
        {
            AtomicInteger callbacks = new AtomicInteger();
            for (long i = 0; i < 5000; i++)
                journal.onDurable(journal.asyncWrite(nextTimeUUID(), i), callbacks::incrementAndGet);
            journal.fsync();
            Util.spinAssertEquals(5000, callbacks::get, 10);
        }
        finally
        {
            journal.stop();
        }
    }

    @Test
    public void testCallbackThatFails() throws IOException
    {
        Journal<TimeUUID, Long> journal = startJournalWithoutPeriodicSync(Params.FailurePolicy.ALLOW_UNSAFE_STARTUP);
        try
        {
            AtomicInteger before = new AtomicInteger();
            AtomicInteger after = new AtomicInteger();
            journal.asyncWrite(nextTimeUUID(), 1L);
            RecordPointer pointer = journal.asyncWrite(nextTimeUUID(), 2L);
            journal.onDurable(pointer, before::incrementAndGet);
            journal.onDurable(pointer, () -> { throw new IllegalStateException("The callback fails"); });
            journal.onDurable(pointer, after::incrementAndGet);
            journal.fsync();
            Util.spinAssertEquals(1, after::get, 10);

            CountDownLatch nextSync = new CountDownLatch(1);
            journal.onDurable(journal.asyncWrite(nextTimeUUID(), 3L), nextSync::countDown);
            journal.fsync();
            assertTrue(Uninterruptibles.awaitUninterruptibly(nextSync, 10, SECONDS));
            assertEquals(1, before.get());
            assertEquals(1, after.get());
        }
        finally
        {
            journal.stop();
        }
    }

    @Test(timeout = 60_000)
    public void testFsyncFailsIfFlusherHasTerminated() throws Exception
    {
        testFsyncFailsIfFlusherHasTerminated(Params.FlushMode.GROUP, "disk-flusher");
        testFsyncFailsIfFlusherHasTerminated(Params.FlushMode.PERIODIC, "fsync");
    }

    private static void testFsyncFailsIfFlusherHasTerminated(Params.FlushMode flushMode, String failingThread) throws Exception
    {
        AtomicBoolean fail = new AtomicBoolean();
        Journal<TimeUUID, Long> journal = startJournal(new TestParams()
        {
            @Override
            public FlushMode flushMode()
            {
                return flushMode;
            }

            @Override
            public FailurePolicy failurePolicy()
            {
                return FailurePolicy.STOP_JOURNAL;
            }

            @Override
            public long flushPeriod(TimeUnit units)
            {
                if (fail.get() && Thread.currentThread().getName().contains(failingThread))
                    throw new IllegalStateException("The flusher fails");
                return super.flushPeriod(units);
            }
        });

        JVMKiller killer = JVMStabilityInspector.replaceKiller(new KillerForTests());
        try
        {
            fail.set(true);
            Assertions.assertThatThrownBy(() -> {
                // the first one can still be done before the flusher fails
                for (long i = 0; i < 10; i++)
                {
                    journal.asyncWrite(nextTimeUUID(), i);
                    journal.fsync();
                }
            }).hasMessageContaining("its flusher has terminated after an error");
            // with PERIODIC, the thread that flushes waits for the one that syncs after periodicBlockPeriod
            Uninterruptibles.sleepUninterruptibly(4, SECONDS);
            Assertions.assertThatThrownBy(journal::stop).hasMessageContaining("its flusher has terminated after an error");
            journal.awaitTerminationUntil(nanoTime() + SECONDS.toNanos(30));
        }
        finally
        {
            JVMStabilityInspector.replaceKiller(killer);
        }
    }

    @Test(timeout = 60_000)
    public void testFlusherRunsBeforeStartHasFinished() throws Exception
    {
        ExecutorFactory factory = executorFactory();
        KillerForTests killerForTests = new KillerForTests();
        JVMKiller killer = JVMStabilityInspector.replaceKiller(killerForTests);
        try
        {
            ExecutorFactory.Global.unsafeSet((ExecutorFactory) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{ ExecutorFactory.class }, (proxy, method, args) -> {
                Object executor = method.invoke(factory, args);
                // its thread already runs
                if (method.getName().equals("infiniteLoop") && args[0].toString().contains("disk-flusher"))
                    Uninterruptibles.sleepUninterruptibly(1, SECONDS);
                return executor;
            }));
            Journal<TimeUUID, Long> journal = startJournal(new TestParams()
            {
                @Override
                public FlushMode flushMode()
                {
                    return FlushMode.PERIODIC;
                }
            });
            journal.stop();
            journal.awaitTerminationUntil(nanoTime() + SECONDS.toNanos(30));
            assertFalse(killerForTests.wasKilled());
        }
        finally
        {
            ExecutorFactory.Global.unsafeSet(factory);
            JVMStabilityInspector.replaceKiller(killer);
        }
    }

    @Test(timeout = 60_000)
    public void testStopAfterFailureToCloseSegment() throws Exception
    {
        Journal<TimeUUID, Long> journal = startJournal(new TestParams()
        {
            @Override
            public int segmentSize()
            {
                return 1 << 16;
            }
        }, new TimeUUIDKeySupport()
        {
            @Override
            public void serialize(TimeUUID key, DataOutputPlus out, int userVersion) throws IOException
            {
                if (Thread.currentThread().getName().contains("closer"))
                    throw new IOException("The index can't be written");
                super.serialize(key, out, userVersion);
            }
        });

        ActiveSegment<TimeUUID, Long> first = journal.currentActiveSegment();
        for (long i = 0; journal.currentActiveSegment() == first; i++)
            journal.asyncWrite(nextTimeUUID(), i);

        Assertions.assertThatThrownBy(journal::stop).hasMessageContaining("a segment could not be closed");
        journal.awaitTerminationUntil(nanoTime() + SECONDS.toNanos(30));
    }

    private static Journal<TimeUUID, Long> startJournalWithoutPeriodicSync(Params.FailurePolicy failurePolicy) throws IOException
    {
        Journal<TimeUUID, Long> journal = startJournal(new TestParams()
        {
            @Override
            public FailurePolicy failurePolicy()
            {
                return failurePolicy;
            }

            @Override
            public long flushPeriod(TimeUnit units)
            {
                return units.convert(1, TimeUnit.HOURS);
            }
        });
        // the flusher syncs once when it starts
        Util.spinAssertEquals(true, () -> journal.flusher.fsyncFinishedFor != 0, 10);
        return journal;
    }

    private static Journal<TimeUUID, Long> startJournal(TestParams params) throws IOException
    {
        return startJournal(params, TimeUUIDKeySupport.INSTANCE);
    }

    private static Journal<TimeUUID, Long> startJournal(TestParams params, TimeUUIDKeySupport keySupport) throws IOException
    {
        File directory = new File(Files.createTempDirectory("JournalTest"));
        directory.deleteRecursiveOnExit();
        Journal<TimeUUID, Long> journal =
            new Journal<>("TestJournal", directory, params, keySupport, LongSerializer.INSTANCE, SegmentCompactor.noop(), new OpOrder());
        journal.start(0L);
        return journal;
    }

    static class LongSerializer implements ValueSerializer<TimeUUID, Long>
    {
        static final LongSerializer INSTANCE = new LongSerializer();

        public int serializedSize(TimeUUID key, Long value, int userVersion)
        {
            return Long.BYTES;
        }

        public void serialize(TimeUUID key, Long value, DataOutputPlus out, int userVersion) throws IOException
        {
            out.writeLong(value);
        }

        public Long deserialize(TimeUUID key, DataInputPlus in, int userVersion) throws IOException
        {
            return in.readLong();
        }
    }
}
