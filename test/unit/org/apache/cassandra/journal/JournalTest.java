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
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.assertj.core.api.Assertions;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.JVMKiller;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.KillerForTests;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertEquals;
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

    @Test(timeout = 60_000)
    public void testFsyncFailsIfFlusherHasTerminated() throws IOException
    {
        testFsyncFailsIfFlusherHasTerminated(Params.FlushMode.GROUP, "disk-flusher");
        testFsyncFailsIfFlusherHasTerminated(Params.FlushMode.PERIODIC, "fsync");
    }

    private static void testFsyncFailsIfFlusherHasTerminated(Params.FlushMode flushMode, String failingThread) throws IOException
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

            @Override
            public long periodicBlockPeriod(TimeUnit units)
            {
                return units.convert(1, TimeUnit.HOURS);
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
            Assertions.assertThatThrownBy(journal::stop).hasMessageContaining("its flusher has terminated after an error");
        }
        finally
        {
            JVMStabilityInspector.replaceKiller(killer);
            journal.flusher.shutdown();
            journal.releaser.shutdown();
            journal.closer.shutdown();
        }
    }

    private static Journal<TimeUUID, Long> startJournal(TestParams params) throws IOException
    {
        File directory = new File(Files.createTempDirectory("JournalTest"));
        directory.deleteRecursiveOnExit();
        Journal<TimeUUID, Long> journal =
            new Journal<>("TestJournal", directory, params, TimeUUIDKeySupport.INSTANCE, LongSerializer.INSTANCE, SegmentCompactor.noop(), new OpOrder());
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
