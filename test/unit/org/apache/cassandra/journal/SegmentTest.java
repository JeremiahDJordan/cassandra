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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.config.AccordConfig;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.apache.cassandra.harry.checker.TestHelper.withRandom;
import static org.apache.cassandra.journal.Params.RecoverableCrcFailurePolicy.FAIL;
import static org.apache.cassandra.journal.Params.RecoverableCrcFailurePolicy.IGNORE_ALL_ZERO_RECORDS;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class SegmentTest
{
    @Test
    public void testWriteReadActiveSegment() throws IOException
    {
        TimeUUID id1 = nextTimeUUID();
        TimeUUID id2 = nextTimeUUID();
        TimeUUID id3 = nextTimeUUID();
        TimeUUID id4 = nextTimeUUID();

        ByteBuffer record1 = ByteBufferUtil.bytes("sample record 1");
        ByteBuffer record2 = ByteBufferUtil.bytes("sample record 2");
        ByteBuffer record3 = ByteBufferUtil.bytes("sample record 3");
        ByteBuffer record4 = ByteBufferUtil.bytes("sample record 4");

        File directory = new File(Files.createTempDirectory(null));
        directory.deleteRecursiveOnExit();

        Descriptor descriptor = Descriptor.create(directory, System.currentTimeMillis(), 1);

        ActiveSegment<TimeUUID, ByteBuffer> segment = ActiveSegment.create(descriptor, params(), TimeUUIDKeySupport.INSTANCE);

        segment.allocate(record1.remaining()).write(id1, record1);
        segment.allocate(record2.remaining()).write(id2, record2);
        segment.allocate(record3.remaining()).write(id3, record3);
        segment.allocate(record4.remaining()).write(id4, record4);

        // read all 4 entries by id and compare with originals
        EntrySerializer.EntryHolder<TimeUUID> holder = new EntrySerializer.EntryHolder<>();

        segment.readLast(id1, holder);
        assertEquals(id1, holder.key);
        assertEquals(record1, holder.value);

        segment.readLast(id2, holder);
        assertEquals(id2, holder.key);
        assertEquals(record2, holder.value);

        segment.readLast(id3, holder);
        assertEquals(id3, holder.key);
        assertEquals(record3, holder.value);

        segment.readLast(id4, holder);
        assertEquals(id4, holder.key);
        assertEquals(record4, holder.value);
    }

    @Test
    public void testReadClosedSegmentByID() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();

        TimeUUID id1 = nextTimeUUID();
        TimeUUID id2 = nextTimeUUID();
        TimeUUID id3 = nextTimeUUID();
        TimeUUID id4 = nextTimeUUID();

        ByteBuffer record1 = ByteBufferUtil.bytes("sample record 1");
        ByteBuffer record2 = ByteBufferUtil.bytes("sample record 2");
        ByteBuffer record3 = ByteBufferUtil.bytes("sample record 3");
        ByteBuffer record4 = ByteBufferUtil.bytes("sample record 4");

        File directory = new File(Files.createTempDirectory(null));
        directory.deleteRecursiveOnExit();

        Descriptor descriptor = Descriptor.create(directory, System.currentTimeMillis(), 1);

        ActiveSegment<TimeUUID, ByteBuffer> activeSegment = ActiveSegment.create(descriptor, params(), TimeUUIDKeySupport.INSTANCE);

        activeSegment.allocate(record1.remaining()).write(id1, record1);
        activeSegment.allocate(record2.remaining()).write(id2, record2);
        activeSegment.allocate(record3.remaining()).write(id3, record3);
        activeSegment.allocate(record4.remaining()).write(id4, record4);

        activeSegment.close(null);

        StaticSegment<TimeUUID, ByteBuffer> staticSegment = StaticSegment.open(descriptor, TimeUUIDKeySupport.INSTANCE, FAIL);

        // read all 4 entries by id and compare with originals
        EntrySerializer.EntryHolder<TimeUUID> holder = new EntrySerializer.EntryHolder<>();

        staticSegment.readLast(id1, holder);
        assertEquals(id1, holder.key);
        assertEquals(record1, holder.value);

        staticSegment.readLast(id2, holder);
        assertEquals(id2, holder.key);
        assertEquals(record2, holder.value);

        staticSegment.readLast(id3, holder);
        assertEquals(id3, holder.key);
        assertEquals(record3, holder.value);

        staticSegment.readLast(id4, holder);
        assertEquals(id4, holder.key);
        assertEquals(record4, holder.value);
    }

    @Test
    public void testReadClosedSegmentSequentially() throws IOException
    {
        TimeUUID id1 = nextTimeUUID();
        TimeUUID id2 = nextTimeUUID();
        TimeUUID id3 = nextTimeUUID();
        TimeUUID id4 = nextTimeUUID();

        ByteBuffer record1 = ByteBufferUtil.bytes("sample record 1");
        ByteBuffer record2 = ByteBufferUtil.bytes("sample record 2");
        ByteBuffer record3 = ByteBufferUtil.bytes("sample record 3");
        ByteBuffer record4 = ByteBufferUtil.bytes("sample record 4");

        File directory = new File(Files.createTempDirectory(null));
        directory.deleteRecursiveOnExit();

        Descriptor descriptor = Descriptor.create(directory, System.currentTimeMillis(), 1);

        ActiveSegment<TimeUUID, ByteBuffer> activeSegment = ActiveSegment.create(descriptor, params(), TimeUUIDKeySupport.INSTANCE);

        activeSegment.allocate(record1.remaining()).write(id1, record1);
        activeSegment.allocate(record2.remaining()).write(id2, record2);
        activeSegment.allocate(record3.remaining()).write(id3, record3);
        activeSegment.allocate(record4.remaining()).write(id4, record4);

        Segment.Tidier tidier = (Segment.Tidier)activeSegment.selfRef().tidier();
        tidier.executor = ImmediateExecutor.INSTANCE;
        OpOrder opOrder = new OpOrder();
        tidier.await = opOrder.newBarrier();
        tidier.await.issue();
        activeSegment.close(null);

        StaticSegment.SequentialReader<TimeUUID> reader = StaticSegment.sequentialReader(descriptor, TimeUUIDKeySupport.INSTANCE, activeSegment.metadata.fsyncLimit(), FAIL);

        // read all 4 entries sequentially and compare with originals
        assertTrue(reader.advance());
        assertEquals(id1, reader.key());
        assertEquals(record1, reader.record());

        assertTrue(reader.advance());
        assertEquals(id2, reader.key());
        assertEquals(record2, reader.record());

        assertTrue(reader.advance());
        assertEquals(id3, reader.key());
        assertEquals(record3, reader.record());

        assertTrue(reader.advance());
        assertEquals(id4, reader.key());
        assertEquals(record4, reader.record());

        assertFalse(reader.advance());
    }

    @Test
    public void testUnfinishedRecordsOfKilledProcess() throws IOException
    {
        TimeUUID id1 = nextTimeUUID();
        TimeUUID id2 = nextTimeUUID();
        TimeUUID id3 = nextTimeUUID();
        TimeUUID id4 = nextTimeUUID();

        ByteBuffer record = ByteBufferUtil.bytes("sample record");

        File directory = new File(Files.createTempDirectory(null));
        directory.deleteRecursiveOnExit();

        Descriptor descriptor = Descriptor.create(directory, System.currentTimeMillis(), 1);

        // it isn't closed, so it has neither an index nor metadata
        ActiveSegment<TimeUUID, ByteBuffer> activeSegment = ActiveSegment.create(descriptor, params(), TimeUUIDKeySupport.INSTANCE);

        activeSegment.allocate(record.remaining()).write(id1, record);
        activeSegment.allocate(record.remaining()).consumeBufferUnsafe(buffer -> writeAndDamage(buffer, id2, record, damaged -> {
            damaged.putInt(headerCrcPosition(damaged), 0);
            damaged.putInt(recordCrcPosition(damaged), 0);
        }));
        activeSegment.allocate(record.remaining()).write(id3, record);
        activeSegment.allocate(record.remaining()).consumeBufferUnsafe(buffer -> writeAndDamage(buffer, id4, record, damaged -> damaged.putInt(recordCrcPosition(damaged), 0)));

        assertThatThrownBy(() -> StaticSegment.open(descriptor, TimeUUIDKeySupport.INSTANCE, FAIL)).isInstanceOf(JournalReadError.class);
        assertThatThrownBy(() -> StaticSegment.open(descriptor, TimeUUIDKeySupport.INSTANCE, IGNORE_ALL_ZERO_RECORDS)).isInstanceOf(JournalReadError.class);

        StaticSegment.open(descriptor, TimeUUIDKeySupport.INSTANCE, new AccordConfig.JournalConfig().crcFailureOnRebuildPolicy());
        // the index and the metadata are there now
        StaticSegment<TimeUUID, ByteBuffer> staticSegment = StaticSegment.open(descriptor, TimeUUIDKeySupport.INSTANCE, FAIL);

        for (TimeUUID id : new TimeUUID[]{ id1, id3 })
        {
            EntrySerializer.EntryHolder<TimeUUID> holder = new EntrySerializer.EntryHolder<>();
            staticSegment.readLast(id, holder);
            assertEquals(id, holder.key);
            assertEquals(record, holder.value);
        }

        assertFalse(staticSegment.readLast(id2, new EntrySerializer.EntryHolder<>()));
        assertFalse(staticSegment.readLast(id4, new EntrySerializer.EntryHolder<>()));

        List<TimeUUID> ids = new ArrayList<>();
        staticSegment.forEachRecord((segment, position, key, buffer, version) -> ids.add(key));
        assertEquals(List.of(id1, id3), ids);
    }

    @Test
    public void testRecordBehindEndOfFile() throws IOException
    {
        File directory = new File(Files.createTempDirectory(null));
        directory.deleteRecursiveOnExit();

        Descriptor descriptor = Descriptor.create(directory, System.currentTimeMillis(), 1);
        ActiveSegment<TimeUUID, ByteBuffer> activeSegment = ActiveSegment.create(descriptor, params(), TimeUUIDKeySupport.INSTANCE);

        ByteBuffer record = ByteBufferUtil.bytes("sample record");
        activeSegment.allocate(record.remaining()).write(nextTimeUUID(), record);
        activeSegment.allocate(record.remaining()).consumeBufferUnsafe(buffer -> buffer.putInt(buffer.position(), Integer.MAX_VALUE));

        for (Params.RecoverableCrcFailurePolicy policy : Params.RecoverableCrcFailurePolicy.values())
            assertThatThrownBy(() -> StaticSegment.open(descriptor, TimeUUIDKeySupport.INSTANCE, policy)).isInstanceOf(JournalReadError.class);
    }

    @Test
    public void testDamagedCrc() throws IOException
    {
        File directory = new File(Files.createTempDirectory(null));
        directory.deleteRecursiveOnExit();

        Descriptor descriptor = Descriptor.create(directory, System.currentTimeMillis(), 1);
        ActiveSegment<TimeUUID, ByteBuffer> activeSegment = ActiveSegment.create(descriptor, params(), TimeUUIDKeySupport.INSTANCE);

        ByteBuffer record = ByteBufferUtil.bytes("sample record");
        activeSegment.allocate(record.remaining()).consumeBufferUnsafe(buffer -> writeAndDamage(buffer, nextTimeUUID(), record, damaged -> damaged.putInt(recordCrcPosition(damaged), 1)));

        assertThatThrownBy(() -> StaticSegment.open(descriptor, TimeUUIDKeySupport.INSTANCE, new AccordConfig.JournalConfig().crcFailureOnRebuildPolicy()))
            .isInstanceOf(JournalReadError.class);
    }

    @Test
    public void testEmptyFileOfKilledProcess() throws IOException
    {
        File directory = new File(Files.createTempDirectory(null));
        directory.deleteRecursiveOnExit();

        Descriptor descriptor = Descriptor.create(directory, System.currentTimeMillis(), 1);
        assertTrue(descriptor.fileFor(Component.DATA).createFileIfNotExists());

        // the second time with the index and the metadata of the first
        for (int i = 0; i < 2; i++)
        {
            StaticSegment<TimeUUID, ByteBuffer> segment = StaticSegment.open(descriptor, TimeUUIDKeySupport.INSTANCE, FAIL);
            assertFalse(segment.readLast(nextTimeUUID(), new EntrySerializer.EntryHolder<>()));
        }
    }

    private static void writeAndDamage(ByteBuffer buffer, TimeUUID id, ByteBuffer record, Consumer<ByteBuffer> damage)
    {
        ByteBuffer damaged = buffer.duplicate();
        try
        {
            EntrySerializer.write(id, record, TimeUUIDKeySupport.INSTANCE, buffer, params().userVersion());
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        damage.accept(damaged);
    }

    private static int headerCrcPosition(ByteBuffer buffer)
    {
        return buffer.position() + EntrySerializer.headerSize(TimeUUIDKeySupport.INSTANCE, params().userVersion()) - Integer.BYTES;
    }

    private static int recordCrcPosition(ByteBuffer buffer)
    {
        return buffer.limit() - Integer.BYTES;
    }

    @Test
    public void testAllZeroBytes()
    {
        for (int size = 1; size < 200; size++)
        {
            ByteBuffer buffer = ByteBuffer.allocate(size);
            withRandom(rng -> {
                buffer.put(rng.nextInt(buffer.limit()), (byte) 0xff);
                Assert.assertFalse(StaticSegment.areAllBytesZero(buffer, 0, buffer.limit()));
            });
        }
    }

    private static Params params()
    {
        return TestParams.INSTANCE;
    }
}
