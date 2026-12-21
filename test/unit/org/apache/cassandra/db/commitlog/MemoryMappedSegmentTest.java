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

package org.apache.cassandra.db.commitlog;


import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RunWith(BMUnitRunner.class)
@BMRule(name = "record the page cache advice",
        targetClass = "org.apache.cassandra.utils.NativeLibrary",
        targetMethod = "trySkipCache(int, long, int, java.lang.String)",
        targetLocation = "AT ENTRY",
        action = "org.apache.cassandra.db.commitlog.MemoryMappedSegmentTest.advised($1, $2, $3)")
public class MemoryMappedSegmentTest
{
    private static final String KEYSPACE = "MemoryMappedSegmentTest";
    private static final String TABLE = "Standard1";
    private static final List<long[]> advice = new ArrayList<>();

    @BeforeClass
    public static void beforeClass() throws Exception
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE));
    }

    public static synchronized void advised(int fd, long offset, int length)
    {
        advice.add(new long[]{ fd, offset, length });
    }

    @Test
    public void shouldAdviseTheRangeEachFlushSynced()
    {
        MemoryMappedSegment.skipFileAdviseToFreePageCache = false;
        MemoryMappedSegment segment = segment();
        try
        {
            // a sync marker moves without a flush, then a flush finds nothing written after it
            int start = segment.lastSyncedOffset;
            int end = append(segment);
            segment.sync(false);
            segment.sync(true);
            assertThat(advice(segment)).containsExactly(new long[]{ start, end - start });

            // the same with a mutation written after the marker
            start = end;
            append(segment);
            segment.sync(false);
            end = append(segment);
            segment.sync(true);
            assertThat(advice(segment)).containsExactly(new long[]{ start, end - start });

            // nothing written since the last flush
            segment.sync(true);
            assertThat(advice(segment)).isEmpty();
        }
        finally
        {
            segment.discard(true);
        }
    }

    @Test
    public void shouldSkipFileAdviseToFreeSystemCache()
    {
        MemoryMappedSegment.skipFileAdviseToFreePageCache = true;
        MemoryMappedSegment segment = segment();
        try
        {
            append(segment);
            segment.sync(true);
            assertThat(advice(segment)).isEmpty();
        }
        finally
        {
            segment.discard(true);
        }
    }

    @Test
    public void shouldCloseAndDeleteFileWhenMappingFails()
    {
        //given
        AtomicReference<Path> path = new AtomicReference<>();
        AtomicReference<FileChannel> channel = new AtomicReference<>();

        //when
        assertThatThrownBy(() -> new MemoryMappedSegment(CommitLog.instance.getSegmentManager(), p -> {
            path.set(p);
            channel.set(new ShortWriteChannel(FileChannel.open(p, StandardOpenOption.WRITE, StandardOpenOption.READ, StandardOpenOption.CREATE))
            {
                @Override
                public MappedByteBuffer map(MapMode mode, long position, long size) throws IOException
                {
                    throw new IOException("Cannot allocate memory");
                }
            });
            return channel.get();
        })).isInstanceOf(FSWriteError.class);

        //then
        assertThat(channel.get().isOpen()).isFalse();
        assertThat(path.get()).doesNotExist();
    }

    private static MemoryMappedSegment segment()
    {
        MemoryMappedSegment segment = new MemoryMappedSegment.MemoryMappedSegmentBuilder(CommitLog.instance.getSegmentManager()).build();
        segment.writeLogHeader();
        // the file descriptor of an earlier segment may be reused
        advice(segment);
        return segment;
    }

    /** Appends a mutation to the segment, and returns where it ends. */
    private static int append(MemoryMappedSegment segment)
    {
        Mutation mutation = new RowUpdateBuilder(Schema.instance.getTableMetadata(KEYSPACE, TABLE), 0, "k")
                            .clustering("c").add("val", ByteBuffer.allocate(100)).build();
        CommitLogSegment.Allocation allocation = segment.allocate(mutation, 200);
        allocation.markWritten();
        return allocation.getCommitLogPosition().position;
    }

    /** Returns the offset and length of each advice given for the segment since the last call, and forgets them. */
    private static synchronized List<long[]> advice(MemoryMappedSegment segment)
    {
        List<long[]> ranges = new ArrayList<>();
        for (long[] range : advice)
        {
            if (range[0] == segment.fd)
                ranges.add(new long[]{ range[1], range[2] });
        }
        advice.clear();
        return ranges;
    }
}
