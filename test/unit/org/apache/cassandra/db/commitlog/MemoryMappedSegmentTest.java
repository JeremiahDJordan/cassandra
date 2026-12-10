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
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.mockito.Mockito;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

public class MemoryMappedSegmentTest
{
    @BeforeClass
    public static void beforeClass() throws Exception
    {
        SchemaLoader.prepareServer();
    }

    @Test
    public void shouldNotSkipFileAdviseToFreeSystemCache()
    {
        //given
        MemoryMappedSegment.skipFileAdviseToFreePageCache = false;
        MemoryMappedSegment memoryMappedSegment = memoryMappedSegment();
        memoryMappedSegment.lastSyncedOffset = 512;

        //when: flushes after a sync marker moved to 1024 since the last flush, without and with a new section
        memoryMappedSegment.flush(1024, 1024);
        memoryMappedSegment.flush(1024, 2048);

        //then: the whole range synced since the last flush
        verify(memoryMappedSegment)
                .adviceOnFileToFreePageCache(eq(memoryMappedSegment.fd), eq(512), eq(1024), eq(memoryMappedSegment.logFile));
        verify(memoryMappedSegment)
                .adviceOnFileToFreePageCache(eq(memoryMappedSegment.fd), eq(512), eq(2048), eq(memoryMappedSegment.logFile));
    }

    @Test
    public void shouldSkipFileAdviseToFreeSystemCache()
    {
        //given
        MemoryMappedSegment.skipFileAdviseToFreePageCache = true;
        MemoryMappedSegment memoryMappedSegment = memoryMappedSegment();

        //when
        memoryMappedSegment.flush(0, 1024);

        //then
        verify(memoryMappedSegment, never())
                .adviceOnFileToFreePageCache(anyInt(), anyInt(), anyInt(), any(File.class));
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

    private MemoryMappedSegment memoryMappedSegment()
    {
        return Mockito.spy(new MemoryMappedSegment.MemoryMappedSegmentBuilder(CommitLog.instance.getSegmentManager()).build());
    }
}
