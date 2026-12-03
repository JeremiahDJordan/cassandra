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
package org.apache.cassandra.db.commitlog;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.internal.creation.MockSettingsImpl;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.SimpleCachedBufferPool;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class CompressedSegmentTest
{
    private static final int SEGMENT_SIZE = 128;
    private static final int FILE_SIZE = 4 * SEGMENT_SIZE;
    private static final int MAX_WRITE = 10;

    private final AtomicLong size = new AtomicLong();
    private final long id = currentTimeMillis();

    @BeforeClass
    public static void beforeClass() throws IOException
    {
        File commitLogDir = new File(Files.createTempDirectory("commitLogDir"));
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.commitlog_directory = commitLogDir.toString();
            return config;
        });
    }

    @Test
    public void testShortWrites() throws IOException
    {
        ShortWriteChannel expected = new ShortWriteChannel(FILE_SIZE, FILE_SIZE);
        segment(expected.channel).write(0, SEGMENT_SIZE);
        long sectionSize = size.getAndSet(0);

        ShortWriteChannel channel = new ShortWriteChannel(FILE_SIZE, MAX_WRITE);
        CompressedSegment seg = segment(channel.channel);
        seg.write(0, SEGMENT_SIZE);

        assertThat(channel.file).isEqualTo(expected.file);
        assertThat(size.get()).isEqualTo(sectionSize);
        assertThat(seg.onDiskSize()).isEqualTo(sectionSize);
    }

    @Test
    public void testRetryAfterFailedShortWrite() throws IOException
    {
        ShortWriteChannel expected = new ShortWriteChannel(FILE_SIZE, FILE_SIZE);
        segment(expected.channel).write(0, SEGMENT_SIZE);
        long sectionSize = size.getAndSet(0);

        ShortWriteChannel channel = new ShortWriteChannel(FILE_SIZE, MAX_WRITE, 2);
        CompressedSegment seg = segment(channel.channel);

        assertThatExceptionOfType(FSWriteError.class).isThrownBy(() -> seg.write(0, SEGMENT_SIZE));
        assertThat(size.get()).isZero();
        assertThat(seg.onDiskSize()).isZero();

        seg.write(0, SEGMENT_SIZE);

        assertThat(channel.file).isEqualTo(expected.file);
        assertThat(size.get()).isEqualTo(sectionSize);
        assertThat(seg.onDiskSize()).isEqualTo(sectionSize);
    }

    private CompressedSegment segment(FileChannel channel)
    {
        SimpleCachedBufferPool bufferPool = mock(SimpleCachedBufferPool.class);
        AbstractCommitLogSegmentManager manager = mock(AbstractCommitLogSegmentManager.class,
                                                       new MockSettingsImpl<>().useConstructor(CommitLog.instance, DatabaseDescriptor.getCommitLogLocation()));
        doReturn(bufferPool).when(manager).getBufferPool();
        doReturn(new CommitLog.Configuration(new ParameterizedClass(LZ4Compressor.class.getName(), Collections.emptyMap()), null, Config.DiskAccessMode.legacy))
        .when(manager).getConfiguration();
        when(bufferPool.createBuffer()).thenReturn(ByteBuffer.allocate(SEGMENT_SIZE));
        when(bufferPool.getThreadLocalReusableBuffer(anyInt())).thenAnswer(invocation -> ByteBuffer.allocate(invocation.getArgument(0)));
        doAnswer(invocation -> size.addAndGet(invocation.getArgument(0, Long.class))).when(manager).addSize(anyLong());
        doReturn(id).when(manager).getNextId();

        CompressedSegment seg = new CompressedSegment(manager, path -> channel);
        for (int i = 0; i < SEGMENT_SIZE; i++)
            seg.buffer.put(i, (byte) i);
        return seg;
    }
}
