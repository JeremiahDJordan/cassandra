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
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.SimpleCachedBufferPool;
import org.apache.cassandra.utils.SyncUtil;
import org.mockito.MockedStatic;
import org.mockito.internal.creation.MockSettingsImpl;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.when;

public class UncompressedSegmentTest
{
    private static final int SEGMENT_SIZE = 128;
    private static final int MAX_WRITE = 10;

    private final AtomicLong size = new AtomicLong();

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
    public void testShortHeaderWrite() throws IOException
    {
        ShortWriteChannel channel = new ShortWriteChannel(SEGMENT_SIZE, MAX_WRITE);
        UncompressedSegment seg = segment(channel.channel);

        seg.writeLogHeader();

        int headerSize = seg.buffer.position();
        assertThat(headerSize).isGreaterThan(MAX_WRITE);
        assertThat(Arrays.copyOf(channel.file, headerSize)).isEqualTo(Arrays.copyOf(seg.buffer.array(), headerSize));
        assertThat(size.get()).isEqualTo(headerSize);
    }

    @Test
    public void testRetryAfterFailedShortWrite() throws IOException
    {
        // the disk is full after the first write, which wrote part of the section
        ShortWriteChannel channel = new ShortWriteChannel(SEGMENT_SIZE, MAX_WRITE, 2);
        UncompressedSegment seg = segment(channel.channel);
        for (int i = 0; i < SEGMENT_SIZE; i++)
            seg.buffer.put(i, (byte) i);

        assertThatThrownBy(() -> seg.write(0, SEGMENT_SIZE)).hasRootCauseMessage("No space left on device");
        assertThat(size.get()).isZero();
        seg.write(0, SEGMENT_SIZE);

        assertThat(channel.file).isEqualTo(seg.buffer.array());
        assertThat(size.get()).isEqualTo(SEGMENT_SIZE);
        assertThat(seg.onDiskSize()).isEqualTo(SEGMENT_SIZE);
    }

    @Test
    public void testShortWrites() throws IOException
    {
        ShortWriteChannel channel = new ShortWriteChannel(SEGMENT_SIZE, MAX_WRITE);
        UncompressedSegment seg = segment(channel.channel);
        for (int i = 0; i < SEGMENT_SIZE; i++)
            seg.buffer.put(i, (byte) i);

        seg.write(0, SEGMENT_SIZE);

        assertThat(channel.file).isEqualTo(seg.buffer.array());
        assertThat(size.get()).isEqualTo(SEGMENT_SIZE);
        assertThat(seg.onDiskSize()).isEqualTo(SEGMENT_SIZE);
    }

    @Test
    public void testOnlyFlushSyncs() throws IOException
    {
        ShortWriteChannel channel = new ShortWriteChannel(SEGMENT_SIZE, SEGMENT_SIZE);
        UncompressedSegment seg = segment(channel.channel);

        try (MockedStatic<SyncUtil> syncUtil = mockStatic(SyncUtil.class))
        {
            seg.write(0, SEGMENT_SIZE);
            syncUtil.verifyNoInteractions();

            seg.flush(0, SEGMENT_SIZE);
            syncUtil.verify(() -> SyncUtil.force(channel.channel, true));
        }
    }

    private UncompressedSegment segment(FileChannel channel)
    {
        SimpleCachedBufferPool bufferPool = mock(SimpleCachedBufferPool.class);
        AbstractCommitLogSegmentManager manager = mock(AbstractCommitLogSegmentManager.class,
                                                       new MockSettingsImpl<>().useConstructor(CommitLog.instance, DatabaseDescriptor.getCommitLogLocation()));
        doReturn(bufferPool).when(manager).getBufferPool();
        doCallRealMethod().when(manager).getConfiguration();
        when(bufferPool.createBuffer()).thenReturn(ByteBuffer.allocate(SEGMENT_SIZE));
        doAnswer(invocation -> size.addAndGet(invocation.getArgument(0, Long.class))).when(manager).addSize(anyLong());
        doReturn(currentTimeMillis()).when(manager).getNextId();

        return new UncompressedSegment(manager, path -> channel);
    }
}
