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
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.SimpleCachedBufferPool;
import org.apache.cassandra.security.EncryptionContext;
import org.apache.cassandra.security.EncryptionContextGenerator;
import org.mockito.internal.creation.MockSettingsImpl;

import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Compressed and encrypted segments write a whole section through a channel that writes only part of a buffer at a
 * time, and write it again after a failed write.
 */
@RunWith(Parameterized.class)
public class FileDirectSegmentTest
{
    private static final int SEGMENT_SIZE = 128;
    private static final int FILE_SIZE = 4 * SEGMENT_SIZE;

    @Parameterized.Parameter
    public boolean encrypted;

    /** The most a write of the short-write channel writes. */
    @Parameterized.Parameter(1)
    public int maxWrite;

    /** The most a write writes in the retry test. */
    @Parameterized.Parameter(2)
    public int retryMaxWrite;

    /** The write that fails in the retry test. */
    @Parameterized.Parameter(3)
    public int failedWrite;

    @Parameterized.Parameters(name = "encrypted={0}")
    public static Collection<Object[]> parameters()
    {
        // an encrypted section is written as each block's header and data, then the section header: its retry case
        // fails the section header write
        return List.of(new Object[]{ false, 10, 10, 2 },
                       new Object[]{ true, 7, FILE_SIZE, 3 });
    }

    private final AtomicLong size = new AtomicLong();
    private final long id = currentTimeMillis();
    private EncryptionContext encryptionContext;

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

        ShortWriteChannel channel = new ShortWriteChannel(FILE_SIZE, maxWrite);
        FileDirectSegment seg = segment(channel.channel);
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

        ShortWriteChannel channel = new ShortWriteChannel(FILE_SIZE, retryMaxWrite, failedWrite);
        FileDirectSegment seg = segment(channel.channel);

        assertThatExceptionOfType(FSWriteError.class).isThrownBy(() -> seg.write(0, SEGMENT_SIZE));
        assertThat(size.get()).isZero();
        assertThat(seg.onDiskSize()).isZero();

        seg.write(0, SEGMENT_SIZE);

        assertThat(channel.file).isEqualTo(expected.file);
        assertThat(size.get()).isEqualTo(sectionSize);
        assertThat(seg.onDiskSize()).isEqualTo(sectionSize);
    }

    private FileDirectSegment segment(FileChannel channel) throws IOException
    {
        SimpleCachedBufferPool bufferPool = mock(SimpleCachedBufferPool.class);
        AbstractCommitLogSegmentManager manager = mock(AbstractCommitLogSegmentManager.class,
                                                       new MockSettingsImpl<>().useConstructor(CommitLog.instance, DatabaseDescriptor.getCommitLogLocation()));
        doReturn(bufferPool).when(manager).getBufferPool();
        doReturn(encrypted ? new CommitLog.Configuration(null, encryptionContext(), Config.DiskAccessMode.legacy)
                           : new CommitLog.Configuration(new ParameterizedClass(LZ4Compressor.class.getName(), Collections.emptyMap()), null, Config.DiskAccessMode.legacy))
        .when(manager).getConfiguration();
        when(bufferPool.createBuffer()).thenReturn(ByteBuffer.allocate(SEGMENT_SIZE));
        when(bufferPool.getThreadLocalReusableBuffer(anyInt())).thenAnswer(invocation -> ByteBuffer.allocate(invocation.getArgument(0)));
        doAnswer(invocation -> size.addAndGet(invocation.getArgument(0, Long.class))).when(manager).addSize(anyLong());
        doReturn(id).when(manager).getNextId();

        FileDirectSegment seg = encrypted ? new EncryptedSegment(manager, path -> channel) : new CompressedSegment(manager, path -> channel);
        for (int i = 0; i < SEGMENT_SIZE; i++)
            seg.buffer.put(i, (byte) i);
        return seg;
    }

    private EncryptionContext encryptionContext() throws IOException
    {
        if (encryptionContext == null)
        {
            // one cipher, and so one IV, for every segment, so that their files can be compared
            encryptionContext = spy(EncryptionContextGenerator.createContext(true));
            doReturn(encryptionContext.getEncryptor()).when(encryptionContext).getEncryptor();
        }
        return encryptionContext;
    }
}
