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
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

import com.google.common.collect.Iterators;

import net.openhft.chronicle.core.util.ThrowingFunction;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.security.EncryptionContextGenerator;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.FBUtilities.updateChecksumInt;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Segments written through a channel that writes only part of a buffer at a time, or that runs out of space until
 * the sync is retried, replay all their mutations and count the size of their file.
 */
public class UncompressedSegmentTest
{
    private static final String KEYSPACE = "UncompressedSegmentTest";
    private static final String TABLE = "Standard1";
    private static final int MUTATIONS = 3;
    // shorter than a section
    private static final int MAX_WRITE = 32;

    private static TableMetadata metadata;

    private ShortWriteChannel channel;
    private CommitLogSegment undiscarded;

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setCommitLogWriteDiskAccessMode(Config.DiskAccessMode.standard);
        DatabaseDescriptor.setCommitLogCompression(null);
        DatabaseDescriptor.setEncryptionContext(EncryptionContextGenerator.createDisabledContext());
        // only the tests write to the commit log, so that its size changes only with their segments
        KeyspaceParams.DEFAULT_LOCAL_DURABLE_WRITES = false;
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE, 0, AsciiType.instance, BytesType.instance));
        metadata = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE).metadata();
    }

    @After
    public void after()
    {
        // the segment of a failed test, which a later commit log restart would replay
        if (undiscarded != null)
            undiscarded.logFile.delete();
    }

    CommitLogSegment segment(ThrowingFunction<Path, FileChannel, IOException> channelFactory)
    {
        return new UncompressedSegment(CommitLog.instance.getSegmentManager(), channelFactory);
    }

    @Test
    public void testShortWrites() throws IOException
    {
        long sizeBefore = commitLogSize();
        CommitLogSegment segment = segmentWithMutations(Integer.MAX_VALUE, MAX_WRITE);
        segment.sync(true);
        assertWritten(segment, sizeBefore);
    }

    @Test
    public void testShortHeaderWrite() throws IOException
    {
        long sizeBefore = commitLogSize();
        // shorter than the segment header
        CommitLogSegment segment = segmentWithMutations(5, 5);
        segment.sync(true);
        assertWritten(segment, sizeBefore);
    }

    @Test
    public void testRetryAfterFailedShortWrite() throws IOException
    {
        // the disk is full after each byte of the section in turn, until the whole section fits
        for (long space = 0; ; space++)
        {
            long sizeBefore = commitLogSize();
            CommitLogSegment segment = segmentWithMutations(Integer.MAX_VALUE, MAX_WRITE);
            channel.spaceLeft = space;
            boolean failed = false;
            try
            {
                segment.sync(true);
            }
            catch (FSWriteError e)
            {
                failed = true;
            }
            channel.spaceLeft = Long.MAX_VALUE;
            if (failed)
                segment.sync(true);
            assertWritten(segment, sizeBefore);
            if (!failed)
                return;
        }
    }

    private CommitLogSegment segmentWithMutations(int maxHeaderWrite, int maxWrite) throws IOException
    {
        CommitLogSegment segment = segment(path -> channel = new ShortWriteChannel(FileChannel.open(path, StandardOpenOption.WRITE, StandardOpenOption.READ, StandardOpenOption.CREATE)));
        undiscarded = segment;
        channel.maxWrite = maxHeaderWrite;
        segment.writeLogHeader();
        channel.maxWrite = maxWrite;
        for (int i = 0; i < MUTATIONS; i++)
            add(segment, new RowUpdateBuilder(metadata, 0, "k" + i).clustering("c").add("val", ByteBufferUtil.bytes("v" + i)).build());
        return segment;
    }

    /**
     * Writes the mutation to the segment as {@link CommitLog#add} does.
     */
    private static void add(CommitLogSegment segment, Mutation mutation) throws IOException
    {
        try (DataOutputBuffer dob = new DataOutputBuffer())
        {
            Mutation.serializer.serialize(mutation, dob, StorageCompatibilityMode.current().storageMessagingVersion());
            int size = dob.getLength();
            CommitLogSegment.Allocation alloc = segment.allocate(mutation, size + CommitLogSegment.ENTRY_OVERHEAD_SIZE);
            ByteBuffer buffer = alloc.getBuffer();
            CRC32 checksum = new CRC32();
            buffer.putInt(size);
            updateChecksumInt(checksum, size);
            buffer.putInt((int) checksum.getValue());
            buffer.put(dob.getData(), 0, size);
            checksum.update(dob.getData(), 0, size);
            buffer.putInt((int) checksum.getValue());
            alloc.markWritten();
        }
    }

    private static long commitLogSize()
    {
        // the commit log adds the header of the next segment it prepares to its size
        CommitLog.instance.getSegmentManager().awaitManagementTasksCompletion();
        return CommitLog.instance.getActiveOnDiskSize();
    }

    private void assertWritten(CommitLogSegment segment, long sizeBefore) throws IOException
    {
        CommitLogReaderTest.TestCLRHandler handler = new CommitLogReaderTest.TestCLRHandler(metadata);
        new CommitLogReader().readCommitLogSegment(handler, segment.logFile, false);
        List<String> replayed = new ArrayList<>();
        for (Mutation mutation : handler.seenMutations)
        {
            Row row = Iterators.getOnlyElement(mutation.getPartitionUpdate(metadata).rowIterator());
            replayed.add(ByteBufferUtil.string(mutation.key().getKey()) + '=' + ByteBufferUtil.string(row.getCell(metadata.getColumn(ByteBufferUtil.bytes("val"))).buffer()));
        }
        List<String> written = new ArrayList<>();
        for (int i = 0; i < MUTATIONS; i++)
            written.add("k" + i + "=v" + i);
        assertThat(replayed).isEqualTo(written);
        assertThat(CommitLog.instance.getActiveOnDiskSize() - sizeBefore).isEqualTo(segment.logFile.length());
        CommitLog.instance.getSegmentManager().discard(segment, true);
        undiscarded = null;
    }
}
