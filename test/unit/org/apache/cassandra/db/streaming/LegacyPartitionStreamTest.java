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

package org.apache.cassandra.db.streaming;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import com.google.common.collect.Iterables;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.CorruptFileException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamReaderTest;
import org.apache.cassandra.streaming.StreamingDataOutputPlusFixed;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class LegacyPartitionStreamTest extends CQLTester
{
    private static final long AFTER_2038 = 2208988800L;
    private static final int PROTOCOL = MessagingService.VERSION_DS_12;
    private InetAddressAndPort peer;
    private TableMetadata table;

    @Before
    public void setUpPeer() throws Exception
    {
        peer = InetAddressAndPort.getByName("127.0.0.2");
        createTable("CREATE TABLE %s (k int, c int, v int, m map<int, int>, PRIMARY KEY (k, c)) WITH compression = {'enabled': 'false'}");
        table = getCurrentColumnFamilyStore().metadata();
    }

    @After
    public void resetPeer()
    {
        MessagingService.instance().versions.reset(peer);
    }

    @Test
    public void testDeletionOutsideRequestedRange() throws Throwable
    {
        RowUpdateBuilder.deleteRowAt(table, FBUtilities.timestampMicros(), AFTER_2038, 1, 1).applyUnsafe();
        execute("INSERT INTO %s (k, c, v) VALUES (2, 1, 2)");
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        assertThat(Integer.toUnsignedLong((int) sstable.header.stats().minLocalDeletionTime)).isEqualTo(AFTER_2038);
        Token excluded = table.partitioner.getToken(ByteBufferUtil.bytes(1));
        Token included = table.partitioner.getToken(ByteBufferUtil.bytes(2));
        List<Range<Token>> ranges = Range.normalize(List.of(new Range<>(excluded, included)));
        CassandraOutgoingFile file = outgoing(sstable, ranges);
        try (StreamingDataOutputPlusFixed out = PartitionStreamWriterTest.output())
        {
            file.write(StreamReaderTest.setupStreamingSessionForTest(peer), out, PROTOCOL);
            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                CassandraStreamHeader header = CassandraStreamHeader.serializer.deserialize(in, PROTOCOL);
                assertThat(header.version.hasUIntDeletionTime()).isFalse();
                EncodingStats stats = header.serializationHeader.getEncodingStats();
                assertThat(stats.minLocalDeletionTime).isBetween(0L, (long) Cell.MAX_DELETION_TIME_2038_LEGACY_CAP);
                assertThat(stats.minTimestamp).isEqualTo(sstable.header.stats().minTimestamp);
            }
        }
        finally
        {
            file.finish();
        }
    }

    @Test
    public void testChecksumFailure() throws Throwable
    {
        checkReadFailure(false, CorruptFileException.class);
    }

    @Test
    public void testIteratorReadFailure() throws Throwable
    {
        checkReadFailure(true, IOException.class);
    }

    private void checkReadFailure(boolean validChecksum, Class<? extends Throwable> failure) throws Throwable
    {
        execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1)");
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        Path data = sstable.descriptor.fileFor(Components.DATA).toPath();
        byte[] bytes = Files.readAllBytes(data);
        if (validChecksum)
        {
            // Replace the end-of-partition flag with a row flag. The iterator will hit EOF inside the row.
            bytes[bytes.length - 1] = 0;
            Files.write(data, bytes, StandardOpenOption.WRITE);
        }
        try (FileChannel crc = FileChannel.open(sstable.descriptor.fileFor(Components.CRC).toPath(), StandardOpenOption.WRITE))
        {
            int checksum = (int) ChecksumType.CRC32.of(bytes, 0, bytes.length);
            crc.write(ByteBuffer.allocate(4).putInt(0, validChecksum ? checksum : ~checksum), 4);
        }
        Token min = table.partitioner.getMinimumToken();
        CassandraOutgoingFile file = outgoing(sstable, List.of(new Range<>(min, min)));
        try (StreamingDataOutputPlusFixed out = PartitionStreamWriterTest.output())
        {
            assertThatThrownBy(() -> file.write(StreamReaderTest.setupStreamingSessionForTest(peer), out, PROTOCOL))
            .isInstanceOf(failure);
            assertThat(out.buffer().remaining()).isZero();
        }
        finally
        {
            file.finish();
        }
    }

    @Test
    public void testPartitionDeletion() throws Throwable
    {
        long ts = FBUtilities.timestampMicros();
        new RowUpdateBuilder(table, DeletionTime.build(ts, AFTER_2038), AFTER_2038, ts, 1).build().applyUnsafe();
        checkRefused("deletion");
    }

    @Test
    public void testRowDeletion() throws Throwable
    {
        RowUpdateBuilder.deleteRowAt(table, FBUtilities.timestampMicros(), AFTER_2038, 1, 1).applyUnsafe();
        checkRefused("deletion");
    }

    @Test
    public void testRangeDeletion() throws Throwable
    {
        update().addRangeTombstone(1, 4).build().applyUnsafe();
        checkRefused("deletion");
    }

    @Test
    public void testCellDeletion() throws Throwable
    {
        update().clustering(1).delete("v").build().applyUnsafe();
        checkRefused("deletion");
    }

    @Test
    public void testComplexDeletion() throws Throwable
    {
        update().clustering(1).delete("m").build().applyUnsafe();
        checkRefused("deletion");
    }

    @Test
    public void testExpiration() throws Throwable
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            execute("INSERT INTO %s (k, c, v) VALUES (1, 1, 1) USING TTL 630720000");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
        checkRefused("expiration");
    }

    private RowUpdateBuilder update()
    {
        return new RowUpdateBuilder(table, AFTER_2038, FBUtilities.timestampMicros(), 1);
    }

    private void checkRefused(String reason) throws Throwable
    {
        flush();
        SSTableReader sstable = Iterables.getOnlyElement(getCurrentColumnFamilyStore().getLiveSSTables());
        Token min = table.partitioner.getMinimumToken();
        // Planning, including preview repair, needs only an estimate. Refuse before writing the header.
        CassandraOutgoingFile file = outgoing(sstable, List.of(new Range<>(min, min)));
        try (StreamingDataOutputPlusFixed out = PartitionStreamWriterTest.output())
        {
            assertThat(file.getEstimatedSize()).isPositive();
            assertThatThrownBy(() -> file.write(StreamReaderTest.setupStreamingSessionForTest(peer), out, PROTOCOL))
            .isInstanceOf(IOException.class).hasMessageContaining(reason).hasMessageContaining("2038").hasMessageContaining("upgrade");
            assertThat(out.buffer().remaining()).isZero();
        }
        finally
        {
            file.finish();
        }
    }

    private CassandraOutgoingFile outgoing(SSTableReader sstable, List<Range<Token>> ranges)
    {
        MessagingService.instance().versions.set(peer, PROTOCOL);
        return new CassandraOutgoingFile(StreamOperation.REPAIR, sstable.ref(), sstable.getPositionsForRanges(ranges),
                                         ranges, 1, CassandraOutgoingFile.Receiver.of(peer));
    }
}
