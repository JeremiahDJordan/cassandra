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
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import com.google.common.collect.Iterables;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableSimpleIterator;
import org.apache.cassandra.io.sstable.SSTableUtils;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.RebufferingInputStream;
import org.apache.cassandra.io.util.TrackedDataInputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamReaderTest;
import org.apache.cassandra.streaming.StreamingDataOutputPlusFixed;
import org.apache.cassandra.streaming.compress.StreamCompressionInputStream;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ChecksumType;

import static org.assertj.core.api.Assertions.assertThat;

public class PartitionStreamWriterTest
{
    private static final String KEYSPACE = "PartitionStreamWriterTest";
    private static final String COMPRESSED = "compressed";
    private static final String ADAPTIVE = "adaptive";
    private static final String PLAIN = "plain";
    private static final Set<String> KEYS = Set.of("alpha", "beta", "gamma");

    @BeforeClass
    public static void defineSchema()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, COMPRESSED).compression(CompressionParams.lz4()),
                                    SchemaLoader.standardCFMD(KEYSPACE, ADAPTIVE).compression(CompressionParams.ADAPTIVE),
                                    SchemaLoader.standardCFMD(KEYSPACE, PLAIN).compression(CompressionParams.noCompression()));
    }

    @Test
    public void testBigPaToApache50() throws Exception
    {
        checkPartitions(PLAIN, BigFormat.getInstance().getVersion("pa"), MessagingService.VERSION_50, "oa");
        checkPartitions(COMPRESSED, BigFormat.getInstance().getVersion("pa"), MessagingService.VERSION_50, "oa");
    }

    @Test
    public void testAdaptiveCompressionToApache50() throws Exception
    {
        checkPartitions(ADAPTIVE, BigFormat.getInstance().getVersion("oa"), MessagingService.VERSION_50, "oa");
    }

    @Test
    public void testBigPaToDataStax50() throws Exception
    {
        checkPartitions(COMPRESSED, BigFormat.getInstance().getVersion("pa"), MessagingService.VERSION_DS_22, "oa");
    }

    @Test
    public void testUnsignedDeletionTimesToDataStax40() throws Exception
    {
        checkPartitions(PLAIN, BigFormat.getInstance().getVersion("pa"), MessagingService.VERSION_DS_12, "nb");
        checkPartitions(COMPRESSED, BtiFormat.getInstance().getVersion("da"), MessagingService.VERSION_DS_12, "nb");
    }

    @Test
    public void testBtiEaTo50() throws Exception
    {
        checkPartitions(COMPRESSED, BtiFormat.getInstance().getVersion("ea"), MessagingService.VERSION_50, "oa");
        checkPartitions(COMPRESSED, BtiFormat.getInstance().getVersion("ea"), MessagingService.VERSION_DS_22, "oa");
    }

    private static void checkPartitions(String table, Version source, int protocol, String expected) throws Exception
    {
        SequenceBasedSSTableId id = new SequenceBasedSSTableId(1);
        Descriptor descriptor = new Descriptor(source, SSTableUtils.tempSSTableFile(KEYSPACE, table, id).parent(), KEYSPACE, table, id);
        SSTableReader sstable = Iterables.getOnlyElement(SSTableUtils.prepare().ks(KEYSPACE).cf(table).dest(descriptor).write(KEYS));
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        Token min = sstable.getPartitioner().getMinimumToken();
        List<Range<Token>> ranges = List.of(new Range<>(min, min));
        MessagingService.instance().versions.set(peer, protocol);
        try
        {
            CassandraOutgoingFile file = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(), sstable.getPositionsForRanges(ranges),
                                                                   ranges, KEYS.size(), CassandraOutgoingFile.Receiver.of(peer));
            try (StreamingDataOutputPlusFixed out = output())
            {
                file.write(StreamReaderTest.setupStreamingSessionForTest(), out, protocol);
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
                {
                    CassandraStreamHeader header = CassandraStreamHeader.serializer.deserialize(in, protocol);
                    assertThat(header.isEntireSSTable).isFalse();
                    if (table.equals(ADAPTIVE))
                        assertThat(header.isCompressed()).isFalse();
                    assertThat(header.version.toFormatAndVersionString()).isEqualTo("big-" + expected);
                    if (source.hasUIntDeletionTime() == header.version.hasUIntDeletionTime())
                        assertThat(header.size()).isEqualTo(file.getEstimatedSize());
                    try (RebufferingInputStream data = header.isCompressed()
                                                       ? new CompressedInputStream(in, header.compressionInfo, null, ChecksumType.CRC32, () -> 1)
                                                       : new StreamCompressionInputStream(in, protocol))
                    {
                        if (header.isCompressed())
                            ((CompressedInputStream) data).position(0);
                        checkRows(sstable, header, new TrackedDataInputPlus(data));
                        assertThat(in.available()).isZero();
                    }
                }
            }
            finally
            {
                file.finish();
            }
        }
        finally
        {
            MessagingService.instance().versions.reset(peer);
            sstable.selfRef().release();
            sstable.components().forEach(c -> descriptor.fileFor(c).deleteOnExit());
        }
    }

    private static void checkRows(SSTableReader sstable, CassandraStreamHeader header, TrackedDataInputPlus in) throws Exception
    {
        SerializationHeader columns = header.serializationHeader.toHeader("stream", sstable.metadata(), header.version, false);
        DeserializationHelper helper = new DeserializationHelper(sstable.metadata(), header.version.correspondingMessagingVersion(),
                                                                DeserializationHelper.Flag.PRESERVE_SIZE);
        Set<String> keys = new HashSet<>();
        for (int i = 0; i < KEYS.size(); i++)
        {
            String key = ByteBufferUtil.string(ByteBufferUtil.readWithShortLength(in));
            keys.add(key);
            DeletionTime deletion = DeletionTime.getSerializer(header.version).deserialize(in);
            assertThat(deletion.isLive()).isTrue();
            SSTableSimpleIterator rows = SSTableSimpleIterator.create(sstable.metadata(), in, columns, helper, deletion);
            Row row = (Row) rows.next();
            assertThat(ByteBufferUtil.string(row.cells().iterator().next().buffer())).isEqualTo(key);
            assertThat(rows.hasNext()).isFalse();
        }
        assertThat(keys).isEqualTo(KEYS);
        assertThat(in.getBytesRead()).isEqualTo(Iterables.getOnlyElement(header.sections).upperPosition);
    }

    static StreamingDataOutputPlusFixed output()
    {
        return new StreamingDataOutputPlusFixed(ByteBuffer.allocate(1024 * 1024))
        {
            @Override
            public int writeToChannel(Write write, RateLimiter limiter) throws IOException
            {
                ByteBuffer chunk = buffer.slice();
                write.write(size -> chunk.limit(size));
                int bytes = chunk.remaining();
                buffer.position(buffer.position() + bytes);
                return bytes;
            }
        };
    }
}
