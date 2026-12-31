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

package org.apache.cassandra.db.rows;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThatIOException;
import static org.junit.Assert.assertEquals;

public class UnfilteredSerializerTest
{
    // A row whose set a has no complex deletion while set b has one, as DataStax and Apache Cassandra 4.0 write it with
    // the stats below, and DataStax 4.0's update of that row: readers with 32-bit local deletion times take a deletion
    // as LIVE only if its local deletion time is Integer.MAX_VALUE.
    private static final long TIMESTAMP = 1700000000000000L;
    private static final int LOCAL_DELETION_TIME = 1700000000;
    public static final String INT_DELETION_TIME_ROW = "60ff7ff9f5dbe7e1c001f01aac0eff010401040000000100000104010400000002";
    private static final String INT_DELETION_TIME_SSTABLE_ROW = "602100ff7ff9f5dbe7e1c001f01aac0eff010401040000000100000104010400000002";
    private static final String INT_DELETION_TIME_UPDATE = "00000000000000010000000000000002040000000010fce9d96a43bfffef5357000002016101620160ff7ff9f5dbe7e1c001f01aac0eff01040104000000010000010401040000000201";
    public static final String UINT_DELETION_TIME_ROW = "60ff7ff9f5dbe7e1c00100010401040000000100000104010400000002";
    private static final String UINT_DELETION_TIME_SSTABLE_ROW = "601d00ff7ff9f5dbe7e1c00100010401040000000100000104010400000002";

    private static TableMetadata md;
    private static TableMetadata sets;

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization();

        md = TableMetadata.builder("ks", "cf")
                          .addPartitionKeyColumn("pk", IntegerType.instance)
                          .addRegularColumn("v1", BytesType.instance)
                          .addRegularColumn("v2", BytesType.instance)
                          .build();

        sets = setsTable();
    }

    @Test
    public void testLiveComplexDeletionForMessagingVersions() throws IOException
    {
        SerializationHeader header = new SerializationHeader(false, sets, sets.regularAndStaticColumns(), setsStats());
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_11,
                                      MessagingService.VERSION_DS_12, MessagingService.VERSION_DSE_68 })
            assertSetsRow(new SerializationHelper(header), version, INT_DELETION_TIME_ROW);

        for (int version : new int[]{ MessagingService.VERSION_50, MessagingService.VERSION_DS_20, MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_23 })
            assertSetsRow(new SerializationHelper(header), version, UINT_DELETION_TIME_ROW);
    }

    @Test
    public void testLiveComplexDeletionForSSTableVersions() throws IOException
    {
        SerializationHeader header = new SerializationHeader(true, sets, sets.regularAndStaticColumns(), setsStats());
        for (Version version : new Version[]{ BigFormat.getInstance().getVersion("nb"),
                                              BtiFormat.getInstance().getVersion("bb"),
                                              BtiFormat.getInstance().getVersion("cc") })
            assertSetsRow(new SerializationHelper(header.forSSTableVersion(version)), version.correspondingMessagingVersion(), INT_DELETION_TIME_SSTABLE_ROW);

        for (Version version : new Version[]{ BigFormat.getInstance().getVersion("oa"),
                                              BtiFormat.getInstance().getVersion("da") })
            assertSetsRow(new SerializationHelper(header.forSSTableVersion(version)), version.correspondingMessagingVersion(), UINT_DELETION_TIME_SSTABLE_ROW);
    }

    @Test
    public void testLiveComplexDeletionInPartitionUpdate() throws IOException
    {
        PartitionUpdate update = PartitionUpdate.singleRowUpdate(sets, sets.partitioner.decorateKey(Int32Type.instance.decompose(0)), setsRow(sets));
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_11, MessagingService.VERSION_DS_12 })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                PartitionUpdate.serializer.serialize(update, out, version);
                assertEquals(INT_DELETION_TIME_UPDATE, ByteBufferUtil.bytesToHex(out.buffer()));
                assertEquals(out.getLength(), PartitionUpdate.serializer.serializedSize(update, version));
            }
        }
    }

    public static TableMetadata setsTable()
    {
        return TableMetadata.builder("ks", "sets")
                            .id(TableId.fromUUID(new UUID(1, 2)))
                            .addPartitionKeyColumn("k", Int32Type.instance)
                            .addRegularColumn("a", SetType.getInstance(Int32Type.instance, true))
                            .addRegularColumn("b", SetType.getInstance(Int32Type.instance, true))
                            .build();
    }

    public static EncodingStats setsStats()
    {
        return new EncodingStats(TIMESTAMP - 1, LOCAL_DELETION_TIME, 0);
    }

    public static Row setsRow(TableMetadata sets)
    {
        ColumnMetadata a = sets.getColumn(ByteBufferUtil.bytes("a"));
        ColumnMetadata b = sets.getColumn(ByteBufferUtil.bytes("b"));
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.EMPTY);
        builder.addCell(BufferCell.live(a, TIMESTAMP, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(Int32Type.instance.decompose(1))));
        builder.addComplexDeletion(b, DeletionTime.build(TIMESTAMP - 1, LOCAL_DELETION_TIME));
        builder.addCell(BufferCell.live(b, TIMESTAMP, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(Int32Type.instance.decompose(2))));
        return builder.build();
    }

    private static void assertSetsRow(SerializationHelper helper, int version, String expected) throws IOException
    {
        Row row = setsRow(sets);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            UnfilteredSerializer.serializer.serialize(row, helper, out, 0, version);
            assertEquals("version " + version, expected, ByteBufferUtil.bytesToHex(out.buffer()));
            if (!helper.header.isForSSTable())
                assertEquals(out.getLength(), UnfilteredSerializer.serializer.serializedSize(row, helper, version));

            try (DataInputBuffer in = new DataInputBuffer(out.buffer(), false))
            {
                DeserializationHelper deserializationHelper = new DeserializationHelper(sets, version, DeserializationHelper.Flag.LOCAL);
                assertEquals(row, UnfilteredSerializer.serializer.deserialize(in, helper.header, deserializationHelper, BTreeRow.sortedBuilder()));
            }
        }
    }

    @Test
    public void testSmallRowSerDe() throws IOException
    {
        // test serialization and deserialization of a row body when row size is smaller than the preload threshold (1kb)
        // so it is not preloaded into the buffer cache
        testRowBodySerDe(100, Function.identity());
    }

    @Test
    public void testLargeRowSerDe() throws IOException
    {
        // test serialization and deserialization of a row body when row size is larger than the preload threshold (1kb)
        // so it is preloaded into the buffer cache
        testRowBodySerDe(1000, Function.identity());
    }

    @Test
    public void testSmallRowSerDeWithCorruption() throws IOException
    {
        // test serialization and deserialization of a row body when row size is smaller than the preload threshold (1kb)
        // so it is not preloaded into the buffer cache; also, the row is corrupted in the way that the actual row content
        // is larger than the row size serialized in the preamble
        ByteBuffer largeRow = getSerializedRow(10000);
        assertThatIOException().isThrownBy(() ->
                testRowBodySerDe(100, buf -> replaceRowContent(buf, largeRow))).withMessageMatching("EOF after \\d+ bytes out of 10000");
    }

    @Test
    public void testLargeRowSerDeWithCorruption() throws IOException
    {
        // test serialization and deserialization of a row body when row size is larger than the preload threshold (1kb)
        // so it is preloaded into the buffer cache; also, the row is corrupted in the way that the actual row content
        // is larger than the row size serialized in the preamble
        ByteBuffer largeRow = getSerializedRow(10000);
        assertThatIOException().isThrownBy(() ->
                testRowBodySerDe(1000, buf -> replaceRowContent(buf, largeRow))).withMessageMatching("EOF after \\d+ bytes out of 10000");
    }

    @Test
    public void testRowFlagsCorruptedToEndOfPartition()
    {
        assertThatIOException().isThrownBy(() -> testRowBodySerDe(10, buf -> {
            buf.put(buf.position(), (byte) (buf.get(buf.position()) | 0x01));
            return buf;
        })).withMessageContaining("Corrupt flags value for unfiltered partition");
    }

    public static void testRowBodySerDe(int cellSize, Function<ByteBuffer, ByteBuffer> transform) throws IOException
    {
        Random random = new Random();
        ByteBuffer data1 = ByteBuffer.allocate(cellSize);
        ByteBuffer data2 = ByteBuffer.allocate(cellSize);
        random.nextBytes(data1.array());
        random.nextBytes(data2.array());

        Row.Builder builder = PartitionUpdate.rowBuilder(md, false, true);
        builder.newRow(Clustering.EMPTY);
        builder.addCell(BufferCell.live(md.regularColumns().getSimple(0), FBUtilities.timestampMicros(), data1.duplicate()));
        builder.addCell(BufferCell.live(md.regularColumns().getSimple(1), FBUtilities.timestampMicros(), data2.duplicate()));
        Row writtenRow = builder.build();

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SerializationHeader header = new SerializationHeader(true, md, md.regularAndStaticColumns(), EncodingStats.NO_STATS);
            UnfilteredSerializer.serializer.serialize(writtenRow, new SerializationHelper(header), out, 0, 0);
            try (DataInputBuffer in = new DataInputBuffer(transform.apply(out.buffer()), false))
            {
                builder = PartitionUpdate.rowBuilder(md, false, true);
                DeserializationHelper helper = new DeserializationHelper(md, 0, DeserializationHelper.Flag.LOCAL);
                Unfiltered readRow = UnfilteredSerializer.serializer.deserialize(in, header, helper, builder);
                assertEquals(writtenRow, readRow);
            }
        }
    }

    private ByteBuffer getSerializedRow(int cellSize) throws IOException
    {
        AtomicReference<ByteBuffer> rowData = new AtomicReference<>();
        testRowBodySerDe(cellSize, buf -> {
            rowData.set(buf.duplicate());
            return buf;
        });
        return rowData.get();
    }

    private static ByteBuffer replaceRowContent(ByteBuffer original, ByteBuffer replacement)
    {
        try (DataOutputBuffer out = new DataOutputBuffer();
             DataInputBuffer origIn = new DataInputBuffer(original, true);
             DataInputBuffer replIn = new DataInputBuffer(replacement, false))
        {
            out.writeByte(origIn.readByte()); // flag
            out.writeUnsignedVInt(origIn.readUnsignedVInt()); // row size
            replIn.readByte(); // skip flag
            replIn.readUnsignedVInt(); // skip row size
            out.write(replacement);
            out.close();
            return out.buffer();
        }
        catch (IOException ex)
        {
            throw new RuntimeException(ex);
        }
    }
}
