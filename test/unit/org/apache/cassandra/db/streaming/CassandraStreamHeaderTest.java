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
package org.apache.cassandra.db.streaming;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;

import com.google.common.collect.ImmutableMap;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.streaming.CassandraStreamHeader.CassandraStreamHeaderSerializer;
import org.apache.cassandra.db.streaming.CassandraStreamHeader.DsePartialSSTable;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.ZeroCopyMetadata;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.SerializationUtils;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class CassandraStreamHeaderTest
{
    public static final String KEYSPACE = "CassandraStreamHeaderTest";
    public static final String CF_COMPRESSED = "compressed";

    private static SSTableReader sstable;
    private static ColumnFamilyStore store;

    @BeforeClass
    public static void defineSchemaAndPrepareSSTable()
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_COMPRESSED)
                                                .compression(CompressionParams.forNewTables(KEYSPACE)));

        Keyspace keyspace = Keyspace.open(KEYSPACE);
        store = keyspace.getColumnFamilyStore(CF_COMPRESSED);

        // insert data and compact to a single sstable
        CompactionManager.instance.disableAutoCompaction();
        for (int j = 0; j < 10; j++)
        {
            new RowUpdateBuilder(store.metadata(), j, String.valueOf(j))
            .clustering("0")
            .add("val", ByteBufferUtil.EMPTY_BYTE_BUFFER)
            .build()
            .applyUnsafe();
        }
        Util.flush(store);
        CompactionManager.instance.performMaximal(store, false);

        sstable = store.getLiveSSTables().iterator().next();
    }

    @Test
    public void transferedSizeWithCompressionTest()
    {
        // compression info is lazily initialized to reduce GC, compute size based on compressionMetadata
        CassandraStreamHeader header = header(false, true);
        long transferedSize = header.size();
        assertEquals(transferedSize, header.calculateSize());

        // computing file chunks before sending over network, and verify size is the same
        header.compressionInfo.chunks();
        assertEquals(transferedSize, header.calculateSize());

        assertSerializationCycleForStreamingVersions(header, CassandraStreamHeader.serializer);
    }

    @Test
    public void transferedSizeWithZeroCopyStreamingTest()
    {
        // verify all component on-disk length is used for ZCS
        CassandraStreamHeader header = header(true, true);
        long transferedSize = header.size();
        assertEquals(ComponentManifest.create(sstable).totalSize(), transferedSize);
        assertEquals(transferedSize, header.calculateSize());

        // verify that computing file chunks doesn't change transferred size for ZCS
        header.compressionInfo.chunks();
        assertEquals(transferedSize, header.calculateSize());

        assertSerializationCycleForStreamingVersions(header, CassandraStreamHeader.serializer);
    }

    @Test
    public void transferedSizeWithoutCompressionTest()
    {
        // verify section size is used as transferred size
        CassandraStreamHeader header = header(false, false);
        long transferedSize = header.size();
        assertNull(header.compressionInfo);
        assertEquals(sstable.uncompressedLength(), transferedSize);
        assertEquals(transferedSize, header.calculateSize());

        assertSerializationCycleForStreamingVersions(header, CassandraStreamHeader.serializer);
    }

    private CassandraStreamHeader header(boolean entireSSTable, boolean compressed)
    {
        return header(entireSSTable, compressed, sstable.descriptor.version);
    }

    private CassandraStreamHeader header(boolean entireSSTable, boolean compressed, Version version)
    {
        List<Range<Token>> requestedRanges = Collections.singletonList(new Range<>(store.getPartitioner().getMinimumToken(), sstable.getLast().getToken()));
        requestedRanges = Range.normalize(requestedRanges);

        List<SSTableReader.PartitionPositionBounds> sections = sstable.getPositionsForRanges(requestedRanges);
        CompressionInfo compressionInfo = compressed ? CompressionInfo.newLazyInstance(sstable.getCompressionMetadata(), sections)
                                                     : null;

        TableMetadata metadata = store.metadata();
        SerializationHeader.Component serializationHeader = SerializationHeader.makeWithoutStats(metadata).toComponent();
        ComponentManifest componentManifest = entireSSTable ? ComponentManifest.create(sstable) : null;
        DecoratedKey firstKey = entireSSTable ? sstable.getFirst() : null;

        return CassandraStreamHeader.builder()
                                    .withSSTableVersion(version)
                                    .withSSTableLevel(0)
                                    .withEstimatedKeys(10)
                                    .withCompressionInfo(compressionInfo)
                                    .withSections(sections)
                                    .isEntireSSTable(entireSSTable)
                                    .withComponentManifest(componentManifest)
                                    .withFirstKey(firstKey)
                                    .withSerializationHeader(serializationHeader)
                                    .withTableId(metadata.id)
                                    .build();
    }

    /**
     * DSE 6.8 and 6.9 send the repair info, which the stream message header has in 4.0 and later, after the compression
     * info, and neither the table id nor entire sstables.
     */
    @Test
    public void pre40SerializerTest() throws IOException
    {
        CassandraStreamHeader header = header(false, true);
        TimeUUID pendingRepair = nextTimeUUID();
        StreamMessageHeader streamHeader = new StreamMessageHeader(header.tableId, FBUtilities.getBroadcastAddressAndPort(), nextTimeUUID(),
                                                                   false, 0, 1, ActiveRepairService.UNREPAIRED_SSTABLE, null);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            CassandraStreamHeader.serializer.serializePre40(header, 42, pendingRepair, out);
            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                Pair<CassandraStreamHeader, StreamMessageHeader> read = CassandraStreamHeader.serializer.deserializePre40(in, streamHeader);
                assertEquals(header, read.left);
                assertEquals(42, read.right.repairedAt);
                assertEquals(pendingRepair, read.right.pendingRepair);
                assertEquals(0, in.available());
            }
        }
    }

    /**
     * DSE 6.8 and 6.9 stream with zero copy by default: the sstable entire, or partial sstables, each a range of its
     * data with the other components entire.
     */
    @Test
    public void pre40ZeroCopyTest() throws IOException
    {
        // DSE's version, whose stats keep a slice's range of the data
        CassandraStreamHeader header = header(false, true, BtiFormat.getInstance().getVersion("bb"));
        StreamMessageHeader streamHeader = new StreamMessageHeader(header.tableId, FBUtilities.getBroadcastAddressAndPort(), nextTimeUUID(),
                                                                   false, 0, 1, ActiveRepairService.UNREPAIRED_SSTABLE, null);
        ZeroCopyMetadata slice = new ZeroCopyMetadata(0, 300, 65536, 5, ByteBufferUtil.bytes("a"), ByteBufferUtil.bytes("b"));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            CassandraStreamHeader.serializer.serializePre40(header, 0, null, out);
            byte[] bytes = out.toByteArray();
            out.clear();
            out.write(bytes, 0, bytes.length - 1);
            out.writeBoolean(true);
            // the components sent entire, then the partial sstables' ranges of components and their metadata
            out.writeUnsignedVInt32(2);
            out.writeUTF(Components.COMPRESSION_INFO.name);
            out.writeUnsignedVInt(10L);
            out.writeUTF(Components.STATS.name);
            out.writeUnsignedVInt(20L);
            out.writeUnsignedVInt32(1);
            out.writeUnsignedVInt32(1);
            out.writeUTF(Components.DATA.name);
            out.writeUnsignedVInt(100L);
            out.writeUnsignedVInt(400L);
            ZeroCopyMetadata.serializer.serialize(slice, out);
            ByteBufferUtil.writeWithVIntLength(ByteBufferUtil.bytes("a"), out);

            try (DataInputBuffer in = new DataInputBuffer(out.toByteArray()))
            {
                CassandraStreamHeader read = CassandraStreamHeader.serializer.deserializePre40(in, streamHeader).left;
                assertEquals(0, in.available());
                assertTrue(read.isEntireSSTable);
                assertEquals(Arrays.asList(Components.COMPRESSION_INFO, Components.STATS), read.componentManifest.components());
                assertEquals(Collections.singletonList(new DsePartialSSTable(ImmutableMap.of(Components.DATA, 300L), slice)), read.dsePartialSSTables);
                assertEquals(ByteBufferUtil.bytes("a"), read.firstKey.getKey());
                assertEquals(330, read.size());
            }
        }
    }

    @Test
    public void serializerTest()
    {
        String ddl = "CREATE TABLE tbl (k INT PRIMARY KEY, v INT)";
        TableMetadata metadata = CreateTableStatement.parse(ddl, "ks").build();
        CassandraStreamHeader header =
            CassandraStreamHeader.builder()
                                 .withSSTableVersion(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion())
                                 .withSSTableLevel(0)
                                 .withEstimatedKeys(0)
                                 .withSections(Collections.emptyList())
                                 .withSerializationHeader(SerializationHeader.makeWithoutStats(metadata).toComponent())
                                 .withTableId(metadata.id)
                                 .build();

        assertSerializationCycleForStreamingVersions(header, CassandraStreamHeader.serializer);
    }

    @Test
    public void serializerTest_EntireSSTableTransfer()
    {
        String ddl = "CREATE TABLE tbl (k INT PRIMARY KEY, v INT)";
        TableMetadata metadata = CreateTableStatement.parse(ddl, "ks").build();

        ComponentManifest manifest = new ComponentManifest(new LinkedHashMap<Component, Long>() {{ put(Components.DATA, 100L); }});

        CassandraStreamHeader header =
            CassandraStreamHeader.builder()
                                 .withSSTableVersion(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion())
                                 .withSSTableLevel(0)
                                 .withEstimatedKeys(0)
                                 .withSections(Collections.emptyList())
                                 .withSerializationHeader(SerializationHeader.makeWithoutStats(metadata).toComponent())
                                 .withComponentManifest(manifest)
                                 .isEntireSSTable(true)
                                 .withFirstKey(Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.EMPTY_BYTE_BUFFER))
                                 .withTableId(metadata.id)
                                 .build();

        assertSerializationCycleForStreamingVersions(header, new TestableCassandraStreamHeaderSerializer());
    }

    private static void assertSerializationCycleForStreamingVersions(CassandraStreamHeader header, IVersionedSerializer<CassandraStreamHeader> serializer)
    {
        for (MessagingService.Version version : MessagingService.Version.supportedVersions())
        {
            if (version.value >= MessagingService.VERSION_40 && version.value <= MessagingService.current_version)
                SerializationUtils.assertSerializationCycle(header, serializer, version.value);
        }
    }

    private static class TestableCassandraStreamHeaderSerializer extends CassandraStreamHeaderSerializer
    {
        @Override
        public CassandraStreamHeader deserialize(DataInputPlus in, int version) throws IOException
        {
            return deserialize(in, version, tableId -> Murmur3Partitioner.instance);
        }
    }
}
