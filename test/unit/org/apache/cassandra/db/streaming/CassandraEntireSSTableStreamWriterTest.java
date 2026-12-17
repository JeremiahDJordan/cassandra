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
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.commons.io.FileUtils;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultFileRegion;
import io.netty.channel.embedded.EmbeddedChannel;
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
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.streaming.CassandraStreamHeader.DsePartialSSTable;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.ZeroCopyMetadata;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.AsyncStreamingOutputPlus;
import org.apache.cassandra.net.SharedDefaultFileRegion;
import org.apache.cassandra.schema.CachingParams;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.streaming.PreviewKind;
import org.apache.cassandra.streaming.SessionInfo;
import org.apache.cassandra.streaming.StreamCoordinator;
import org.apache.cassandra.streaming.StreamEventHandler;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamResultFuture;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.StreamSummary;
import org.apache.cassandra.streaming.async.NettyStreamingConnectionFactory;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class CassandraEntireSSTableStreamWriterTest
{
    public static final String KEYSPACE = "CassandraEntireSSTableStreamWriterTest";
    public static final String CF_STANDARD = "Standard1";
    public static final String CF_INDEXED = "Indexed1";
    public static final String CF_STANDARDLOWINDEXINTERVAL = "StandardLowIndexInterval";
    public static final String CF_DSE = "dse_e";
    public static final String CF_DSE_UNCOMPRESSED = "dse_uncompressed";

    private static SSTableReader sstable;
    private static Descriptor descriptor;
    private static ColumnFamilyStore store;
    private static boolean originalDigestValidationEnabled;

    @BeforeClass
    public static void defineSchemaAndPrepareSSTable()
    {
        SchemaLoader.prepareServer();
        originalDigestValidationEnabled = DatabaseDescriptor.getEntireSSTableStreamDigestValidationEnabled();

        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_STANDARD),
                                    SchemaLoader.compositeIndexCFMD(KEYSPACE, CF_INDEXED, true),
                                    SchemaLoader.standardCFMD(KEYSPACE, CF_STANDARDLOWINDEXINTERVAL)
                                                .minIndexInterval(8)
                                                .maxIndexInterval(256)
                                                .caching(CachingParams.CACHE_NOTHING),
                                    CreateTableStatement.parse("CREATE TABLE " + CF_DSE + " (k int, c int, v int, l list<int>, PRIMARY KEY (k, c))", KEYSPACE)
                                                        .partitioner(Murmur3Partitioner.instance),
                                    CreateTableStatement.parse("CREATE TABLE " + CF_DSE_UNCOMPRESSED + " (k int PRIMARY KEY, v int) WITH compression = {'enabled': false}", KEYSPACE));

        Keyspace keyspace = Keyspace.open(KEYSPACE);
        store = keyspace.getColumnFamilyStore("Standard1");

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
        descriptor = sstable.descriptor;
    }

    @AfterClass
    public static void restoreDigestValidationFlag()
    {
        DatabaseDescriptor.setEntireSSTableStreamDigestValidationEnabled(originalDigestValidationEnabled);
    }

    @Test
    public void testBlockWriterOverWire() throws IOException
    {
        StreamSession session = setupStreamingSessionForTest();

        EmbeddedChannel channel = new EmbeddedChannel();
        try (AsyncStreamingOutputPlus out = new AsyncStreamingOutputPlus(channel);
             ComponentContext context = ComponentContext.create(sstable))
        {
            CassandraEntireSSTableStreamWriter writer = new CassandraEntireSSTableStreamWriter(sstable, session, context);

            writer.write(out);

            Queue msgs = channel.outboundMessages();

            assertTrue(msgs.peek() instanceof DefaultFileRegion);
        }
    }

    @Test
    public void testBlockReadingAndWritingOverWire() throws Throwable
    {
        StreamSession session = setupStreamingSessionForTest();
        InetAddressAndPort peer = FBUtilities.getBroadcastAddressAndPort();


        // This is needed as Netty releases the ByteBuffers as soon as the channel is flushed
        ByteBuf serializedFile = Unpooled.buffer(8192);
        EmbeddedChannel channel = createMockNettyChannel(serializedFile);
        try (AsyncStreamingOutputPlus out = new AsyncStreamingOutputPlus(channel);
             ComponentContext context = ComponentContext.create(sstable))
        {
            CassandraEntireSSTableStreamWriter writer = new CassandraEntireSSTableStreamWriter(sstable, session, context);
            writer.write(out);

            session.prepareReceiving(new StreamSummary(sstable.metadata().id, 1, 5104));

            CassandraStreamHeader header =
            CassandraStreamHeader.builder()
                                 .withSSTableVersion(sstable.descriptor.version)
                                 .withSSTableLevel(0)
                                 .withEstimatedKeys(sstable.estimatedKeys())
                                 .withSections(Collections.emptyList())
                                 .withSerializationHeader(sstable.header.toComponent())
                                 .withComponentManifest(context.manifest())
                                 .isEntireSSTable(true)
                                 .withFirstKey(sstable.getFirst())
                                 .withTableId(sstable.metadata().id)
                                 .build();

            CassandraEntireSSTableStreamReader reader = new CassandraEntireSSTableStreamReader(new StreamMessageHeader(sstable.metadata().id, peer, session.planId(), false, 0, 0, 0, null), header, session);

            SSTableMultiWriter sstableWriter = reader.read(new DataInputBuffer(serializedFile.nioBuffer(), false));
            Collection<SSTableReader> newSstables = sstableWriter.finished();

            assertEquals(1, newSstables.size());
        }
    }

    @Test
    public void testCorruptDataComponentFailsDigestValidation() throws Throwable
    {
        ByteBuf serializedFile = Unpooled.buffer(8192);
        ComponentManifest manifest = writeEntireSSTable(serializedFile);
        corruptDataComponent(serializedFile, manifest);

        DatabaseDescriptor.setEntireSSTableStreamDigestValidationEnabled(true);
        assertThatThrownBy(() -> readEntireSSTable(serializedFile, manifest))
        .isInstanceOf(IOException.class)
        .hasMessageContaining("Digest mismatch")
        .hasCauseInstanceOf(IOException.class);
    }

    @Test
    public void testCorruptDataComponentAcceptedWhenValidationDisabled() throws Throwable
    {
        ByteBuf serializedFile = Unpooled.buffer(8192);
        ComponentManifest manifest = writeEntireSSTable(serializedFile);
        corruptDataComponent(serializedFile, manifest);

        DatabaseDescriptor.setEntireSSTableStreamDigestValidationEnabled(false);

        // shouldn't throw an error
        SSTableMultiWriter writer = readEntireSSTable(serializedFile, manifest);
        assertNotNull(writer);
        writer.abort(null);
    }

    @Test
    public void testMissingDigestIsAcceptedWithoutValidation() throws Throwable
    {
        DatabaseDescriptor.setEntireSSTableStreamDigestValidationEnabled(true);

        ComponentManifest full;
        try (ComponentContext context = ComponentContext.create(sstable))
        {
            full = context.manifest();
        }

        // remove digest component from sstable
        LinkedHashMap<Component, Long> withoutDigest = new LinkedHashMap<>();
        for (Component component : full.components())
        {
            if (!component.equals(Components.DIGEST))
                withoutDigest.put(component, full.sizeOf(component));
        }
        ComponentManifest manifest = new ComponentManifest(withoutDigest);

        // stream from live files
        ByteBuf serializedFile = Unpooled.buffer(8192);
        for (Component component : manifest.components())
        {
            try (InputStream in = descriptor.fileFor(component).newInputStream())
            {
                serializedFile.writeBytes(in.readAllBytes());
            }
        }

        // shouldn't throw an error
        SSTableMultiWriter writer = readEntireSSTable(serializedFile, manifest);
        assertNotNull(writer);
        writer.abort(null);
    }

    /**
     * DSE 6 streams parts of an sstable as partial sstables: ranges of its data, with its index components sent once.
     */
    @Test
    public void testDsePartialSSTables() throws Throwable
    {
        // an sstable DSE 6.8.66 wrote (see test/data/dse-compat/README.md), of a version that keeps a slice's range
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_DSE);
        Descriptor desc = new Descriptor(BtiFormat.getInstance().getVersion("bb"), new File(Files.createTempDirectory(CF_DSE)),
                                         KEYSPACE, CF_DSE, new SequenceBasedSSTableId(1));
        FileUtils.copyDirectory(DseFixtures.ROOT.resolve("repair").resolve("dse-6.8.66").resolve("e").toFile(), desc.directory.toJavaIOFile());
        SSTableReader source = desc.getFormat().getReaderFactory().loadingBuilder(desc, cfs.metadata, desc.discoverComponents()).build(cfs, true, false);
        List<DecoratedKey> keys = partitionKeys(source);
        assertEquals(2, keys.size());

        long second = source.getPosition(keys.get(1), SSTableReader.Operator.EQ);
        File directory = cfs.getDirectories().getDirectoryForNewSSTables();
        Set<Descriptor> before = descriptors(directory);
        List<SSTableReader> received = receiveDsePartials(cfs, source, Arrays.asList(slice(source, 0, second, keys.get(0), keys.get(0)),
                                                                                     slice(source, second, source.uncompressedLength(), keys.get(1), keys.get(1))), false);
        try
        {
            Set<Descriptor> after = new HashSet<>(before);
            for (int i = 0; i < 2; i++)
            {
                SSTableReader partial = received.get(i);
                after.add(partial.descriptor);
                assertEquals(3, partial.getSSTableLevel());
                assertEquals(42, partial.getRepairedAt());
                assertEquals(Collections.singletonList(keys.get(i)), partitionKeys(partial));
            }
            // the partial sstables share the index components, and the sstable they were received for is removed
            assertEquals(inode(received.get(0), BtiFormat.Components.PARTITION_INDEX), inode(received.get(1), BtiFormat.Components.PARTITION_INDEX));
            assertEquals(after, descriptors(directory));
        }
        finally
        {
            received.forEach(sstable -> sstable.selfRef().release());
            source.selfRef().release();
        }
    }

    /**
     * The data of an uncompressed partial sstable is checked against the checksums of the sstable it is a slice of.
     */
    @Test
    public void testDsePartialSSTableChecksum() throws Throwable
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(CF_DSE_UNCOMPRESSED);
        List<PartitionUpdate> updates = new ArrayList<>();
        for (int k = 0; k < 10; k++)
            updates.add(new RowUpdateBuilder(cfs.metadata(), 0, k).add("v", k).buildUpdate());
        updates.sort(Comparator.comparing(PartitionUpdate::partitionKey));
        Descriptor desc = cfs.newSSTableDescriptor(new File(Files.createTempDirectory(CF_DSE_UNCOMPRESSED)), BtiFormat.getInstance().getVersion("bb"));
        SSTableReader source;
        try (SSTableTxnWriter writer = SSTableTxnWriter.create(cfs, desc, updates.size(), 0, null, false, SerializationHeader.makeWithoutStats(cfs.metadata())))
        {
            updates.forEach(update -> writer.append(update.unfilteredIterator()));
            source = writer.finish(true, null).iterator().next();
        }
        List<ZeroCopyMetadata> slices = Collections.singletonList(slice(source, 0, source.uncompressedLength(), source.getFirst(), source.getLast()));
        try
        {
            receiveDsePartials(cfs, source, slices, false).forEach(sstable -> sstable.selfRef().release());
            assertThatThrownBy(() -> receiveDsePartials(cfs, source, slices, true)).hasMessageContaining("Checksum mismatch");
        }
        finally
        {
            source.selfRef().release();
        }
    }

    private static ZeroCopyMetadata slice(SSTableReader source, long dataStart, long dataEnd, DecoratedKey first, DecoratedKey last)
    {
        int chunkSize = source.compression ? source.getCompressionMetadata().chunkLength() : 65536;
        return new ZeroCopyMetadata(dataStart, dataEnd, chunkSize, 1, first.getKey(), last.getKey());
    }

    /**
     * Receives {@code source} as DSE 6 streams it in partial sstables of the given slices, which here cover its data, at
     * level 3 and repaired at 42, with a byte of the data flipped if {@code corrupt}.
     */
    private List<SSTableReader> receiveDsePartials(ColumnFamilyStore cfs, SSTableReader source, List<ZeroCopyMetadata> slices, boolean corrupt) throws Throwable
    {
        StreamSession session = setupStreamingSessionForTest();
        session.prepareReceiving(new StreamSummary(cfs.metadata().id, 1, 5104));
        LinkedHashMap<Component, Long> entire = new LinkedHashMap<>();
        for (Component component : source.components())
        {
            if (!component.equals(Components.DATA) && !component.equals(Components.FILTER) && !component.equals(Components.DIGEST) && !component.equals(Components.TOC))
                entire.put(component, source.descriptor.fileFor(component).length());
        }
        byte[] data = Files.readAllBytes(source.descriptor.fileFor(Components.DATA).toPath());
        List<DsePartialSSTable> partials = new ArrayList<>();
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            for (Component component : entire.keySet())
                out.write(Files.readAllBytes(source.descriptor.fileFor(component).toPath()));
            for (ZeroCopyMetadata slice : slices)
            {
                // the chunks the slice is in, which is all of this small sstable's data
                partials.add(new DsePartialSSTable(Collections.singletonMap(Components.DATA, (long) data.length), slice));
                if (corrupt)
                    data[data.length / 2] ^= 0xFF;
                out.write(data);
            }

            CassandraStreamHeader header = CassandraStreamHeader.builder()
                                                                .withSSTableVersion(source.descriptor.version)
                                                                .withSSTableLevel(3)
                                                                .withEstimatedKeys(source.estimatedKeys())
                                                                .withSections(Collections.emptyList())
                                                                .withSerializationHeader(source.header.toComponent())
                                                                .withComponentManifest(new ComponentManifest(entire))
                                                                .withDsePartialSSTables(partials)
                                                                .isEntireSSTable(true)
                                                                .withFirstKey(source.getFirst())
                                                                .withTableId(cfs.metadata().id)
                                                                .build();
            CassandraEntireSSTableStreamReader reader =
            new CassandraEntireSSTableStreamReader(new StreamMessageHeader(cfs.metadata().id, FBUtilities.getBroadcastAddressAndPort(), session.planId(), false, 0, 0, 42, null),
                                                   header, session);
            return new ArrayList<>(reader.read(new DataInputBuffer(out.toByteArray())).finish(true, null));
        }
    }

    private static List<DecoratedKey> partitionKeys(SSTableReader sstable)
    {
        List<DecoratedKey> keys = new ArrayList<>();
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    keys.add(partition.partitionKey());
                }
            }
        }
        return keys;
    }

    private static Object inode(SSTableReader sstable, Component component) throws IOException
    {
        return Files.getAttribute(sstable.descriptor.fileFor(component).toPath(), "unix:ino");
    }

    private static Set<Descriptor> descriptors(File directory)
    {
        return Arrays.stream(directory.tryList())
                     .filter(file -> file.name().endsWith(Components.STATS.name))
                     .map(Descriptor::fromFilename)
                     .collect(Collectors.toSet());
    }

    private ComponentManifest writeEntireSSTable(ByteBuf serializedFile) throws Exception
    {
        StreamSession session = setupStreamingSessionForTest();
        EmbeddedChannel channel = createMockNettyChannel(serializedFile);
        try (AsyncStreamingOutputPlus out = new AsyncStreamingOutputPlus(channel);
             ComponentContext context = ComponentContext.create(sstable))
        {
            new CassandraEntireSSTableStreamWriter(sstable, session, context).write(out);
            return context.manifest();
        }
    }

    private SSTableMultiWriter readEntireSSTable(ByteBuf serializedFile, ComponentManifest manifest) throws Throwable
    {
        StreamSession session = setupStreamingSessionForTest();
        InetAddressAndPort peer = FBUtilities.getBroadcastAddressAndPort();
        session.prepareReceiving(new StreamSummary(sstable.metadata().id, 1, 5104));

        CassandraStreamHeader header =
        CassandraStreamHeader.builder()
                             .withSSTableVersion(sstable.descriptor.version)
                             .withSSTableLevel(0)
                             .withEstimatedKeys(sstable.estimatedKeys())
                             .withSections(Collections.emptyList())
                             .withSerializationHeader(sstable.header.toComponent())
                             .withComponentManifest(manifest)
                             .isEntireSSTable(true)
                             .withFirstKey(sstable.getFirst())
                             .withTableId(sstable.metadata().id)
                             .build();

        CassandraEntireSSTableStreamReader reader =
        new CassandraEntireSSTableStreamReader(new StreamMessageHeader(sstable.metadata().id, peer, session.planId(), false, 0, 0, 0, null),
                                               header, session);

        return reader.read(new DataInputBuffer(serializedFile.nioBuffer(), false));
    }

    /** Flips every bit of one byte in the middle of the Data.db region of an already-serialized stream. */
    private static void corruptDataComponent(ByteBuf serializedFile, ComponentManifest manifest)
    {
        long dataOffset = 0;
        for (Component component : manifest.components())
        {
            if (component.equals(Components.DATA))
                break;
            dataOffset += manifest.sizeOf(component);
        }

        int corruptAt = (int) (dataOffset + manifest.sizeOf(Components.DATA) / 2);
        serializedFile.setByte(corruptAt, serializedFile.getByte(corruptAt) ^ 0xff);
    }

    private EmbeddedChannel createMockNettyChannel(ByteBuf serializedFile) throws Exception
    {
        WritableByteChannel wbc = new WritableByteChannel()
        {
            private boolean isOpen = true;
            public int write(ByteBuffer src) throws IOException
            {
                int size = src.limit();
                serializedFile.writeBytes(src);
                return size;
            }

            public boolean isOpen()
            {
                return isOpen;
            }

            public void close() throws IOException
            {
                isOpen = false;
            }
        };

        return new EmbeddedChannel(new ChannelOutboundHandlerAdapter() {
                @Override
                public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception
                {
                    ((SharedDefaultFileRegion) msg).transferTo(wbc, 0);
                    super.write(ctx, msg, promise);
                }
            });
    }

    private StreamSession setupStreamingSessionForTest()
    {
        StreamCoordinator streamCoordinator = new StreamCoordinator(StreamOperation.BOOTSTRAP, 1, new NettyStreamingConnectionFactory(), false, false, null, PreviewKind.NONE);
        StreamResultFuture future = StreamResultFuture.createInitiator(nextTimeUUID(), StreamOperation.BOOTSTRAP, Collections.<StreamEventHandler>emptyList(), streamCoordinator);

        InetAddressAndPort peer = FBUtilities.getBroadcastAddressAndPort();
        streamCoordinator.addSessionInfo(new SessionInfo(peer, 0, peer, Collections.emptyList(), Collections.emptyList(), StreamSession.State.INITIALIZED, null));

        StreamSession session = streamCoordinator.getOrCreateOutboundSession(peer);
        session.init(future);
        return session;
    }
}
