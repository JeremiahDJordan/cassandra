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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.metadata.ZeroCopyMetadata;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.TimeUUID;

import static com.google.common.base.Preconditions.checkNotNull;

public class CassandraStreamHeader
{
    /** SSTable version */
    public final Version version;

    public final long estimatedKeys;
    public final List<SSTableReader.PartitionPositionBounds> sections;
    public final CompressionInfo compressionInfo;
    public final int sstableLevel;
    public final SerializationHeader.Component serializationHeader;

    /* flag indicating whether this is a partial or entire sstable transfer */
    public final boolean isEntireSSTable;
    /* first token of the sstable required for faster streaming */
    public final DecoratedKey firstKey;
    public final TableId tableId;
    public final ComponentManifest componentManifest;
    /* the partial sstables of DSE 6's zero-copy stream, whose other components componentManifest lists */
    public final List<DsePartialSSTable> dsePartialSSTables;

    /* cached size value */
    private final long size;

    private CassandraStreamHeader(Builder builder)
    {
        version = builder.version;
        estimatedKeys = builder.estimatedKeys;
        sections = builder.sections;
        compressionInfo = builder.compressionInfo;
        sstableLevel = builder.sstableLevel;
        serializationHeader = builder.serializationHeader;
        tableId = builder.tableId;
        isEntireSSTable = builder.isEntireSSTable;
        componentManifest = builder.componentManifest;
        dsePartialSSTables = builder.dsePartialSSTables;
        firstKey = builder.firstKey;
        size = calculateSize();
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public boolean isCompressed()
    {
        return compressionInfo != null;
    }

    /**
     * @return total file size to transfer in bytes
     */
    public long size()
    {
        return size;
    }

    @VisibleForTesting
    public long calculateSize()
    {
        if (isEntireSSTable)
        {
            long total = componentManifest.totalSize();
            for (DsePartialSSTable partial : dsePartialSSTables)
                total += partial.size();
            return total;
        }

        if (compressionInfo != null)
            return compressionInfo.getTotalSize();

        long transferSize = 0;
        for (SSTableReader.PartitionPositionBounds section : sections)
            transferSize += section.upperPosition - section.lowerPosition;
        return transferSize;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        CassandraStreamHeader that = (CassandraStreamHeader) o;
        return estimatedKeys == that.estimatedKeys &&
               sstableLevel == that.sstableLevel &&
               isEntireSSTable == that.isEntireSSTable &&
               Objects.equals(version, that.version) &&
               Objects.equals(sections, that.sections) &&
               Objects.equals(compressionInfo, that.compressionInfo) &&
               Objects.equals(serializationHeader, that.serializationHeader) &&
               Objects.equals(componentManifest, that.componentManifest) &&
               Objects.equals(dsePartialSSTables, that.dsePartialSSTables) &&
               Objects.equals(firstKey, that.firstKey) &&
               Objects.equals(tableId, that.tableId);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(version, estimatedKeys, sections, compressionInfo, sstableLevel, serializationHeader, componentManifest,
                            dsePartialSSTables, isEntireSSTable, firstKey, tableId);
    }

    @Override
    public String toString()
    {
        return "CassandraStreamHeader{" +
               "version=" + version +
               ", format=" + version.format.name() +
               ", estimatedKeys=" + estimatedKeys +
               ", sections=" + sections +
               ", sstableLevel=" + sstableLevel +
               ", header=" + serializationHeader +
               ", isEntireSSTable=" + isEntireSSTable +
               ", firstKey=" + firstKey +
               ", tableId=" + tableId +
               '}';
    }

    public static final CassandraStreamHeaderSerializer serializer = new CassandraStreamHeaderSerializer();

    public static class CassandraStreamHeaderSerializer implements IVersionedSerializer<CassandraStreamHeader>
    {
        public void serialize(CassandraStreamHeader header, DataOutputPlus out, int version) throws IOException
        {
            serializeStart(header, out, version);
            out.writeInt(header.sstableLevel);

            SerializationHeader.serializer.serialize(header.version, header.serializationHeader, out);

            header.tableId.serialize(out);
            out.writeBoolean(header.isEntireSSTable);

            if (header.isEntireSSTable)
            {
                ComponentManifest.serializers.get(header.version.format.name()).serialize(header.componentManifest, out, version);
                ByteBufferUtil.writeWithVIntLength(header.firstKey.getKey(), out);
            }
        }

        /**
         * Writes {@code header} as DSE 6 does, before messaging version 4.0: with the repair info, which follows the
         * stream message header in 4.0 and later, after the compression info, and with neither a table id nor entire
         * sstables (see {@link StreamMessageHeader.FileMessageHeaderSerializer}).
         */
        public void serializePre40(CassandraStreamHeader header, long repairedAt, @Nullable TimeUUID pendingRepair, DataOutputPlus out) throws IOException
        {
            assert !header.isEntireSSTable;
            serializeStart(header, out, MessagingService.VERSION_3014);
            out.writeLong(repairedAt);
            out.writeBoolean(pendingRepair != null);
            if (pendingRepair != null)
                pendingRepair.serialize(out);
            out.writeBoolean(false); // DSE's NodeSync validated it
            out.writeInt(header.sstableLevel);
            SerializationHeader.serializer.serialize(header.version, header.serializationHeader, out);
            out.writeBoolean(false); // DSE's zero copy
        }

        // the start of the layouts of DSE 6 and of 4.0 and later
        private static void serializeStart(CassandraStreamHeader header, DataOutputPlus out, int version) throws IOException
        {
            out.writeUTF(header.version.toString());
            out.writeUTF(header.version.format.name());

            out.writeLong(header.estimatedKeys);
            out.writeInt(header.sections.size());
            for (SSTableReader.PartitionPositionBounds section : header.sections)
            {
                out.writeLong(section.lowerPosition);
                out.writeLong(section.upperPosition);
            }
            CompressionInfo.serializer.serialize(header.compressionInfo, out, version);
        }

        private static Builder deserializeStart(DataInputPlus in, int version) throws IOException
        {
            String sstableVersionString = in.readUTF();
            String formatName = in.readUTF();
            SSTableFormat<?, ?> format = Objects.requireNonNull(DatabaseDescriptor.getSSTableFormats().get(formatName),
                                                                String.format("Unknown SSTable format '%s'", formatName));
            Version sstableVersion = format.getVersion(sstableVersionString);

            long estimatedKeys = in.readLong();
            int count = in.readInt();
            List<SSTableReader.PartitionPositionBounds> sections = new ArrayList<>(count);
            for (int k = 0; k < count; k++)
                sections.add(new SSTableReader.PartitionPositionBounds(in.readLong(), in.readLong()));
            CompressionInfo compressionInfo = CompressionInfo.serializer.deserialize(in, version);
            return builder().withSSTableVersion(sstableVersion)
                            .withEstimatedKeys(estimatedKeys)
                            .withSections(sections)
                            .withCompressionInfo(compressionInfo);
        }

        /**
         * Reads the manifest of DSE 6's zero-copy stream, which sends the sstable entire or as partial sstables, ranges
         * of its data with the other components entire, and the sstable's first key.
         */
        private void deserializeDseZeroCopy(DataInputPlus in, Version version, TableId tableId, Builder builder) throws IOException
        {
            SSTableFormat<?, ?> format = version.format;
            ComponentManifest entire = ComponentManifest.serializers.get(format.name()).deserialize(in, MessagingService.VERSION_3014);
            int count = in.readUnsignedVInt32();
            List<LinkedHashMap<Component, Long>> partialComponents = new ArrayList<>(count);
            for (int i = 0; i < count; i++)
            {
                LinkedHashMap<Component, Long> components = new LinkedHashMap<>();
                for (int j = in.readUnsignedVInt32(); j > 0; j--)
                {
                    Component component = Component.parse(in.readUTF(), format);
                    long start = in.readUnsignedVInt();
                    components.put(component, in.readUnsignedVInt() - start);
                }
                partialComponents.add(components);
            }
            if (count > 0 && !version.hasZeroCopyMetadata())
                throw new IOException("Partial sstables of version " + version + " can't keep their range of the data");
            List<DsePartialSSTable> partials = new ArrayList<>(count);
            for (LinkedHashMap<Component, Long> components : partialComponents)
                partials.add(new DsePartialSSTable(components, ZeroCopyMetadata.serializer.deserialize(in)));
            ByteBuffer firstKey = ByteBufferUtil.readWithVIntLength(in);

            ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(tableId);
            if (cfs == null)
                throw new IOException("Table " + tableId + " was dropped during streaming");
            builder.isEntireSSTable(true)
                   .withComponentManifest(entire)
                   .withDsePartialSSTables(partials)
                   .withFirstKey(cfs.getPartitioner().decorateKey(firstKey));
        }

        /**
         * Reads a header DSE 6 wrote (see {@link #serializePre40}) of a stream that {@code streamHeader} begins.
         *
         * @return the header, and {@code streamHeader} with the repair info
         */
        public Pair<CassandraStreamHeader, StreamMessageHeader> deserializePre40(DataInputPlus in, StreamMessageHeader streamHeader) throws IOException
        {
            Builder builder = deserializeStart(in, MessagingService.VERSION_3014);
            long repairedAt = in.readLong();
            TimeUUID pendingRepair = in.readBoolean() ? TimeUUID.deserialize(in) : null;
            in.readBoolean(); // DSE's NodeSync validated it
            builder.withSSTableLevel(in.readInt())
                   .withSerializationHeader(SerializationHeader.serializer.deserialize(builder.version, in))
                   .withTableId(streamHeader.tableId);
            if (in.readBoolean())
                deserializeDseZeroCopy(in, builder.version, streamHeader.tableId, builder);
            CassandraStreamHeader streamed = builder.build();
            return Pair.create(streamed, new StreamMessageHeader(streamHeader.tableId, streamHeader.sender, streamHeader.planId,
                                                                 streamHeader.sendByFollower, streamHeader.sessionIndex,
                                                                 streamHeader.sequenceNumber, repairedAt, pendingRepair));
        }

        public CassandraStreamHeader deserialize(DataInputPlus in, int version) throws IOException
        {
            return deserialize(in, version, tableId -> {
                ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(tableId);
                if (cfs != null)
                    return cfs.getPartitioner();

                return null;
            });
        }

        @VisibleForTesting
        public CassandraStreamHeader deserialize(DataInputPlus in, int version, Function<TableId, IPartitioner> partitionerMapper) throws IOException
        {
            Builder builder = deserializeStart(in, version);
            int sstableLevel = in.readInt();

            SerializationHeader.Component header =  SerializationHeader.serializer.deserialize(builder.version, in);

            TableId tableId = TableId.deserialize(in);
            boolean isEntireSSTable = in.readBoolean();
            ComponentManifest manifest = null;
            DecoratedKey firstKey = null;

            if (isEntireSSTable)
            {
                manifest = ComponentManifest.serializers.get(builder.version.format.name()).deserialize(in, version);
                ByteBuffer keyBuf = ByteBufferUtil.readWithVIntLength(in);
                IPartitioner partitioner = partitionerMapper.apply(tableId);
                if (partitioner == null)
                    throw new IllegalArgumentException(String.format("Could not determine partitioner for tableId %s", tableId));
                firstKey = partitioner.decorateKey(keyBuf);
            }

            return builder.withSSTableLevel(sstableLevel)
                          .withSerializationHeader(header)
                          .withComponentManifest(manifest)
                          .isEntireSSTable(isEntireSSTable)
                          .withFirstKey(firstKey)
                          .withTableId(tableId)
                          .build();
        }

        public long serializedSize(CassandraStreamHeader header, int version)
        {
            long size = 0;
            size += TypeSizes.sizeof(header.version.toString());
            size += TypeSizes.sizeof(header.version.format.name());
            size += TypeSizes.sizeof(header.estimatedKeys);

            size += TypeSizes.sizeof(header.sections.size());
            for (SSTableReader.PartitionPositionBounds section : header.sections)
            {
                size += TypeSizes.sizeof(section.lowerPosition);
                size += TypeSizes.sizeof(section.upperPosition);
            }

            size += CompressionInfo.serializer.serializedSize(header.compressionInfo, version);
            size += TypeSizes.sizeof(header.sstableLevel);

            size += SerializationHeader.serializer.serializedSize(header.version, header.serializationHeader);

            size += header.tableId.serializedSize();
            size += TypeSizes.sizeof(header.isEntireSSTable);

            if (header.isEntireSSTable)
            {
                size += ComponentManifest.serializers.get(header.version.format.name()).serializedSize(header.componentManifest, version);
                size += ByteBufferUtil.serializedSizeWithVIntLength(header.firstKey.getKey());
            }
            return size;
        }
    }

    /**
     * A partial sstable of a zero-copy stream of DSE 6.8 and 6.9: a range of the streamed sstable's data, which the
     * receiver keeps as an sstable of its own with the components streamed entire and {@link #metadata}, the slice's
     * metadata, in its stats.
     */
    public static final class DsePartialSSTable
    {
        // the lengths of the streamed parts of its components, in the stream's order
        public final LinkedHashMap<Component, Long> components;
        public final ZeroCopyMetadata metadata;

        public DsePartialSSTable(Map<Component, Long> components, ZeroCopyMetadata metadata)
        {
            this.components = new LinkedHashMap<>(components);
            this.metadata = metadata;
        }

        public long size()
        {
            long size = 0;
            for (long length : components.values())
                size += length;
            return size;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o) return true;
            if (!(o instanceof DsePartialSSTable)) return false;
            DsePartialSSTable that = (DsePartialSSTable) o;
            return components.equals(that.components) && metadata.equals(that.metadata);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(components, metadata);
        }

        @Override
        public String toString()
        {
            return "DsePartialSSTable{components=" + components + ", dataStart=" + metadata.dataStart + ", dataEnd=" + metadata.dataEnd + '}';
        }
    }

    public static final class Builder
    {
        private Version version;
        private long estimatedKeys;
        private List<SSTableReader.PartitionPositionBounds> sections;
        private CompressionInfo compressionInfo;
        private int sstableLevel;
        private SerializationHeader.Component serializationHeader;
        private ComponentManifest componentManifest;
        private List<DsePartialSSTable> dsePartialSSTables = Collections.emptyList();
        private boolean isEntireSSTable;
        private DecoratedKey firstKey;
        private TableId tableId;

        public Builder withSSTableVersion(Version version)
        {
            this.version = version;
            return this;
        }

        public Builder withSSTableLevel(int sstableLevel)
        {
            this.sstableLevel = sstableLevel;
            return this;
        }

        public Builder withEstimatedKeys(long estimatedKeys)
        {
            this.estimatedKeys = estimatedKeys;
            return this;
        }

        public Builder withSections(List<SSTableReader.PartitionPositionBounds> sections)
        {
            this.sections = sections;
            return this;
        }

        public Builder withCompressionInfo(CompressionInfo compressionInfo)
        {
            this.compressionInfo = compressionInfo;
            return this;
        }

        public Builder withSerializationHeader(SerializationHeader.Component header)
        {
            this.serializationHeader = header;
            return this;
        }

        public Builder withTableId(TableId tableId)
        {
            this.tableId = tableId;
            return this;
        }

        public Builder isEntireSSTable(boolean isEntireSSTable)
        {
            this.isEntireSSTable = isEntireSSTable;
            return this;
        }

        public Builder withComponentManifest(ComponentManifest componentManifest)
        {
            this.componentManifest = componentManifest;
            return this;
        }

        public Builder withDsePartialSSTables(List<DsePartialSSTable> dsePartialSSTables)
        {
            this.dsePartialSSTables = dsePartialSSTables;
            return this;
        }

        public Builder withFirstKey(DecoratedKey firstKey)
        {
            this.firstKey = firstKey;
            return this;
        }

        public CassandraStreamHeader build()
        {
            checkNotNull(version);
            checkNotNull(sections);
            checkNotNull(serializationHeader);
            checkNotNull(tableId);

            if (isEntireSSTable)
            {
                checkNotNull(componentManifest);
                checkNotNull(firstKey);
            }

            return new CassandraStreamHeader(this);
        }
    }
}
