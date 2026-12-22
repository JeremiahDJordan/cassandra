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

package org.apache.cassandra.transport.messages;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nullable;

import io.netty.buffer.ByteBuf;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.dht.ByteOrderedPartitioner;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.transport.CBCodec;
import org.apache.cassandra.transport.DataType;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.MD5Digest;
import org.apache.cassandra.utils.Pair;

/// Self-contained table and projection layout descriptor carried on [ResultMessage.TrieRows] whenever result
/// metadata is included (omitted when `SKIP_METADATA` matches `result_metadata_id`).
///
/// Describes the partitioner, full partition key schema, full clustering key schema (including reversal bits stripped
/// from standard `ResultMetadata`), and per-result-column projection slots. Static and regular projection slots do not
/// carry table-wide column indices so the descriptor remains invariant across `ALTER TABLE` on unprojected columns;
/// segments default to identity mapping (`trieColId == j` for the `j`-th static/regular slot) and carry an explicit
/// `trieColId -> resultSlot` remap only when [ResultMessage.TrieRows#SEGMENT_FLAG_HAS_COLUMN_REMAP] is set.
public final class TrieLayoutDescriptor
{
    public static final byte PARTITIONER_MURMUR3 = 0;
    public static final byte PARTITIONER_BYTE_ORDERED = 1;
    public static final byte PARTITIONER_RANDOM = 2;

    public static final byte SOURCE_PK_COMP = 0;
    public static final byte SOURCE_CK_COMP = 1;
    public static final byte SOURCE_STATIC_SIMPLE = 2;
    public static final byte SOURCE_STATIC_COMPLEX = 3;
    public static final byte SOURCE_REGULAR_SIMPLE = 4;
    public static final byte SOURCE_REGULAR_COMPLEX = 5;

    public static final byte COMPLEX_NONE = -1;
    public static final byte COMPLEX_MAP = 0;
    public static final byte COMPLEX_SET = 1;
    public static final byte COMPLEX_LIST = 2;
    public static final byte COMPLEX_UDT = 3;

    public static final CBCodec<TrieLayoutDescriptor> codec = new Codec();

    public static final class ClusteringComponent
    {
        public final AbstractType<?> baseType;
        public final boolean reversed;

        public ClusteringComponent(AbstractType<?> baseType, boolean reversed)
        {
            this.baseType = baseType;
            this.reversed = reversed;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof ClusteringComponent))
                return false;
            ClusteringComponent that = (ClusteringComponent) o;
            return reversed == that.reversed && Objects.equals(baseType, that.baseType);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(baseType, reversed);
        }
    }

    public static final class ProjectionSlot
    {
        public final byte sourceKind;
        /// Component position for `SOURCE_PK_COMP` and `SOURCE_CK_COMP`; `-1` for static and regular slots.
        public final int index;
        public final byte complexKind;
        @Nullable
        public final AbstractType<?> cellPathType;

        public ProjectionSlot(byte sourceKind, int index, byte complexKind, @Nullable AbstractType<?> cellPathType)
        {
            this.sourceKind = sourceKind;
            this.index = index;
            this.complexKind = complexKind;
            this.cellPathType = cellPathType;
        }

        public boolean isKeyComponent()
        {
            return sourceKind == SOURCE_PK_COMP || sourceKind == SOURCE_CK_COMP;
        }

        public boolean isComplex()
        {
            return sourceKind == SOURCE_STATIC_COMPLEX || sourceKind == SOURCE_REGULAR_COMPLEX;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof ProjectionSlot))
                return false;
            ProjectionSlot that = (ProjectionSlot) o;
            return sourceKind == that.sourceKind
                   && index == that.index
                   && complexKind == that.complexKind
                   && Objects.equals(cellPathType, that.cellPathType);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(sourceKind, index, complexKind, cellPathType);
        }
    }

    public final byte partitionerId;
    public final List<AbstractType<?>> partitionKeyTypes;
    public final List<ClusteringComponent> clusteringComponents;
    public final List<ProjectionSlot> projectionSlots;

    public TrieLayoutDescriptor(byte partitionerId,
                                List<AbstractType<?>> partitionKeyTypes,
                                List<ClusteringComponent> clusteringComponents,
                                List<ProjectionSlot> projectionSlots)
    {
        this.partitionerId = partitionerId;
        this.partitionKeyTypes = Collections.unmodifiableList(new ArrayList<>(partitionKeyTypes));
        this.clusteringComponents = Collections.unmodifiableList(new ArrayList<>(clusteringComponents));
        this.projectionSlots = Collections.unmodifiableList(new ArrayList<>(projectionSlots));
    }

    public static byte partitionerIdFor(IPartitioner partitioner)
    {
        if (partitioner instanceof Murmur3Partitioner)
            return PARTITIONER_MURMUR3;
        if (partitioner instanceof ByteOrderedPartitioner)
            return PARTITIONER_BYTE_ORDERED;
        if (partitioner instanceof RandomPartitioner)
            return PARTITIONER_RANDOM;
        return -1;
    }

    /// Builds a [TrieLayoutDescriptor] for `table` and `projectedColumns` (in result-set slot order).
    /// Returns `null` if the table partitioner or any column type is unsupported for native trie encoding.
    @Nullable
    public static TrieLayoutDescriptor from(TableMetadata table, List<ColumnMetadata> projectedColumns)
    {
        byte partId = partitionerIdFor(table.partitioner);
        if (partId < 0)
            return null;

        List<AbstractType<?>> pkTypes = new ArrayList<>(table.partitionKeyColumns().size());
        for (ColumnMetadata pk : table.partitionKeyColumns())
            pkTypes.add(pk.type);

        List<ClusteringComponent> ckComps = new ArrayList<>(table.clusteringColumns().size());
        for (ColumnMetadata ck : table.clusteringColumns())
        {
            if (ck.type instanceof ReversedType)
                ckComps.add(new ClusteringComponent(((ReversedType<?>) ck.type).baseType, true));
            else
                ckComps.add(new ClusteringComponent(ck.type, false));
        }

        List<ProjectionSlot> slots = new ArrayList<>(projectedColumns.size());
        for (int i = 0; i < projectedColumns.size(); i++)
        {
            ColumnMetadata col = projectedColumns.get(i);
            switch (col.kind)
            {
                case PARTITION_KEY:
                    slots.add(new ProjectionSlot(SOURCE_PK_COMP, col.position(), COMPLEX_NONE, null));
                    break;
                case CLUSTERING:
                    slots.add(new ProjectionSlot(SOURCE_CK_COMP, col.position(), COMPLEX_NONE, null));
                    break;
                case STATIC:
                    if (col.isComplex())
                    {
                        byte ck = complexKindFor(col.type);
                        AbstractType<?> pathType = cellPathTypeFor(col.type);
                        if (ck == COMPLEX_NONE || pathType == null)
                            return null;
                        slots.add(new ProjectionSlot(SOURCE_STATIC_COMPLEX, -1, ck, pathType));
                    }
                    else
                    {
                        slots.add(new ProjectionSlot(SOURCE_STATIC_SIMPLE, -1, COMPLEX_NONE, null));
                    }
                    break;
                case REGULAR:
                    if (col.isComplex())
                    {
                        byte ck = complexKindFor(col.type);
                        AbstractType<?> pathType = cellPathTypeFor(col.type);
                        if (ck == COMPLEX_NONE || pathType == null)
                            return null;
                        slots.add(new ProjectionSlot(SOURCE_REGULAR_COMPLEX, -1, ck, pathType));
                    }
                    else
                    {
                        slots.add(new ProjectionSlot(SOURCE_REGULAR_SIMPLE, -1, COMPLEX_NONE, null));
                    }
                    break;
                default:
                    return null;
            }
        }

        return new TrieLayoutDescriptor(partId, pkTypes, ckComps, slots);
    }

    private static byte complexKindFor(AbstractType<?> type)
    {
        if (type instanceof MapType)
            return COMPLEX_MAP;
        if (type instanceof SetType)
            return COMPLEX_SET;
        if (type instanceof ListType)
            return COMPLEX_LIST;
        if (type instanceof UserType)
            return COMPLEX_UDT;
        return COMPLEX_NONE;
    }

    @Nullable
    private static AbstractType<?> cellPathTypeFor(AbstractType<?> type)
    {
        if (type instanceof MapType)
            return ((MapType<?, ?>) type).getKeysType();
        if (type instanceof SetType)
            return ((SetType<?>) type).getElementsType();
        if (type instanceof ListType)
            return TimeUUIDType.instance;
        if (type instanceof UserType)
            return ShortType.instance;
        return null;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;
        if (!(o instanceof TrieLayoutDescriptor))
            return false;
        TrieLayoutDescriptor that = (TrieLayoutDescriptor) o;
        return partitionerId == that.partitionerId
               && partitionKeyTypes.equals(that.partitionKeyTypes)
               && clusteringComponents.equals(that.clusteringComponents)
               && projectionSlots.equals(that.projectionSlots);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(partitionerId, partitionKeyTypes, clusteringComponents, projectionSlots);
    }

    /// Computes a `result_metadata_id` for [ResultMessage.TrieRows] that covers both the base CQL
    /// `ResultMetadata` ID and this layout descriptor (partitioner, key types, clustering reversal bits,
    /// and projection slot kinds/complex types). Because this differs from the plain `PREPARED` ID, a
    /// client always receives the layout descriptor on its first `EXECUTE` even if it sends `SKIP_METADATA`,
    /// and any schema change altering key order or static/regular placement triggers `METADATA_CHANGED`.
    public MD5Digest computeResultMetadataId(@Nullable MD5Digest baseResultMetadataId)
    {
        MessageDigest md = MD5Digest.threadLocalMD5Digest();
        md.update((byte) ResultMessage.Kind.TRIE_ROWS.id);
        if (baseResultMetadataId != null)
            md.update(baseResultMetadataId.bytes);
        md.update(partitionerId);
        updateInt(md, partitionKeyTypes.size());
        for (int i = 0; i < partitionKeyTypes.size(); i++)
        {
            md.update(partitionKeyTypes.get(i).toString().getBytes(StandardCharsets.UTF_8));
            md.update((byte) 0);
        }
        updateInt(md, clusteringComponents.size());
        for (int i = 0; i < clusteringComponents.size(); i++)
        {
            ClusteringComponent cc = clusteringComponents.get(i);
            md.update(cc.baseType.toString().getBytes(StandardCharsets.UTF_8));
            md.update((byte) 0);
            md.update((byte) (cc.reversed ? 1 : 0));
        }
        updateInt(md, projectionSlots.size());
        for (int i = 0; i < projectionSlots.size(); i++)
        {
            ProjectionSlot slot = projectionSlots.get(i);
            md.update(slot.sourceKind);
            if (slot.isKeyComponent())
                updateInt(md, slot.index);
            if (slot.isComplex())
            {
                md.update(slot.complexKind);
                AbstractType<?> cellPath = slot.cellPathType != null ? slot.cellPathType : Int32Type.instance;
                md.update(cellPath.toString().getBytes(StandardCharsets.UTF_8));
                md.update((byte) 0);
            }
        }
        return MD5Digest.wrap(md.digest());
    }

    private static void updateInt(MessageDigest md, int v)
    {
        md.update((byte) (v >>> 24));
        md.update((byte) (v >>> 16));
        md.update((byte) (v >>> 8));
        md.update((byte) v);
    }

    private static final class Codec implements CBCodec<TrieLayoutDescriptor>
    {
        @Override
        public TrieLayoutDescriptor decode(ByteBuf body, ProtocolVersion version)
        {
            byte partId = body.readByte();
            if (partId < PARTITIONER_MURMUR3 || partId > PARTITIONER_RANDOM)
                throw new ProtocolException("Unsupported partitioner id in TRIE_ROWS layout: " + partId);

            int pkCount = TrieWireUtil.readUnsignedVInt32(body);
            List<AbstractType<?>> pkTypes = new ArrayList<>(Math.min(pkCount, body.readableBytes()));
            for (int i = 0; i < pkCount; i++)
                pkTypes.add(DataType.toType(DataType.codec.decodeOne(body, version)));

            int ckCount = TrieWireUtil.readUnsignedVInt32(body);
            List<ClusteringComponent> ckComps = new ArrayList<>(Math.min(ckCount, body.readableBytes()));
            for (int i = 0; i < ckCount; i++)
            {
                AbstractType<?> baseType = DataType.toType(DataType.codec.decodeOne(body, version));
                boolean reversed = body.readByte() != 0;
                ckComps.add(new ClusteringComponent(baseType, reversed));
            }

            int slotCount = TrieWireUtil.readUnsignedVInt32(body);
            List<ProjectionSlot> slots = new ArrayList<>(Math.min(slotCount, body.readableBytes()));
            for (int i = 0; i < slotCount; i++)
            {
                byte sourceKind = body.readByte();
                int idx = -1;
                byte complexKind = COMPLEX_NONE;
                AbstractType<?> cellPathType = null;
                if (sourceKind == SOURCE_PK_COMP || sourceKind == SOURCE_CK_COMP)
                {
                    idx = TrieWireUtil.readUnsignedVInt32(body);
                }
                else if (sourceKind == SOURCE_STATIC_COMPLEX || sourceKind == SOURCE_REGULAR_COMPLEX)
                {
                    complexKind = body.readByte();
                    cellPathType = DataType.toType(DataType.codec.decodeOne(body, version));
                }
                else if (sourceKind != SOURCE_STATIC_SIMPLE && sourceKind != SOURCE_REGULAR_SIMPLE)
                {
                    throw new ProtocolException("Invalid projection source kind in TRIE_ROWS layout: " + sourceKind);
                }
                slots.add(new ProjectionSlot(sourceKind, idx, complexKind, cellPathType));
            }

            return new TrieLayoutDescriptor(partId, pkTypes, ckComps, slots);
        }

        @Override
        public void encode(TrieLayoutDescriptor desc, ByteBuf dest, ProtocolVersion version)
        {
            dest.writeByte(desc.partitionerId);

            TrieWireUtil.writeUnsignedVInt32(desc.partitionKeyTypes.size(), dest);
            for (int i = 0; i < desc.partitionKeyTypes.size(); i++)
                DataType.codec.writeOne(DataType.fromType(desc.partitionKeyTypes.get(i), version), dest, version);

            TrieWireUtil.writeUnsignedVInt32(desc.clusteringComponents.size(), dest);
            for (int i = 0; i < desc.clusteringComponents.size(); i++)
            {
                ClusteringComponent cc = desc.clusteringComponents.get(i);
                DataType.codec.writeOne(DataType.fromType(cc.baseType, version), dest, version);
                dest.writeByte(cc.reversed ? 1 : 0);
            }

            TrieWireUtil.writeUnsignedVInt32(desc.projectionSlots.size(), dest);
            for (int i = 0; i < desc.projectionSlots.size(); i++)
            {
                ProjectionSlot slot = desc.projectionSlots.get(i);
                dest.writeByte(slot.sourceKind);
                if (slot.isKeyComponent())
                    TrieWireUtil.writeUnsignedVInt32(slot.index, dest);
                if (slot.isComplex())
                {
                    dest.writeByte(slot.complexKind);
                    Pair<DataType, Object> dt = DataType.fromType(slot.cellPathType != null ? slot.cellPathType : Int32Type.instance, version);
                    DataType.codec.writeOne(dt, dest, version);
                }
            }
        }

        @Override
        public int encodedSize(TrieLayoutDescriptor desc, ProtocolVersion version)
        {
            int size = 1; // partitionerId
            size += TrieWireUtil.sizeOfUnsignedVInt(desc.partitionKeyTypes.size());
            for (int i = 0; i < desc.partitionKeyTypes.size(); i++)
                size += DataType.codec.oneSerializedSize(DataType.fromType(desc.partitionKeyTypes.get(i), version), version);

            size += TrieWireUtil.sizeOfUnsignedVInt(desc.clusteringComponents.size());
            for (int i = 0; i < desc.clusteringComponents.size(); i++)
            {
                ClusteringComponent cc = desc.clusteringComponents.get(i);
                size += DataType.codec.oneSerializedSize(DataType.fromType(cc.baseType, version), version);
                size += 1;
            }

            size += TrieWireUtil.sizeOfUnsignedVInt(desc.projectionSlots.size());
            for (int i = 0; i < desc.projectionSlots.size(); i++)
            {
                ProjectionSlot slot = desc.projectionSlots.get(i);
                size += 1;
                if (slot.isKeyComponent())
                    size += TrieWireUtil.sizeOfUnsignedVInt(slot.index);
                if (slot.isComplex())
                {
                    size += 1;
                    Pair<DataType, Object> dt = DataType.fromType(slot.cellPathType != null ? slot.cellPathType : Int32Type.instance, version);
                    size += DataType.codec.oneSerializedSize(dt, version);
                }
            }
            return size;
        }
    }

    // Cassandra VIntCoding helpers over Netty ByteBuf (identical wire representation to VIntCoding).

    public static void writeUnsignedVInt(long value, ByteBuf dest)
    {
        TrieWireUtil.writeUnsignedVInt(value, dest);
    }

    public static void writeUnsignedVInt32(int value, ByteBuf dest)
    {
        TrieWireUtil.writeUnsignedVInt32(value, dest);
    }

    public static void writeSignedVInt(long value, ByteBuf dest)
    {
        TrieWireUtil.writeSignedVInt(value, dest);
    }

    public static long readUnsignedVInt(ByteBuf body)
    {
        return TrieWireUtil.readUnsignedVInt(body);
    }

    public static int readUnsignedVInt32(ByteBuf body)
    {
        return TrieWireUtil.readUnsignedVInt32(body);
    }

    public static long readSignedVInt(ByteBuf body)
    {
        return TrieWireUtil.readSignedVInt(body);
    }

    public static int sizeOfUnsignedVInt(long value)
    {
        return TrieWireUtil.sizeOfUnsignedVInt(value);
    }

    public static int sizeOfSignedVInt(long value)
    {
        return TrieWireUtil.sizeOfSignedVInt(value);
    }
}
