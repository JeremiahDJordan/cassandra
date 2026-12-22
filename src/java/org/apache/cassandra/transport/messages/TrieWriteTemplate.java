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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import javax.annotation.Nullable;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.netty.buffer.ByteBuf;
import org.agrona.collections.Object2IntHashMap;
import org.apache.cassandra.cql3.AbstractMarker;
import org.apache.cassandra.cql3.Attributes;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Constants;
import org.apache.cassandra.cql3.Lists;
import org.apache.cassandra.cql3.Maps;
import org.apache.cassandra.cql3.Operation;
import org.apache.cassandra.cql3.Operations;
import org.apache.cassandra.cql3.Sets;
import org.apache.cassandra.cql3.Term;
import org.apache.cassandra.cql3.UserTypes;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.StatementType;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.trie.TrieReadEligibility;
import org.apache.cassandra.transport.CBCodec;
import org.apache.cassandra.transport.CBUtil;
import org.apache.cassandra.transport.DataType;
import org.apache.cassandra.transport.ProtocolException;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.Pair;

/// Client-side write template attached to `PREPARE` responses (`PreparedMetadata` flag `0x10`) on `TRIE_FORMAT=1`
/// connections so drivers can encode eligible prepared `INSERT`, `UPDATE`, and `DELETE` statements directly into
/// `TRIE_MUTATION` (opcode 17) payloads without coordinator row reconstruction.
public final class TrieWriteTemplate
{
    public static final byte TEMPLATE_VERSION_1 = 1;

    public static final byte KIND_INSERT = 0;
    public static final byte KIND_UPDATE = 1;
    public static final byte KIND_DELETE = 2;

    public static final CBCodec<TrieWriteTemplate> codec = new Codec();

    private static final Cache<TableMetadata, Long> SCHEMA_FINGERPRINT_CACHE = Caffeine.newBuilder()
                                                                                       .weakKeys()
                                                                                       .build();

    public static final class ColumnBinding
    {
        public final String columnName;
        public final boolean isStatic;
        public final int trieColId;
        public final int bindIndex;
        public final byte complexKind;
        @Nullable
        public final AbstractType<?> cellPathType;
        public final AbstractType<?> valueType;
        public final boolean isDeletion;

        public ColumnBinding(String columnName,
                             boolean isStatic,
                             int trieColId,
                             int bindIndex,
                             byte complexKind,
                             @Nullable AbstractType<?> cellPathType,
                             AbstractType<?> valueType,
                             boolean isDeletion)
        {
            this.columnName = columnName;
            this.isStatic = isStatic;
            this.trieColId = trieColId;
            this.bindIndex = bindIndex;
            this.complexKind = complexKind;
            this.cellPathType = cellPathType;
            this.valueType = valueType;
            this.isDeletion = isDeletion;
        }

        public boolean isComplex()
        {
            return complexKind != TrieLayoutDescriptor.COMPLEX_NONE;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof ColumnBinding))
                return false;
            ColumnBinding that = (ColumnBinding) o;
            return isStatic == that.isStatic
                   && trieColId == that.trieColId
                   && bindIndex == that.bindIndex
                   && complexKind == that.complexKind
                   && isDeletion == that.isDeletion
                   && Objects.equals(columnName, that.columnName)
                   && Objects.equals(cellPathType, that.cellPathType)
                   && Objects.equals(valueType, that.valueType);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(columnName, isStatic, trieColId, bindIndex, complexKind, cellPathType, valueType, isDeletion);
        }
    }

    public final byte templateVersion;
    public final UUID tableId;
    public final long templateSchemaFingerprint;
    public final byte statementKind;
    public final int defaultTtl;
    public final byte partitionerId;
    public final int timestampBindIndex;
    public final int ttlBindIndex;
    public final List<AbstractType<?>> pkTypes;
    public final int[] pkBindIndexes;
    public final List<TrieLayoutDescriptor.ClusteringComponent> ckComponents;
    public final int[] ckBindIndexes;
    public final List<ColumnBinding> columnBindings;

    public TrieWriteTemplate(byte templateVersion,
                             UUID tableId,
                             long templateSchemaFingerprint,
                             byte statementKind,
                             int defaultTtl,
                             byte partitionerId,
                             int timestampBindIndex,
                             int ttlBindIndex,
                             List<AbstractType<?>> pkTypes,
                             int[] pkBindIndexes,
                             List<TrieLayoutDescriptor.ClusteringComponent> ckComponents,
                             int[] ckBindIndexes,
                             List<ColumnBinding> columnBindings)
    {
        this.templateVersion = templateVersion;
        this.tableId = tableId;
        this.templateSchemaFingerprint = templateSchemaFingerprint;
        this.statementKind = statementKind;
        this.defaultTtl = defaultTtl;
        this.partitionerId = partitionerId;
        this.timestampBindIndex = timestampBindIndex;
        this.ttlBindIndex = ttlBindIndex;
        this.pkTypes = Collections.unmodifiableList(new ArrayList<>(pkTypes));
        this.pkBindIndexes = pkBindIndexes.clone();
        this.ckComponents = Collections.unmodifiableList(new ArrayList<>(ckComponents));
        this.ckBindIndexes = ckBindIndexes.clone();
        this.columnBindings = Collections.unmodifiableList(new ArrayList<>(columnBindings));
    }

    public boolean isPartitionLevelDelete()
    {
        return statementKind == KIND_DELETE && ckBindIndexes.length == 0 && columnBindings.isEmpty();
    }

    public boolean isPointRowDelete()
    {
        return statementKind == KIND_DELETE && ckBindIndexes.length == ckComponents.size() && ckComponents.size() > 0 && columnBindings.isEmpty();
    }

    /// Computes a deterministic 64-bit fingerprint covering table identity, memtable class, `default_time_to_live`,
    /// primary key layout, and static/regular column numbering & types. Any schema or TTL change invalidates the
    /// template so `TRIE_MUTATION` returns `UNPREPARED`.
    public static long computeSchemaFingerprint(TableMetadata meta)
    {
        Long cached = SCHEMA_FINGERPRINT_CACHE.getIfPresent(meta);
        if (cached != null)
            return cached;
        long h = computeSchemaFingerprintUncached(meta);
        SCHEMA_FINGERPRINT_CACHE.put(meta, h);
        return h;
    }

    private static long computeSchemaFingerprintUncached(TableMetadata meta)
    {
        long h = 0xcbf29ce484222325L;
        h = mixLong(h, meta.id.asUUID().getMostSignificantBits());
        h = mixLong(h, meta.id.asUUID().getLeastSignificantBits());
        h = mixString(h, meta.keyspace);
        h = mixString(h, meta.name);
        h = mixString(h, meta.params.memtable.factory().getClass().getName());
        h = mixLong(h, meta.params.defaultTimeToLive);
        h = mixLong(h, meta.partitionKeyColumns().size());
        for (ColumnMetadata col : meta.partitionKeyColumns())
        {
            h = mixString(h, col.name.toCQLString());
            h = mixString(h, col.type.asCQL3Type().toString());
        }
        h = mixLong(h, meta.clusteringColumns().size());
        for (ColumnMetadata col : meta.clusteringColumns())
        {
            h = mixString(h, col.name.toCQLString());
            h = mixString(h, col.type.toString());
        }
        h = mixLong(h, meta.regularAndStaticColumns().statics.size());
        for (ColumnMetadata col : meta.regularAndStaticColumns().statics)
        {
            h = mixString(h, col.name.toCQLString());
            h = mixString(h, col.type.toString());
        }
        h = mixLong(h, meta.regularAndStaticColumns().regulars.size());
        for (ColumnMetadata col : meta.regularAndStaticColumns().regulars)
        {
            h = mixString(h, col.name.toCQLString());
            h = mixString(h, col.type.toString());
        }
        return h;
    }

    private static long mixLong(long h, long v)
    {
        h ^= v;
        h *= 0x100000001b3L;
        return h;
    }

    private static long mixString(long h, String s)
    {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        h = mixLong(h, bytes.length);
        for (int i = 0; i < bytes.length; i++)
        {
            h ^= (bytes[i] & 0xFFL);
            h *= 0x100000001b3L;
        }
        return h;
    }

    /// Attempts to build a [TrieWriteTemplate] for a prepared CQL statement. Returns `null` for any statement outside
    /// the supported subset (LWT, counters, virtual/system/views, non-TrieMemtable, range deletes, list index
    /// ops, collection append/discard, literals, functions, `IN` restrictions, or non-OSS50 key types).
    @Nullable
    public static TrieWriteTemplate tryBuild(CQLStatement statement)
    {
        if (!(statement instanceof ModificationStatement))
            return null;
        ModificationStatement mod = (ModificationStatement) statement;
        TableMetadata meta = mod.metadata();

        if (mod.hasConditions() || mod.isCounter() || mod.isView() || mod.isVirtual() || mod.requiresRead() || mod.hasSlices())
            return null;
        if (SchemaConstants.isSystemKeyspace(meta.keyspace))
            return null;
        if (!TrieReadEligibility.isWriteTableEligible(meta) || !TrieReadEligibility.hasExactOss50KeyTypes(meta))
            return null;

        byte partitionerId = TrieLayoutDescriptor.partitionerIdFor(meta.partitioner);
        if (partitionerId < 0)
            return null;

        StatementType stType = mod.statementType();
        byte stmtKind;
        if (stType == StatementType.INSERT)
            stmtKind = KIND_INSERT;
        else if (stType == StatementType.UPDATE)
            stmtKind = KIND_UPDATE;
        else if (stType == StatementType.DELETE)
            stmtKind = KIND_DELETE;
        else
            return null;

        Attributes attrs = mod.attributes();
        int tsBindIdx = -1;
        if (attrs.isTimestampSet())
        {
            Term tsTerm = attrs.timestampTerm();
            if (!(tsTerm instanceof AbstractMarker))
                return null;
            tsBindIdx = ((AbstractMarker) tsTerm).bindIndex();
        }
        int ttlBindIdx = -1;
        if (attrs.isTimeToLiveSet())
        {
            Term ttlTerm = attrs.timeToLiveTerm();
            if (!(ttlTerm instanceof AbstractMarker))
                return null;
            ttlBindIdx = ((AbstractMarker) ttlTerm).bindIndex();
        }

        StatementRestrictions restrictions = mod.getRestrictions();
        if (restrictions.hasNonPrimaryKeyRestrictions())
            return null;
        int[] pkBindIndexes = restrictions.extractSingleColumnEqBindIndexes(true);
        if (pkBindIndexes == null)
            return null;
        int[] ckBindIndexes = restrictions.extractSingleColumnEqBindIndexes(false);
        if (ckBindIndexes == null)
            return null;

        Operations ops = mod.operations();
        if (stmtKind == KIND_INSERT && ckBindIndexes.length != meta.clusteringColumns().size())
            return null;
        if (stmtKind == KIND_UPDATE && ops.appliesToRegularColumns() && ckBindIndexes.length != meta.clusteringColumns().size())
            return null;
        if (stmtKind == KIND_DELETE && !ops.regularOperations().isEmpty() && ckBindIndexes.length != meta.clusteringColumns().size())
            return null;
        if (stmtKind == KIND_DELETE && ops.appliesToStaticColumns() && ckBindIndexes.length != 0)
            return null;

        Object2IntHashMap<ColumnIdentifier> staticIds = TrieBackedRow.columnIdsMap(meta.regularAndStaticColumns().statics);
        Object2IntHashMap<ColumnIdentifier> regularIds = TrieBackedRow.columnIdsMap(meta.regularAndStaticColumns().regulars);

        List<ColumnBinding> bindings = new ArrayList<>();
        for (Operation op : ops)
        {
            ColumnBinding binding = buildColumnBinding(op, stmtKind, staticIds, regularIds);
            if (binding == null)
                return null;
            bindings.add(binding);
        }

        List<AbstractType<?>> pkTypes = new ArrayList<>(meta.partitionKeyColumns().size());
        for (ColumnMetadata col : meta.partitionKeyColumns())
            pkTypes.add(col.type);

        List<TrieLayoutDescriptor.ClusteringComponent> ckComponents = new ArrayList<>(meta.clusteringColumns().size());
        for (ColumnMetadata col : meta.clusteringColumns())
        {
            if (col.type instanceof ReversedType)
                ckComponents.add(new TrieLayoutDescriptor.ClusteringComponent(((ReversedType<?>) col.type).baseType, true));
            else
                ckComponents.add(new TrieLayoutDescriptor.ClusteringComponent(col.type, false));
        }

        return new TrieWriteTemplate(TEMPLATE_VERSION_1,
                                     meta.id.asUUID(),
                                     computeSchemaFingerprint(meta),
                                     stmtKind,
                                     meta.params.defaultTimeToLive,
                                     partitionerId,
                                     tsBindIdx,
                                     ttlBindIdx,
                                     pkTypes,
                                     pkBindIndexes,
                                     ckComponents,
                                     ckBindIndexes,
                                     bindings);
    }

    @Nullable
    private static ColumnBinding buildColumnBinding(Operation op,
                                                    byte stmtKind,
                                                    Object2IntHashMap<ColumnIdentifier> staticIds,
                                                    Object2IntHashMap<ColumnIdentifier> regularIds)
    {
        ColumnMetadata col = op.column;
        boolean isStatic = col.isStatic();
        int trieColId = isStatic ? staticIds.getValue(col.name) : regularIds.getValue(col.name);
        if (trieColId < 0)
            return null;

        byte complexKind = TrieLayoutDescriptor.COMPLEX_NONE;
        AbstractType<?> cellPathType = null;
        if (col.isComplex())
        {
            AbstractType<?> t = col.type;
            if (t instanceof MapType)
            {
                complexKind = TrieLayoutDescriptor.COMPLEX_MAP;
                cellPathType = ((MapType<?, ?>) t).getKeysType();
            }
            else if (t instanceof SetType)
            {
                complexKind = TrieLayoutDescriptor.COMPLEX_SET;
                cellPathType = ((SetType<?>) t).getElementsType();
            }
            else if (t instanceof ListType)
            {
                complexKind = TrieLayoutDescriptor.COMPLEX_LIST;
                cellPathType = TimeUUIDType.instance;
            }
            else if (t instanceof UserType)
            {
                complexKind = TrieLayoutDescriptor.COMPLEX_UDT;
                cellPathType = ShortType.instance;
            }
            else
            {
                return null;
            }
        }

        if (stmtKind == KIND_DELETE)
        {
            if (op instanceof Constants.Deleter)
            {
                return new ColumnBinding(col.name.toString(), isStatic, trieColId, -1, complexKind, cellPathType, col.type, true);
            }
            return null;
        }

        boolean supportedSetter = op instanceof Constants.Setter
                                  || op instanceof Maps.Setter
                                  || op instanceof Sets.Setter
                                  || op instanceof Lists.Setter
                                  || op instanceof UserTypes.Setter;
        if (!supportedSetter)
            return null;
        Term term = op.term();
        if (!(term instanceof AbstractMarker))
            return null;
        int bindIdx = ((AbstractMarker) term).bindIndex();
        return new ColumnBinding(col.name.toString(), isStatic, trieColId, bindIdx, complexKind, cellPathType, col.type, false);
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o)
            return true;
        if (!(o instanceof TrieWriteTemplate))
            return false;
        TrieWriteTemplate that = (TrieWriteTemplate) o;
        return templateVersion == that.templateVersion
               && templateSchemaFingerprint == that.templateSchemaFingerprint
               && statementKind == that.statementKind
               && defaultTtl == that.defaultTtl
               && partitionerId == that.partitionerId
               && timestampBindIndex == that.timestampBindIndex
               && ttlBindIndex == that.ttlBindIndex
               && Objects.equals(tableId, that.tableId)
               && Objects.equals(pkTypes, that.pkTypes)
               && Arrays.equals(pkBindIndexes, that.pkBindIndexes)
               && Objects.equals(ckComponents, that.ckComponents)
               && Arrays.equals(ckBindIndexes, that.ckBindIndexes)
               && Objects.equals(columnBindings, that.columnBindings);
    }

    @Override
    public int hashCode()
    {
        int result = Objects.hash(templateVersion, tableId, templateSchemaFingerprint, statementKind,
                                  defaultTtl, partitionerId, timestampBindIndex, ttlBindIndex,
                                  pkTypes, ckComponents, columnBindings);
        result = 31 * result + Arrays.hashCode(pkBindIndexes);
        result = 31 * result + Arrays.hashCode(ckBindIndexes);
        return result;
    }

    private static final class Codec implements CBCodec<TrieWriteTemplate>
    {
        @Override
        public TrieWriteTemplate decode(ByteBuf body, ProtocolVersion version)
        {
            byte tplVer = body.readByte();
            if (tplVer != TEMPLATE_VERSION_1)
                throw new ProtocolException("Unsupported TrieWriteTemplate version: " + tplVer);
            long msb = body.readLong();
            long lsb = body.readLong();
            UUID tableId = new UUID(msb, lsb);
            long fingerprint = body.readLong();
            byte stmtKind = body.readByte();
            int defaultTtl = TrieLayoutDescriptor.readUnsignedVInt32(body);
            byte partitionerId = body.readByte();
            int tsBindIdx = (int) TrieLayoutDescriptor.readSignedVInt(body);
            int ttlBindIdx = (int) TrieLayoutDescriptor.readSignedVInt(body);

            int pkCount = TrieLayoutDescriptor.readUnsignedVInt32(body);
            List<AbstractType<?>> pkTypes = new ArrayList<>(pkCount);
            int[] pkBindIndexes = new int[pkCount];
            for (int i = 0; i < pkCount; i++)
            {
                pkTypes.add(DataType.toType(DataType.codec.decodeOne(body, version)));
                pkBindIndexes[i] = (int) TrieLayoutDescriptor.readSignedVInt(body);
            }

            int ckCount = TrieLayoutDescriptor.readUnsignedVInt32(body);
            List<TrieLayoutDescriptor.ClusteringComponent> ckComponents = new ArrayList<>(ckCount);
            for (int i = 0; i < ckCount; i++)
            {
                AbstractType<?> baseType = DataType.toType(DataType.codec.decodeOne(body, version));
                boolean reversed = body.readByte() != 0;
                ckComponents.add(new TrieLayoutDescriptor.ClusteringComponent(baseType, reversed));
            }
            int ckBindCount = TrieLayoutDescriptor.readUnsignedVInt32(body);
            int[] ckBindIndexes = new int[ckBindCount];
            for (int i = 0; i < ckBindCount; i++)
                ckBindIndexes[i] = (int) TrieLayoutDescriptor.readSignedVInt(body);

            int colCount = TrieLayoutDescriptor.readUnsignedVInt32(body);
            List<ColumnBinding> colBindings = new ArrayList<>(colCount);
            for (int i = 0; i < colCount; i++)
            {
                byte flags = body.readByte();
                boolean isStatic = (flags & 0x01) != 0;
                boolean isDeletion = (flags & 0x02) != 0;
                String colName = CBUtil.readString(body);
                int trieColId = TrieLayoutDescriptor.readUnsignedVInt32(body);
                int bindIdx = (int) TrieLayoutDescriptor.readSignedVInt(body);
                byte complexKind = body.readByte();
                AbstractType<?> cellPathType = complexKind != TrieLayoutDescriptor.COMPLEX_NONE
                                               ? DataType.toType(DataType.codec.decodeOne(body, version))
                                               : null;
                AbstractType<?> valueType = DataType.toType(DataType.codec.decodeOne(body, version));
                colBindings.add(new ColumnBinding(colName, isStatic, trieColId, bindIdx, complexKind, cellPathType, valueType, isDeletion));
            }

            return new TrieWriteTemplate(tplVer, tableId, fingerprint, stmtKind, defaultTtl, partitionerId,
                                         tsBindIdx, ttlBindIdx, pkTypes, pkBindIndexes, ckComponents, ckBindIndexes, colBindings);
        }

        @Override
        public void encode(TrieWriteTemplate t, ByteBuf dest, ProtocolVersion version)
        {
            dest.writeByte(t.templateVersion);
            dest.writeLong(t.tableId.getMostSignificantBits());
            dest.writeLong(t.tableId.getLeastSignificantBits());
            dest.writeLong(t.templateSchemaFingerprint);
            dest.writeByte(t.statementKind);
            TrieLayoutDescriptor.writeUnsignedVInt32(t.defaultTtl, dest);
            dest.writeByte(t.partitionerId);
            TrieLayoutDescriptor.writeSignedVInt(t.timestampBindIndex, dest);
            TrieLayoutDescriptor.writeSignedVInt(t.ttlBindIndex, dest);

            TrieLayoutDescriptor.writeUnsignedVInt32(t.pkTypes.size(), dest);
            for (int i = 0; i < t.pkTypes.size(); i++)
            {
                DataType.codec.writeOne(DataType.fromType(t.pkTypes.get(i), version), dest, version);
                TrieLayoutDescriptor.writeSignedVInt(t.pkBindIndexes[i], dest);
            }

            TrieLayoutDescriptor.writeUnsignedVInt32(t.ckComponents.size(), dest);
            for (int i = 0; i < t.ckComponents.size(); i++)
            {
                TrieLayoutDescriptor.ClusteringComponent cc = t.ckComponents.get(i);
                DataType.codec.writeOne(DataType.fromType(cc.baseType, version), dest, version);
                dest.writeByte(cc.reversed ? 1 : 0);
            }
            TrieLayoutDescriptor.writeUnsignedVInt32(t.ckBindIndexes.length, dest);
            for (int i = 0; i < t.ckBindIndexes.length; i++)
                TrieLayoutDescriptor.writeSignedVInt(t.ckBindIndexes[i], dest);

            TrieLayoutDescriptor.writeUnsignedVInt32(t.columnBindings.size(), dest);
            for (int i = 0; i < t.columnBindings.size(); i++)
            {
                ColumnBinding cb = t.columnBindings.get(i);
                byte flags = (byte) ((cb.isStatic ? 0x01 : 0) | (cb.isDeletion ? 0x02 : 0));
                dest.writeByte(flags);
                CBUtil.writeString(cb.columnName, dest);
                TrieLayoutDescriptor.writeUnsignedVInt32(cb.trieColId, dest);
                TrieLayoutDescriptor.writeSignedVInt(cb.bindIndex, dest);
                dest.writeByte(cb.complexKind);
                if (cb.complexKind != TrieLayoutDescriptor.COMPLEX_NONE)
                    DataType.codec.writeOne(DataType.fromType(cb.cellPathType, version), dest, version);
                DataType.codec.writeOne(DataType.fromType(cb.valueType, version), dest, version);
            }
        }

        @Override
        public int encodedSize(TrieWriteTemplate t, ProtocolVersion version)
        {
            int size = 1 + 16 + 8 + 1
                       + TrieLayoutDescriptor.sizeOfUnsignedVInt(t.defaultTtl)
                       + 1
                       + TrieLayoutDescriptor.sizeOfSignedVInt(t.timestampBindIndex)
                       + TrieLayoutDescriptor.sizeOfSignedVInt(t.ttlBindIndex);

            size += TrieLayoutDescriptor.sizeOfUnsignedVInt(t.pkTypes.size());
            for (int i = 0; i < t.pkTypes.size(); i++)
            {
                size += DataType.codec.oneSerializedSize(DataType.fromType(t.pkTypes.get(i), version), version);
                size += TrieLayoutDescriptor.sizeOfSignedVInt(t.pkBindIndexes[i]);
            }

            size += TrieLayoutDescriptor.sizeOfUnsignedVInt(t.ckComponents.size());
            for (int i = 0; i < t.ckComponents.size(); i++)
            {
                TrieLayoutDescriptor.ClusteringComponent cc = t.ckComponents.get(i);
                size += DataType.codec.oneSerializedSize(DataType.fromType(cc.baseType, version), version) + 1;
            }
            size += TrieLayoutDescriptor.sizeOfUnsignedVInt(t.ckBindIndexes.length);
            for (int i = 0; i < t.ckBindIndexes.length; i++)
                size += TrieLayoutDescriptor.sizeOfSignedVInt(t.ckBindIndexes[i]);

            size += TrieLayoutDescriptor.sizeOfUnsignedVInt(t.columnBindings.size());
            for (int i = 0; i < t.columnBindings.size(); i++)
            {
                ColumnBinding cb = t.columnBindings.get(i);
                size += 1
                        + CBUtil.sizeOfString(cb.columnName)
                        + TrieLayoutDescriptor.sizeOfUnsignedVInt(cb.trieColId)
                        + TrieLayoutDescriptor.sizeOfSignedVInt(cb.bindIndex)
                        + 1;
                if (cb.complexKind != TrieLayoutDescriptor.COMPLEX_NONE)
                {
                    Pair<DataType, Object> pathDt = DataType.fromType(cb.cellPathType, version);
                    size += DataType.codec.oneSerializedSize(pathDt, version);
                }
                size += DataType.codec.oneSerializedSize(DataType.fromType(cb.valueType, version), version);
            }
            return size;
        }
    }
}
