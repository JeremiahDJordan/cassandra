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
package org.apache.cassandra.db;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableList;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.utils.Invariants;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.UnfilteredSerializer;
import org.apache.cassandra.exceptions.InvalidColumnTypeException;
import org.apache.cassandra.exceptions.UnknownColumnException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.metadata.IMetadataComponentSerializer;
import org.apache.cassandra.io.sstable.metadata.MetadataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.Dse51ColumnTypes;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.AbstractTypeSerializer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.btree.BTree;

public class SerializationHeader
{
    private final static Logger logger = LoggerFactory.getLogger(SerializationHeader.class);

    public static final Serializer serializer = new Serializer();

    private final boolean isForSSTable;

    private final AbstractType<?> keyType;
    private final AbstractType<?>[] clusteringTypes;

    private final RegularAndStaticColumns columns;
    private final EncodingStats stats;

    private final Map<ByteBuffer, AbstractType<?>> typeMap;

    private final boolean columnsMayChanged;
    // the columns whose type in an sstable's header is a frozen UDT with fewer fields than the schema's, with that type
    @Nullable
    private final Map<ByteBuffer, ColumnMetadata> udtColumnsAsWritten;

    /**
     * LIVE is written as readers with 32-bit local deletion times write it, for an sstable of a version that has them
     * ({@link #forSSTableVersion}).
     */
    private final boolean signedLiveDeletionTime;

    private volatile DropTimes dropTimes;

    private SerializationHeader(boolean isForSSTable,
                                AbstractType<?> keyType,
                                AbstractType<?>[] clusteringTypes,
                                RegularAndStaticColumns columns,
                                EncodingStats stats,
                                Map<ByteBuffer, AbstractType<?>> typeMap)
    {
        this(isForSSTable, keyType, clusteringTypes, columns, stats, typeMap, true);
    }

    private SerializationHeader(boolean isForSSTable,
                                AbstractType<?> keyType,
                                AbstractType<?>[] clusteringTypes,
                                RegularAndStaticColumns columns,
                                EncodingStats stats,
                                Map<ByteBuffer, AbstractType<?>> typeMap,
                                boolean columnsMayChanged)
    {
        this(isForSSTable, keyType, clusteringTypes, columns, stats, typeMap, columnsMayChanged, null, false);
    }

    private SerializationHeader(boolean isForSSTable,
                                AbstractType<?> keyType,
                                AbstractType<?>[] clusteringTypes,
                                RegularAndStaticColumns columns,
                                EncodingStats stats,
                                Map<ByteBuffer, AbstractType<?>> typeMap,
                                boolean columnsMayChanged,
                                @Nullable Map<ByteBuffer, ColumnMetadata> udtColumnsAsWritten,
                                boolean signedLiveDeletionTime)
    {
        this.isForSSTable = isForSSTable;
        this.keyType = keyType;
        this.clusteringTypes = clusteringTypes;
        this.columns = columns;
        this.stats = stats;
        this.typeMap = typeMap;
        this.columnsMayChanged = columnsMayChanged;
        this.udtColumnsAsWritten = udtColumnsAsWritten;
        this.signedLiveDeletionTime = signedLiveDeletionTime;
    }

    public static SerializationHeader makeWithoutStats(TableMetadata metadata)
    {
        return new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), EncodingStats.NO_STATS);
    }

    public static SerializationHeader make(TableMetadata metadata, Collection<SSTableReader> sstables)
    {
        // The serialization header has to be computed before the start of compaction (since it's used to write)
        // the result. This means that when compacting multiple sources, we won't have perfectly accurate stats
        // (for EncodingStats) since compaction may delete, purge and generally merge rows in unknown ways. This is
        // kind of ok because those stats are only used for optimizing the underlying storage format and so we
        // just have to strive for as good as possible. Currently, we stick to a relatively naive merge of existing
        // global stats because it's simple and probably good enough in most situation but we could probably
        // improve our margin of inaccuracy through the use of more fine-grained stats in the future.
        // Note however that to avoid seeing our accuracy degrade through successive compactions, we don't base
        // our stats merging on the compacted files headers, which as we just said can be somewhat inaccurate,
        // but rather on their stats stored in StatsMetadata that are fully accurate.
        EncodingStats.Collector stats = new EncodingStats.Collector();
        RegularAndStaticColumns.Builder columns = RegularAndStaticColumns.builder();
        Collection<SSTableReader> ordered = orderByDescendingGeneration(sstables);
        // Even the most recent sstable's header can have an earlier type of a column (see Component.toHeader), so a
        // merge stores each column under the schema's version of it.
        boolean merging = ordered.size() > 1;
        // We need to order the SSTables by descending generation to be sure that we use latest column metadata.
        for (SSTableReader sstable : ordered)
        {
            stats.updateTimestamp(sstable.getMinTimestamp());
            stats.updateLocalDeletionTime(sstable.getMinLocalDeletionTime());
            stats.updateTTL(sstable.getMinTTL());
            for (ColumnMetadata column : sstable.header.columns())
            {
                // no cell of a deprecated system column survives a read, so the result doesn't need the column
                if (!isDeprecatedSystemColumn(metadata, column))
                    columns.add(merging ? schemaVersion(metadata, column) : column);
            }
        }
        return new SerializationHeader(true, metadata, columns.build(), stats.get());
    }

    /**
     * The header of an sstable written with {@code columns}, such as by a flush. A deprecated system column is left
     * out, as in {@link #make(TableMetadata, Collection)}.
     */
    public static SerializationHeader make(TableMetadata metadata, RegularAndStaticColumns columns, EncodingStats stats, boolean columnsMayChanged)
    {
        RegularAndStaticColumns written = columns;
        for (ColumnMetadata column : columns)
        {
            if (isDeprecatedSystemColumn(metadata, column))
                written = written.without(column);
        }
        return new SerializationHeader(true, metadata, written, stats, columnsMayChanged);
    }

    public static SerializationHeader make(TableMetadata metadata, RegularAndStaticColumns columns, EncodingStats stats)
    {
        return make(metadata, columns, stats, true);
    }

    private static boolean isDeprecatedSystemColumn(TableMetadata metadata, ColumnMetadata column)
    {
        // not checked against the columns: the metadata of a trie memtable's flush has its dropped columns as columns
        if (!SchemaConstants.isLocalSystemKeyspace(metadata.keyspace))
            return false;
        DroppedColumn dropped = metadata.droppedColumns.get(column.name.bytes);
        return dropped != null && dropped.droppedTime == Long.MAX_VALUE;
    }

    /**
     * The schema's version of an sstable header column: the live column or its drop record, whose type can read every
     * earlier one. {@code column} itself if there is none or it differs in kind or complexity.
     */
    private static ColumnMetadata schemaVersion(TableMetadata metadata, ColumnMetadata column)
    {
        ColumnMetadata current = metadata.getColumn(column.name);
        if (current == null || current.kind != column.kind)
            current = metadata.getDroppedColumn(column.name.bytes, column.isStatic());
        return current != null && current.kind == column.kind && current.isComplex() == column.isComplex() ? current : column;
    }

    private static Collection<SSTableReader> orderByDescendingGeneration(Collection<SSTableReader> sstables)
    {
        if (sstables.size() < 2)
            return sstables;

        List<SSTableReader> readers = new ArrayList<>(sstables);
        readers.sort(SSTableReader.idReverseComparator);
        return readers;
    }

    public SerializationHeader(boolean isForSSTable,
                               TableMetadata metadata,
                               RegularAndStaticColumns columns,
                               EncodingStats stats,
                               boolean columnsMayChanged)
    {
        this(isForSSTable,
             metadata.partitionKeyType,
             metadata.comparator.subtypes(),
             columns,
             stats,
             null,
             columnsMayChanged);
    }

    public SerializationHeader(boolean isForSSTable,
                               TableMetadata metadata,
                               RegularAndStaticColumns columns,
                               EncodingStats stats)
    {
        this(isForSSTable,
             metadata.partitionKeyType,
             metadata.comparator.subtypes(),
             columns,
             stats,
             null,
             true);
    }

    /**
     * A header for messaging at {@code version}: at a pre-4.0 version (DSE modes only) one that refuses
     * a local deletion time past 2038 as it writes it ({@link #withPre40DeletionTimeCheck}).
     */
    public static SerializationHeader forMessaging(TableMetadata metadata,
                                                   RegularAndStaticColumns columns,
                                                   EncodingStats stats,
                                                   int version)
    {
        return DseCompat.isPre40Layout(version)
               ? new Pre40SerializationHeader(metadata.partitionKeyType, metadata.comparator.subtypes(), columns, stats,
                                              null, version)
               : new SerializationHeader(false, metadata, columns, stats);
    }

    public RegularAndStaticColumns columns()
    {
        return columns;
    }

    /**
     * This header for the rows of an sstable of {@code version}: for a version with 32-bit local deletion times (big
     * {@code nb} and earlier, bti {@code cc} and earlier), one that writes LIVE with the local deletion time
     * {@code Integer.MAX_VALUE} their readers take for LIVE.
     */
    public SerializationHeader forSSTableVersion(Version version)
    {
        // a header of another version's writer (a scrub, a stream) does not carry its encoding over
        boolean signed = isForSSTable && !version.hasUIntDeletionTime();
        if (signed == signedLiveDeletionTime)
            return this;
        return new SerializationHeader(isForSSTable, keyType, clusteringTypes, columns, stats, typeMap,
                                       columnsMayChanged, udtColumnsAsWritten, signed);
    }

    /**
     * Whether a column of this header has a drop record in {@code metadata} with a drop time at or after
     * {@code timestamp}, so that data at or after {@code timestamp} can be data of a dropped column that the drop
     * removes.
     */
    public boolean hasColumnDroppedAtOrAfter(TableMetadata metadata, long timestamp)
    {
        DropTimes times = dropTimes(metadata);
        return times != null && times.latest >= timestamp;
    }

    /**
     * Whether a column of this header that {@code filter} does not fetch, although it fetches all columns, has a drop
     * record in {@code metadata} with a drop time before {@code timestamp}, so that data at or before
     * {@code timestamp} can have cells of it that are newer than the drop.
     */
    public boolean hasDroppedColumnNotFetched(TableMetadata metadata, long timestamp, ColumnFilter filter)
    {
        DropTimes times = dropTimes(metadata);
        if (times == null || times.earliest >= timestamp)
            return false;

        for (int i = 0; i < times.columns.length; i++)
        {
            ColumnMetadata column = times.columns[i];
            if (times.droppedTimes[i] < timestamp
                && filter.fetchesAllColumns(column.isStatic())
                && !filter.fetchedColumns().contains(column))
                return true;
        }
        return false;
    }

    /**
     * The drop times of the columns of this header that have a drop record in {@code metadata}, or null if there are
     * none. Computed once for each table metadata instance.
     */
    private DropTimes dropTimes(TableMetadata metadata)
    {
        if (metadata.droppedColumns.isEmpty())
            return null;

        DropTimes times = dropTimes;
        if (times == null || times.metadata != metadata)
            dropTimes = times = new DropTimes(metadata, columns);
        return times.any ? times : null;
    }

    private static final class DropTimes
    {
        final TableMetadata metadata;
        final boolean any;
        final ColumnMetadata[] columns;
        final long[] droppedTimes;
        final long earliest;
        final long latest;

        DropTimes(TableMetadata metadata, RegularAndStaticColumns columns)
        {
            List<ColumnMetadata> withDrop = new ArrayList<>();
            for (ColumnMetadata column : columns)
            {
                if (metadata.droppedColumns.containsKey(column.name.bytes))
                    withDrop.add(column);
            }

            this.metadata = metadata;
            this.any = !withDrop.isEmpty();
            this.columns = withDrop.toArray(new ColumnMetadata[0]);
            this.droppedTimes = new long[this.columns.length];
            long earliest = Long.MAX_VALUE;
            long latest = Long.MIN_VALUE;
            for (int i = 0; i < this.columns.length; i++)
            {
                droppedTimes[i] = metadata.droppedColumns.get(this.columns[i].name.bytes).droppedTime;
                earliest = Math.min(earliest, droppedTimes[i]);
                latest = Math.max(latest, droppedTimes[i]);
            }
            this.earliest = earliest;
            this.latest = latest;
        }
    }

    public boolean hasStatic()
    {
        return !columns.statics.isEmpty();
    }

    public boolean isForSSTable()
    {
        return isForSSTable;
    }

    public boolean columnsMayChanged()
    {
        return columnsMayChanged;
    }

    public EncodingStats stats()
    {
        return stats;
    }

    public SerializationHeader withStats(EncodingStats stats)
    {
        return new SerializationHeader(isForSSTable, keyType, clusteringTypes, columns, stats, typeMap, columnsMayChanged,
                                       udtColumnsAsWritten, signedLiveDeletionTime);
    }

    public AbstractType<?> keyType()
    {
        return keyType;
    }

    /** Shared with {@link ClusteringComparator#subtypes()}, or owned when deserialized; must not be mutated. */
    public AbstractType<?>[] clusteringTypes()
    {
        return clusteringTypes;
    }

    public Columns columns(boolean isStatic)
    {
        return isStatic ? columns.statics : columns.regulars;
    }

    public AbstractType<?> getType(ColumnMetadata column)
    {
        return typeMap == null ? column.type : typeMap.get(column.name.bytes);
    }

    /**
     * Whether {@link #columnAsWritten} gives some column another type.
     */
    public boolean hasUdtColumnsAsWritten()
    {
        return udtColumnsAsWritten != null;
    }

    /**
     * In the DSE 6 modes, {@code column} with the type this sstable header records for it if that is a frozen UDT with
     * fewer fields than the schema's; {@code column} itself otherwise, and for a dropped column.
     */
    public ColumnMetadata columnAsWritten(ColumnMetadata column)
    {
        if (udtColumnsAsWritten == null || column.isDropped())
            return column;
        ColumnMetadata asWritten = udtColumnsAsWritten.get(column.name.bytes);
        return asWritten == null ? column : asWritten;
    }

    public void writeTimestamp(long timestamp, DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt(timestamp - stats.minTimestamp);
    }

    /**
     * This messaging header, refusing a local deletion time past 2038 as it writes it
     * ({@link UnfilteredSerializer#checkPre40DeletionTime}): for what is serialized at the pre-4.0 {@code version}.
     */
    public SerializationHeader withPre40DeletionTimeCheck(int version)
    {
        assert !isForSSTable;
        if (this instanceof Pre40SerializationHeader && ((Pre40SerializationHeader) this).version == version)
            return this;
        return new Pre40SerializationHeader(keyType, clusteringTypes, columns, stats, typeMap, version);
    }

    private static final class Pre40SerializationHeader extends SerializationHeader
    {
        private final int version;

        private Pre40SerializationHeader(AbstractType<?> keyType,
                                         AbstractType<?>[] clusteringTypes,
                                         RegularAndStaticColumns columns,
                                         EncodingStats stats,
                                         Map<ByteBuffer, AbstractType<?>> typeMap,
                                         int version)
        {
            super(false, keyType, clusteringTypes, columns, stats, typeMap);
            this.version = version;
        }

        @Override
        public void writeLocalDeletionTime(long localDeletionTime, DataOutputPlus out) throws IOException
        {
            UnfilteredSerializer.checkPre40DeletionTime(localDeletionTime, version);
            super.writeLocalDeletionTime(localDeletionTime, out);
        }
    }

    public void writeLocalDeletionTime(long localDeletionTime, DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32((int) (localDeletionTime - stats.minLocalDeletionTime));
    }

    public void writeTTL(int ttl, DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32(ttl - stats.minTTL);
    }

    public void writeDeletionTime(DeletionTime dt, DataOutputPlus out) throws IOException
    {
        writeTimestamp(dt.markedForDeleteAt(), out);
        // LIVE DeletionTime has localDeletionTime=Long.MAX_VALUE which overflows the 32-bit delta encoding
        // (Long.MAX_VALUE - minLocalDeletionTime doesn't fit in an int). Write a zero delta instead;
        // the read side recognizes LIVE by markedForDeleteAt == Long.MIN_VALUE.
        if (dt.isLive())
        {
            if (signedLiveDeletionTime)
                out.writeUnsignedVInt32(pre40LiveLocalDeletionTimeDelta());
            else
                writeLocalDeletionTime(stats.minLocalDeletionTime, out);
        }
        else
        {
            writeLocalDeletionTime(dt.localDeletionTime(), out);
        }
    }

    /**
     * Writes {@code dt} as {@link #writeDeletionTime(DeletionTime, DataOutputPlus)} does, but for a LIVE deletion
     * time that a reader with 32-bit local deletion times may read ({@link #isFor32BitReader}): DataStax and Apache
     * Cassandra 4.0 and 4.1, DSE 5.1, 6.8 and 6.9, and their sstables. Like Cassandra 3.x, such a reader reads the
     * local deletion time as a 32-bit delta from the header's minimum and takes a deletion time for LIVE only when
     * that time is {@code Integer.MAX_VALUE}: LIVE is written with the delta that decodes to it, as those releases
     * write it. With the zero delta of the default encoding it reads LIVE as a deletion at {@code Long.MIN_VALUE},
     * which its row builder drops, but the row layout writes one for every complex column of a row as soon as one of
     * them has a complex deletion, so the bytes and digests would no longer match those of the data it writes. This
     * software reads both encodings as LIVE ({@link #readDeletionTime}). Readers with unsigned int deletion times
     * keep the default encoding.
     *
     * @param version the messaging version {@code dt} is serialized at
     */
    public void writeDeletionTime(DeletionTime dt, DataOutputPlus out, int version) throws IOException
    {
        if (dt.isLive() && isFor32BitReader(version))
        {
            writeTimestamp(dt.markedForDeleteAt(), out);
            out.writeUnsignedVInt32(pre40LiveLocalDeletionTimeDelta(version));
        }
        else
        {
            writeDeletionTime(dt, out);
        }
    }

    /**
     * True for a messaging version without extended deletion times, and for an sstable written for DSE 6. The header
     * of an sstable with 32-bit deletion times writes LIVE so too (see {@link #forSSTableVersion}).
     */
    private boolean isFor32BitReader(int version)
    {
        if (isForSSTable)
            return DseCompat.writesForDse6();
        return !MessagingService.Version.supportsExtendedDeletionTime(version);
    }

    /**
     * The delta a 32-bit reader adds to the header's minimum local deletion time to get {@code Integer.MAX_VALUE}, in
     * 32-bit arithmetic as Cassandra 3.x computes it. The minimum fits in 32 bits, since the modes that write for such
     * readers cap deletion times at 2038; in a DSE compatibility mode a minimum past 2038 is refused as such a
     * deletion time is ({@link UnfilteredSerializer#checkPre40DeletionTime}, and for an sstable
     * {@link #checkDse6SSTableDeletionTime}), whether or not assertions are enabled. The minimum is never
     * {@link Cell#NO_DELETION_TIME}, which those checks let through: {@link EncodingStats} stores its epoch instead.
     */
    private int pre40LiveLocalDeletionTimeDelta(int version)
    {
        if (isForSSTable)
        {
            if (DseCompat.writesForDse6())
                checkDse6SSTableDeletionTime(stats.minLocalDeletionTime);
        }
        else if (DseCompat.enabled())
        {
            UnfilteredSerializer.checkPre40DeletionTime(stats.minLocalDeletionTime, version);
        }
        return pre40LiveLocalDeletionTimeDelta();
    }

    /**
     * Computed in 32 bits as a 32-bit reader adds it, so a minimum outside
     * {@code [0, Integer.MAX_VALUE]} (CASSANDRA-14092 data) wraps as the reader's sum does.
     */
    private int pre40LiveLocalDeletionTimeDelta()
    {
        return Integer.MAX_VALUE - (int) stats.minLocalDeletionTime;
    }

    /**
     * Fails the write of a DSE 6 sstable (32-bit deletion times) with a deletion time past 2038; never fires, as
     * the DSE modes cap deletion times as {@code HCD_1} does.
     */
    private static void checkDse6SSTableDeletionTime(long localDeletionTime)
    {
        if (localDeletionTime > CellData.MAX_DELETION_TIME_2038_LEGACY_CAP
            && localDeletionTime != Cell.NO_DELETION_TIME)
            throw new IllegalStateException("DSE 6 compatibility mode: local deletion time " + localDeletionTime +
                                            " is past 2038 and cannot be written in an sstable that DSE 6 reads," +
                                            " whose deletion times are 32-bit");
    }

    public long readTimestamp(DataInputPlus in) throws IOException
    {
        return in.readUnsignedVInt() + stats.minTimestamp;
    }

    public long readLocalDeletionTime(DataInputPlus in, int version) throws IOException
    {
        // The minimum and the deltas from it are 32-bit and may wrap. Local deletion times are unsigned since 5.0. Before,
        // they are signed ints, and only the deltas from a negative minimum, an overflowed expiration time, can have
        // wrapped: from another minimum the sum is exact, including the times past 2038 the DSE 5.1 mode can write.
        long localDeletionTime = in.readUnsignedVInt32() + stats.minLocalDeletionTime;
        if (MessagingService.isVersion50OrLater(version))
            return CellData.deletionTimeUnsignedIntegerToLong((int) localDeletionTime);
        return stats.minLocalDeletionTime < 0 ? (int) localDeletionTime : localDeletionTime;
    }

    public int readTTL(DataInputPlus in) throws IOException
    {
        return in.readUnsignedVInt32() + stats.minTTL;
    }

    public DeletionTime readDeletionTime(DataInputPlus in, int version) throws IOException
    {
        long markedAt = readTimestamp(in);
        long localDeletionTime = readLocalDeletionTime(in, version);
        // markedForDeleteAt == Long.MIN_VALUE means LIVE (no deletion). The localDeletionTime may be corrupt
        // due to a 32-bit overflow bug in the delta encoding of Long.MAX_VALUE (CASSANDRA-14227), so we
        // ignore it and return LIVE directly. This handles both old (broken) and new (fixed) sstables.
        if (markedAt == Long.MIN_VALUE)
            return DeletionTime.LIVE;
        return DeletionTime.build(markedAt, localDeletionTime);
    }

    public void readDeletionTime(DataInputPlus in, int version, DeletionTime.ReusableDeletionTime reuse) throws IOException
    {
        long markedAt = readTimestamp(in);
        long localDeletionTime = readLocalDeletionTime(in, version);
        // LIVE, as in readDeletionTime(DataInputPlus, int)
        if (markedAt == Long.MIN_VALUE)
            reuse.resetLive();
        else
            reuse.reset(markedAt, localDeletionTime);
    }


    public long timestampSerializedSize(long timestamp)
    {
        return TypeSizes.sizeofUnsignedVInt(timestamp - stats.minTimestamp);
    }

    public long localDeletionTimeSerializedSize(long localDeletionTime)
    {
        return TypeSizes.sizeofUnsignedVInt(localDeletionTime - stats.minLocalDeletionTime);
    }

    public long ttlSerializedSize(int ttl)
    {
        return TypeSizes.sizeofUnsignedVInt(ttl - stats.minTTL);
    }

    public long deletionTimeSerializedSize(DeletionTime dt)
    {
        if (signedLiveDeletionTime && dt.isLive())
            return timestampSerializedSize(dt.markedForDeleteAt())
                   + TypeSizes.sizeofUnsignedVInt(pre40LiveLocalDeletionTimeDelta());
        return timestampSerializedSize(dt.markedForDeleteAt())
               + localDeletionTimeSerializedSize(dt.isLive() ? stats.minLocalDeletionTime : dt.localDeletionTime());
    }

    /** The size of {@code dt} as {@link #writeDeletionTime(DeletionTime, DataOutputPlus, int)} writes it. */
    public long deletionTimeSerializedSize(DeletionTime dt, int version)
    {
        if (dt.isLive() && isFor32BitReader(version))
            return timestampSerializedSize(dt.markedForDeleteAt())
                   + TypeSizes.sizeofUnsignedVInt(pre40LiveLocalDeletionTimeDelta(version));
        return deletionTimeSerializedSize(dt);
    }

    public void skipTimestamp(DataInputPlus in) throws IOException
    {
        in.readUnsignedVInt();
    }

    public void skipLocalDeletionTime(DataInputPlus in) throws IOException
    {
        in.readUnsignedVInt();
    }

    public void skipTTL(DataInputPlus in) throws IOException
    {
        in.readUnsignedVInt();
    }

    public void skipDeletionTime(DataInputPlus in) throws IOException
    {
        skipTimestamp(in);
        skipLocalDeletionTime(in);
    }

    public Component toComponent()
    {
        LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns = new LinkedHashMap<>();
        LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns = new LinkedHashMap<>();
        for (ColumnMetadata column : columns.statics)
            staticColumns.put(column.name.bytes, column.type);
        for (ColumnMetadata column : columns.regulars)
            regularColumns.put(column.name.bytes, column.type);
        return new Component(keyType, clusteringTypes, staticColumns, regularColumns, stats);
    }

    @Override
    public String toString()
    {
        return String.format("SerializationHeader[key=%s, cks=%s, columns=%s, stats=%s, typeMap=%s]", keyType, Arrays.toString(clusteringTypes), columns, stats, typeMap);
    }

    /**
     * We need the TableMetadata to properly deserialize a SerializationHeader but it's clunky to pass that to
     * a SSTable component, so we use this temporary object to delay the actual need for the metadata.
     */
    public static class Component extends MetadataComponent
    {
        private final AbstractType<?> keyType;
        private final AbstractType<?>[] clusteringTypes;
        private final LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns;
        private final LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns;
        private final EncodingStats stats;

        private Component(AbstractType<?> keyType,
                          AbstractType<?>[] clusteringTypes,
                          LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns,
                          LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns,
                          EncodingStats stats)
        {
            this.keyType = keyType;
            this.clusteringTypes = clusteringTypes;
            this.staticColumns = staticColumns;
            this.regularColumns = regularColumns;
            this.stats = stats;
        }

        /**
         * <em>Only</em> exposed for {@link org.apache.cassandra.io.sstable.SSTableHeaderFix}.
         */
        public static Component buildComponentForTools(AbstractType<?> keyType,
                                                       List<AbstractType<?>> clusteringTypes,
                                                       LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns,
                                                       LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns,
                                                       EncodingStats stats)
        {
            return new Component(keyType, clusteringTypes.toArray(new AbstractType<?>[0]), staticColumns, regularColumns, stats);
        }

        public MetadataType getType()
        {
            return MetadataType.HEADER;
        }

        private static AbstractType<?> validateAndMaybeFixColumnType(String description,
                                                                     TableMetadata metadata,
                                                                     ByteBuffer columnName,
                                                                     boolean isPrimaryKeyColumn,
                                                                     AbstractType<?> type,
                                                                     boolean allowImplicitlyFrozenTuples,
                                                                     boolean isForOfflineTool)
        {
            // A regular or static column of the sstable can have the name of a primary key column, renamed to the name
            // of a dropped column by an earlier version. Its data is the dropped column's.
            boolean dropped = !isPrimaryKeyColumn && metadata.getDroppedColumn(columnName) != null;

            try
            {
                type.validateForColumn(columnName, isPrimaryKeyColumn, metadata.isCounter(), isForOfflineTool, true);
                return type;
            }
            catch (InvalidColumnTypeException e)
            {
                // Always try to fix tuple types regardless of allowImplicitlyFrozenTuples. Tuples are
                // always implicitly frozen in CQL, so a multi-cell tuple indicates old data that needs fixing.
                // The allowImplicitlyFrozenTuples flag controls whether to allow implicit freezing for OTHER types
                // (like UDTs), but tuples must always be frozen to ensure consistent column ordering.
                boolean shouldTryFix = allowImplicitlyFrozenTuples || isForOfflineTool || type.isTuple();
                AbstractType<?> fixed = shouldTryFix ? tryFix(type, columnName, isPrimaryKeyColumn, metadata.isCounter(), dropped, isForOfflineTool) : null;
                if (fixed == null)
                {
                    // We don't know how to fix. We throw an error here because reading such table may result in corruption
                    String msg = String.format("Error reading SSTable header %s, the type for column %s in %s is %s, which is invalid (%s); " +
                                               "The type could not be automatically fixed.",
                                               description, ColumnIdentifier.toCQLString(columnName), metadata, type.asCQL3Type().toSchemaString(),
                                               e.getMessage());
                    throw new IllegalArgumentException(msg, e);
                }
                else
                {
                    // For dropped tuple columns, use the schema's dropped column type to determine the correct
                    // isMultiCell. We cannot rely on the SSTable header's isMultiCell because old SSTable formats
                    // (e.g. C41) may incorrectly record plain tuples (TupleType, not UserType) as multi-cell
                    // even though they were always implicitly frozen (single-cell) in CQL. The schema's dropped
                    // column type is the authoritative source because it preserves the original column type at
                    // drop time: plain tuples are recorded
                    // as frozen<tuple<...>> (single-cell), while non-frozen UDTs are recorded as the UDT type
                    // (multi-cell). If the schema entry is missing, we keep the tryFix default (frozen for tuples).
                    if (dropped && fixed.isTuple())
                    {
                        ColumnMetadata droppedColumn = metadata.getDroppedColumn(columnName);
                        if (droppedColumn != null && droppedColumn.type.isMultiCell() != fixed.isMultiCell())
                        {
                            logger.debug("Adjusting dropped column {} isMultiCell from {} to {} to match schema",
                                         ColumnIdentifier.toCQLString(columnName), fixed.isMultiCell(), droppedColumn.type.isMultiCell());
                            fixed = fixed.with(fixed.subTypes(), droppedColumn.type.isMultiCell());
                        }
                    }
                    logger.debug("Error reading SSTable header {}, the type for column {} in {} is {}, which is " +
                                 "invalid ({}); The type has been automatically fixed to {}, but please contact " +
                                 "support if this is incorrect",
                                 description, ColumnIdentifier.toCQLString(columnName), metadata, type.asCQL3Type().toSchemaString(),
                                 e.getMessage(), fixed.asCQL3Type().toSchemaString());
                    return fixed;
                }
            }
        }

        /**
         * Attempts to return a "fixed" (and thus valid) version of the type. Doing is so is only possible in restrained
         * case where we know why the type is invalid and are confident we know what it should be.
         *
         * @return if we know how to auto-magically fix the invalid type that triggered this exception, the hopefully
         * fixed version of said type. Otherwise, {@code null}.
         */
        public static AbstractType<?> tryFix(AbstractType<?> invalidType, ByteBuffer name, boolean isPrimaryKeyColumn, boolean isCounterTable, boolean isDroppedColumn, boolean isForOfflineTool)
        {
            AbstractType<?> fixed = tryFixInternal(invalidType, isPrimaryKeyColumn, isDroppedColumn);
            if (fixed != null)
            {
                try
                {
                    // Make doubly sure the fixed type is valid before returning it.
                    fixed.validateForColumn(name, isPrimaryKeyColumn, isCounterTable, isForOfflineTool, true);
                    return fixed;
                }
                catch (InvalidColumnTypeException e2)
                {
                    // Continue as if we hadn't been able to fix, since we haven't
                }
            }
            return null;
        }

        private static AbstractType<?> tryFixInternal(AbstractType<?> invalidType, boolean isPrimaryKeyColumn, boolean isDroppedColumn)
        {
            if (isPrimaryKeyColumn)
            {
                // The only issue we have a fix to in that case if the type is not frozen; we can then just freeze it.
                if (invalidType.isMultiCell())
                    return invalidType.freeze();
            }
            else
            {
                // Here again, it's mainly issues of frozen-ness that are fixable, namely multi-cell types that either:
                // - are plain tuples (TupleType, not UserType) which _should_ be frozen. In which case we freeze it.
                // - has non-frozen subtypes. In which case, we just freeze all subtypes.
                if (invalidType.isMultiCell())
                {
                    // For tuples, default to frozen (isMultiCell=false) since plain tuples (TupleType) in CQL are
                    // always implicitly frozen. For dropped columns, validateAndMaybeFixColumnType will adjust
                    // the isMultiCell to match the schema's dropped column type, which preserves the original
                    // frozen status from before the column was dropped.
                    boolean isMultiCell = !invalidType.isTuple();
                    return invalidType.with(AbstractType.freeze(invalidType.subTypes()), isMultiCell);
                }

            }
            // In other case, we don't know how to fix (at least somewhat auto-magically) and will have to fail.
            return null;
        }

        private static AbstractType<?> validateAndMaybeFixPartitionKeyType(String descriptor,
                                                                           TableMetadata metadata,
                                                                           AbstractType<?> fullType,
                                                                           boolean allowImplicitlyFrozenTuples,
                                                                           boolean isForOfflineTool)
        {
            List<ColumnMetadata> pkColumns = metadata.partitionKeyColumns();
            int pkCount = pkColumns.size();

            if (pkCount == 1)
                return validateAndMaybeFixColumnType(descriptor, metadata, pkColumns.get(0).name.bytes, true, fullType, allowImplicitlyFrozenTuples, isForOfflineTool);

            List<AbstractType<?>> subTypes = fullType.subTypes();
            assert fullType instanceof CompositeType && subTypes.size() == pkCount
            : String.format("In %s, got %s as table %s partition key type but partition key is %s",
                            descriptor, fullType, metadata, pkColumns);

            return CompositeType.getInstance(validateAndMaybeFixPKTypes(descriptor, metadata, pkColumns, subTypes, allowImplicitlyFrozenTuples, isForOfflineTool));
        }

        private static List<AbstractType<?>> validateAndMaybeFixPKTypes(String descriptor,
                                                                        TableMetadata table,
                                                                        List<ColumnMetadata> pkColumns,
                                                                        List<AbstractType<?>> pkTypes,
                                                                        boolean allowImplicitlyFrozenTuples,
                                                                        boolean isForOfflineTool)
        {
            int count = pkTypes.size();
            List<AbstractType<?>> updated = new ArrayList<>(count);
            for (int i = 0; i < count; i++)
            {
                updated.add(validateAndMaybeFixColumnType(descriptor,
                                                          table,
                                                          pkColumns.get(i).name.bytes,
                                                          true,
                                                          pkTypes.get(i),
                                                          allowImplicitlyFrozenTuples,
                                                          isForOfflineTool));
            }
            return updated;
        }

        public SerializationHeader toHeader(Descriptor descriptor, TableMetadata metadata) throws UnknownColumnException
        {
            return toHeader(descriptor.toString(), metadata, descriptor.version, false);
        }

        public SerializationHeader toHeader(String descriptor, TableMetadata metadata, Version sstableVersion, boolean isForOfflineTool) throws UnknownColumnException
        {
            Map<ByteBuffer, AbstractType<?>> typeMap = new HashMap<>(staticColumns.size() + regularColumns.size());
            boolean hasTypeMismatch = false;
            Map<ByteBuffer, ColumnMetadata> udtColumnsAsWritten = null;

            RegularAndStaticColumns.Builder builder = RegularAndStaticColumns.builder();
            for (Map<ByteBuffer, AbstractType<?>> map : ImmutableList.of(staticColumns, regularColumns))
            {
                boolean isStatic = map == staticColumns;
                for (Map.Entry<ByteBuffer, AbstractType<?>> e : map.entrySet())
                {
                    ByteBuffer name = e.getKey();
                    AbstractType<?> type = validateAndMaybeFixColumnType(descriptor, metadata, name, false, e.getValue(), sstableVersion.hasImplicitlyFrozenTuples(), isForOfflineTool);
                    AbstractType<?> other = typeMap.put(name, type);
                    if (other != null && !other.equals(type))
                        throw new IllegalStateException("Column " + name + " occurs as both regular and static with types " + other + "and " + e.getValue());

                    ColumnMetadata column = metadata.getColumn(name);
                    if (column == null || column.isPrimaryKeyColumn() || column.isStatic() != isStatic)
                    {
                        // TODO: this imply we don't read data for a column we don't yet know about, which imply this is theoretically
                        // racy with column addition. Currently, it is up to the user to not write data before the schema has propagated
                        // and this is far from being the only place that has such problem in practice. This doesn't mean we shouldn't
                        // improve this.

                        // If we don't find the definition, it could be we have data for a dropped column, and we shouldn't
                        // fail deserialization because of that. So we grab a "fake" ColumnDefinition that ensure proper
                        // deserialization. The column will be ignored later on anyway.
                        ColumnMetadata droppedColumn = metadata.getDroppedColumn(name, isStatic);
                        // the columns DSE 5.1 adds to system.local and system.peers, in every mode
                        if (droppedColumn == null && !isStatic)
                            droppedColumn = Dse51SystemTables.droppedColumn(metadata, name, type);
                        if (droppedColumn == null)
                            throw new UnknownColumnException("Unknown column " + UTF8Type.instance.getString(name) + " during deserialization");

                        // Use the SSTable's validated type for the dropped column metadata instead of the
                        // schema's type. This is critical because column ordering depends on isComplex() which depends
                        // on the type's isMultiCell(). The SSTable's type has been validated and adjusted above
                        // (via tryFix + schema-based isMultiCell correction for tuples), so it reflects the correct
                        // frozen status for deserialization. Using the schema's type directly could have a different
                        // isMultiCell, causing column order mismatches and data corruption.
                        // We must also expand user types since droppedColumn() asserts that the type has no UDT refs.
                        // expandUserTypes() preserves the isMultiCell() property which is what we need.
                        AbstractType<?> expandedType = type.expandUserTypes();
                        column = ColumnMetadata.droppedColumn(droppedColumn.ksName,
                                                              droppedColumn.cfName,
                                                              droppedColumn.name,
                                                              expandedType,
                                                              droppedColumn.kind,
                                                              droppedColumn.getMask());
                    }
                    else if (StorageCompatibilityMode.current().isDse6()
                             && isFrozenUdtWithFewerFields(type, column.type))
                    {
                        if (udtColumnsAsWritten == null)
                            udtColumnsAsWritten = new HashMap<>();
                        udtColumnsAsWritten.put(name, column.withNewType(type));
                    }
                    if (!type.equals(column.type))
                        hasTypeMismatch = true;
                    builder.add(column);
                }
            }

            AbstractType<?> keyType = validateAndMaybeFixPartitionKeyType(descriptor, metadata, this.keyType, sstableVersion.hasImplicitlyFrozenTuples(), isForOfflineTool);
            AbstractType<?>[] clusteringTypes = validateAndMaybeFixPKTypes(descriptor,
                                                                           metadata,
                                                                           metadata.clusteringColumns(),
                                                                           Arrays.asList(this.clusteringTypes),
                                                                           sstableVersion.hasImplicitlyFrozenTuples(),
                                                                           isForOfflineTool).toArray(new AbstractType<?>[0]);

            // if all on-disk types match the current schema then we can use
            // fast column.type path on every cell read instead of doing a map lookup.
            return new SerializationHeader(true, keyType, clusteringTypes, builder.build(), stats, hasTypeMismatch ? typeMap : null,
                                           true, udtColumnsAsWritten, false);
        }

        private static boolean isFrozenUdtWithFewerFields(AbstractType<?> written, AbstractType<?> type)
        {
            return written.isUDT() && !written.isMultiCell() && type.isUDT() && !type.isMultiCell()
                   && ((UserType) written).size() < ((UserType) type).size();
        }

        @Override
        public boolean equals(Object o)
        {
            if(!(o instanceof Component))
                return false;

            Component that = (Component)o;
            return Objects.equals(this.keyType, that.keyType)
                && Arrays.equals(this.clusteringTypes, that.clusteringTypes)
                && Objects.equals(this.staticColumns, that.staticColumns)
                && Objects.equals(this.regularColumns, that.regularColumns)
                && Objects.equals(this.stats, that.stats);
        }

        @Override
        public int hashCode()
        {
            return 31 * Objects.hash(keyType, staticColumns, regularColumns, stats) + Arrays.hashCode(clusteringTypes);
        }

        @Override
        public String toString()
        {
            return String.format("SerializationHeader.Component[key=%s, cks=%s, statics=%s, regulars=%s, stats=%s]",
                                 keyType, Arrays.toString(clusteringTypes), staticColumns, regularColumns, stats);
        }

        public AbstractType<?> getKeyType()
        {
            return keyType;
        }

        /** Shared, as in {@link SerializationHeader#clusteringTypes()}; must not be mutated. */
        public AbstractType<?>[] getClusteringTypes()
        {
            return clusteringTypes;
        }

        public Map<ByteBuffer, AbstractType<?>> getStaticColumns()
        {
            return staticColumns;
        }

        public Map<ByteBuffer, AbstractType<?>> getRegularColumns()
        {
            return regularColumns;
        }

        public EncodingStats getEncodingStats()
        {
            return stats;
        }

        @SuppressWarnings("unused")
        public Component withMigratedKeyspaces(Map<String, String> keyspaceMapping)
        {
            if (keyspaceMapping.isEmpty())
                return this;

            AbstractType<?> newKeyType = keyType.overrideKeyspace(ks -> keyspaceMapping.getOrDefault(ks, ks));
            AbstractType<?>[] clusteringTypes = Arrays.stream(this.clusteringTypes).map(t -> t.overrideKeyspace(ks -> keyspaceMapping.getOrDefault(ks, ks))).toArray(AbstractType<?>[]::new);
            LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns = this.staticColumns.entrySet().stream().collect(Collectors.toMap(
                    Map.Entry::getKey,
                    e -> e.getValue().overrideKeyspace(ks -> keyspaceMapping.getOrDefault(ks, ks)),
                    (a, b) -> { throw new IllegalArgumentException("Duplicate key"); },
                    LinkedHashMap::new));
            LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns = this.regularColumns.entrySet().stream().collect(Collectors.toMap(
                    Map.Entry::getKey,
                    e -> e.getValue().overrideKeyspace(ks -> keyspaceMapping.getOrDefault(ks, ks)),
                    (a, b) -> { throw new IllegalArgumentException("Duplicate key"); },
                    LinkedHashMap::new));
            return new Component(newKeyType, clusteringTypes, staticColumns, regularColumns, stats);
        }

    }

    public interface ParameterizedSerializer<P>
    {
        SerializationHeader deserialize(DataInputPlus in, TableMetadata metadata, boolean hasStatic, P param) throws IOException;

        /** As {@link #deserialize(DataInputPlus, TableMetadata, boolean, Object)}, for data serialized at messaging {@code version}. */
        default SerializationHeader deserialize(DataInputPlus in, TableMetadata metadata, boolean hasStatic, P param, int version) throws IOException
        {
            return deserialize(in, metadata, hasStatic, param);
        }

        void serialize(DataOutputPlus out, SerializationHeader header, boolean hasStatic, P param) throws IOException;
        long serializedSize(SerializationHeader header, boolean hasStatic, P param);
    }

    public static abstract class AbstractStableHeaderSerializer implements ParameterizedSerializer<Object>
    {
        protected SerializationHeader construct(TableMetadata metadata, RegularAndStaticColumns columns, EncodingStats stats)
        {
            return new SerializationHeader(false, metadata, columns, stats);
        }

        @Override
        public final SerializationHeader deserialize(DataInputPlus in, TableMetadata metadata, boolean hasStatic, Object param) throws IOException
        {
            int count = in.readUnsignedVInt32();
            boolean isStatic = true;
            Columns staticColumns = Columns.NONE, regularColumns = Columns.NONE;
            try (BTree.FastBuilder<ColumnMetadata> builder = BTree.fastBuilder())
            {
                while (count-- > 0)
                {
                    ColumnMetadata next = metadata.getColumnById(in.readUnsignedVInt32());
                    if (isStatic != next.isStatic())
                    {
                        Invariants.require(isStatic);
                        if (!builder.isEmpty())
                        {
                            staticColumns = Columns.from(builder);
                            if (count > 0)
                                builder.reset();
                        }
                        isStatic = false;
                    }
                    builder.add(next);
                }
                Columns columns = Columns.from(builder);
                if (isStatic) staticColumns = columns;
                else regularColumns = columns;
            }
            RegularAndStaticColumns columns = new RegularAndStaticColumns(staticColumns, regularColumns);
            EncodingStats stats = EncodingStats.serializer.deserialize(in);
            return construct(metadata, columns, stats);
        }

        @Override
        public final void serialize(DataOutputPlus out, SerializationHeader header, boolean hasStatic, Object param) throws IOException
        {
            out.writeUnsignedVInt32(header.columns.size());
            for (ColumnMetadata c : header.columns.statics)
                out.writeUnsignedVInt32(c.uniqueId);
            for (ColumnMetadata c : header.columns.regulars)
                out.writeUnsignedVInt32(c.uniqueId);
            EncodingStats.serializer.serialize(header.stats, out);
        }

        @Override
        public final long serializedSize(SerializationHeader header, boolean hasStatic, Object param)
        {
            long size = TypeSizes.sizeofUnsignedVInt(header.columns.size());
            for (ColumnMetadata c : header.columns.statics)
                size += TypeSizes.sizeofUnsignedVInt(c.uniqueId);
            for (ColumnMetadata c : header.columns.regulars)
                size += TypeSizes.sizeofUnsignedVInt(c.uniqueId);
            size += EncodingStats.serializer.serializedSize(header.stats);
            return size;
        }
    }

    public static class StableHeaderSerializer extends AbstractStableHeaderSerializer
    {
        public static StableHeaderSerializer STABLE = new StableHeaderSerializer();
    }

    public static class MessagingHeaderSerializer implements ParameterizedSerializer<ColumnFilter>
    {
        public static MessagingHeaderSerializer MESSAGING = new MessagingHeaderSerializer();

        @Override
        public SerializationHeader deserialize(DataInputPlus in, TableMetadata metadata, boolean hasStatic, ColumnFilter param) throws IOException
        {
            return serializer.deserializeForMessaging(in, metadata, param, hasStatic);
        }

        @Override
        public SerializationHeader deserialize(DataInputPlus in, TableMetadata metadata, boolean hasStatic, ColumnFilter param, int version) throws IOException
        {
            return serializer.deserializeForMessaging(in, metadata, param, hasStatic, version);
        }

        @Override
        public void serialize(DataOutputPlus out, SerializationHeader header, boolean hasStatic, ColumnFilter param) throws IOException
        {
            serializer.serializeForMessaging(header, param, out, hasStatic);
        }

        @Override
        public long serializedSize(SerializationHeader header, boolean hasStatic, ColumnFilter param)
        {
            return serializer.serializedSizeForMessaging(header, param, hasStatic);
        }
    }

    public static class Serializer implements IMetadataComponentSerializer<Component>
    {
        private final AbstractTypeSerializer typeSerializer = new AbstractTypeSerializer();

        public void serializeForMessaging(SerializationHeader header, ColumnFilter selection, DataOutputPlus out, boolean hasStatic) throws IOException
        {
            EncodingStats.serializer.serialize(header.stats, out);

            if (selection == null)
            {
                if (hasStatic)
                    Columns.serializer.serialize(header.columns.statics, out);
                Columns.serializer.serialize(header.columns.regulars, out);
            }
            else
            {
                if (hasStatic)
                    Columns.serializer.serializeSubset(header.columns.statics, selection.fetchedColumns().statics, out);
                Columns.serializer.serializeSubset(header.columns.regulars, selection.fetchedColumns().regulars, out);
            }
        }

        public SerializationHeader deserializeForMessaging(DataInputPlus in, TableMetadata metadata, ColumnFilter selection, boolean hasStatic) throws IOException
        {
            return deserializeForMessaging(in, metadata, selection, hasStatic, MessagingService.current_version);
        }

        /**
         * As {@link #deserializeForMessaging(DataInputPlus, TableMetadata, ColumnFilter, boolean)}, for data
         * serialized at messaging {@code version}.
         */
        public SerializationHeader deserializeForMessaging(DataInputPlus in, TableMetadata metadata,
                                                           ColumnFilter selection, boolean hasStatic, int version)
        throws IOException
        {
            EncodingStats stats = EncodingStats.serializer.deserialize(in);

            AbstractType<?> keyType = metadata.partitionKeyType;
            AbstractType<?>[] clusteringTypes = metadata.comparator.subtypes();

            Columns statics, regulars;
            if (selection == null)
            {
                boolean pre40 = version < MessagingService.VERSION_40;
                statics = hasStatic ? Columns.serializer.deserialize(in, metadata, pre40) : Columns.NONE;
                regulars = Columns.serializer.deserialize(in, metadata, pre40);
            }
            else
            {
                statics = hasStatic ? Columns.serializer.deserializeSubset(selection.fetchedColumns().statics, in) : Columns.NONE;
                regulars = Columns.serializer.deserializeSubset(selection.fetchedColumns().regulars, in);
            }

            return new SerializationHeader(false, keyType, clusteringTypes, new RegularAndStaticColumns(statics, regulars), stats, null);
        }

        public long serializedSizeForMessaging(SerializationHeader header, ColumnFilter selection, boolean hasStatic)
        {
            long size = EncodingStats.serializer.serializedSize(header.stats);

            if (selection == null)
            {
                if (hasStatic)
                    size += Columns.serializer.serializedSize(header.columns.statics);
                size += Columns.serializer.serializedSize(header.columns.regulars);
            }
            else
            {
                if (hasStatic)
                    size += Columns.serializer.serializedSubsetSize(header.columns.statics, selection.fetchedColumns().statics);
                size += Columns.serializer.serializedSubsetSize(header.columns.regulars, selection.fetchedColumns().regulars);
            }
            return size;
        }

        // For SSTables
        public void serialize(Version version, Component header, DataOutputPlus out) throws IOException
        {
            EncodingStats.serializer.serialize(header.stats, out);

            if (hasPre40TypeNames(version))
            {
                writePre40Type(header.keyType, out);
                out.writeUnsignedVInt32(header.clusteringTypes.length);
                for (AbstractType<?> type : header.clusteringTypes)
                    writePre40Type(type, out);
                writePre40ColumnsWithTypes(header.staticColumns, out);
                writePre40ColumnsWithTypes(header.regularColumns, out);
                return;
            }

            typeSerializer.serialize(header.keyType, out);
            typeSerializer.serializeArray(header.clusteringTypes, out);

            writeColumnsWithTypes(header.staticColumns, out);
            writeColumnsWithTypes(header.regularColumns, out);
        }

        /** Big {@code me} written in the DSE 5.1 mode names the types as DSE 5.1 parses them. */
        private static boolean hasPre40TypeNames(Version version)
        {
            return version.hasPre40Encoding() && DseCompat.writesForDse51();
        }

        private static ByteBuffer pre40TypeName(AbstractType<?> type)
        {
            return UTF8Type.instance.decompose(Dse51ColumnTypes.sstableTypeName(type));
        }

        private static void writePre40Type(AbstractType<?> type, DataOutputPlus out) throws IOException
        {
            ByteBufferUtil.writeWithVIntLength(pre40TypeName(type), out);
        }

        private static void writePre40ColumnsWithTypes(Map<ByteBuffer, AbstractType<?>> columns, DataOutputPlus out)
        throws IOException
        {
            out.writeUnsignedVInt32(columns.size());
            for (Map.Entry<ByteBuffer, AbstractType<?>> entry : columns.entrySet())
            {
                ByteBufferUtil.writeWithVIntLength(entry.getKey(), out);
                writePre40Type(entry.getValue(), out);
            }
        }

        private static long sizeofPre40ColumnsWithTypes(Map<ByteBuffer, AbstractType<?>> columns)
        {
            long size = TypeSizes.sizeofUnsignedVInt(columns.size());
            for (Map.Entry<ByteBuffer, AbstractType<?>> entry : columns.entrySet())
                size += ByteBufferUtil.serializedSizeWithVIntLength(entry.getKey()) +
                        ByteBufferUtil.serializedSizeWithVIntLength(pre40TypeName(entry.getValue()));
            return size;
        }

        // For SSTables
        public Component deserialize(Version version, DataInputPlus in) throws IOException
        {
            EncodingStats stats = EncodingStats.serializer.deserialize(in);

            AbstractType<?> keyType = typeSerializer.deserialize(in);
            AbstractType<?>[] clusteringTypes = typeSerializer.deserializeArray(in);

            LinkedHashMap<ByteBuffer, AbstractType<?>> staticColumns = readColumnsWithType(in);
            LinkedHashMap<ByteBuffer, AbstractType<?>> regularColumns = readColumnsWithType(in);

            return new Component(keyType, clusteringTypes, staticColumns, regularColumns, stats);
        }

        // For SSTables
        public int serializedSize(Version version, Component header)
        {
            int size = EncodingStats.serializer.serializedSize(header.stats);

            if (hasPre40TypeNames(version))
            {
                long pre40 = ByteBufferUtil.serializedSizeWithVIntLength(pre40TypeName(header.keyType));
                pre40 += TypeSizes.sizeofUnsignedVInt(header.clusteringTypes.length);
                for (AbstractType<?> type : header.clusteringTypes)
                    pre40 += ByteBufferUtil.serializedSizeWithVIntLength(pre40TypeName(type));
                pre40 += sizeofPre40ColumnsWithTypes(header.staticColumns);
                pre40 += sizeofPre40ColumnsWithTypes(header.regularColumns);
                return Math.toIntExact(size + pre40);
            }

            size += typeSerializer.serializedSize(header.keyType);
            size += typeSerializer.serializedArraySize(header.clusteringTypes);

            size += sizeofColumnsWithTypes(header.staticColumns);
            size += sizeofColumnsWithTypes(header.regularColumns);
            return size;
        }

        private void writeColumnsWithTypes(Map<ByteBuffer, AbstractType<?>> columns, DataOutputPlus out) throws IOException
        {
            out.writeUnsignedVInt32(columns.size());
            for (Map.Entry<ByteBuffer, AbstractType<?>> entry : columns.entrySet())
            {
                ByteBufferUtil.writeWithVIntLength(entry.getKey(), out);
                typeSerializer.serialize(entry.getValue(), out);
            }
        }

        private long sizeofColumnsWithTypes(Map<ByteBuffer, AbstractType<?>> columns)
        {
            long size = TypeSizes.sizeofUnsignedVInt(columns.size());
            for (Map.Entry<ByteBuffer, AbstractType<?>> entry : columns.entrySet())
            {
                size += ByteBufferUtil.serializedSizeWithVIntLength(entry.getKey());
                size += typeSerializer.serializedSize(entry.getValue());
            }
            return size;
        }

        private LinkedHashMap<ByteBuffer, AbstractType<?>> readColumnsWithType(DataInputPlus in) throws IOException
        {
            int length =  in.readUnsignedVInt32();
            LinkedHashMap<ByteBuffer, AbstractType<?>> typeMap = new LinkedHashMap<>(length);
            for (int i = 0; i < length; i++)
            {
                ByteBuffer name = ByteBufferUtil.readWithVIntLength(in);
                typeMap.put(name, typeSerializer.deserialize(in));
            }
            return typeMap;
        }
    }
}
