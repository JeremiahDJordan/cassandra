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

package org.apache.cassandra.db.filter;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.aggregation.AggregationSpecification;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.TrieBackedRow;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.db.filter.DataLimits.NO_LIMIT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class DataLimitsTest
{
    private final static Logger logger = LoggerFactory.getLogger(DataLimitsTest.class);

    final long nowInMs = System.currentTimeMillis();
    final long past1InMs = nowInMs - 10000;
    final long past2InMs = past1InMs - 10000;

    final int nowInSec = (int) (nowInMs / 1000L);
    final int past1InSec = (int) (past1InMs / 1000L);
    final int past2InSec = (int) (past2InMs / 1000L);

    final ColumnIdentifier vCol = ColumnIdentifier.getInterned("v", false);

    TableMetadata metadataSimple = TableMetadata.builder("ks", "tab")
                                                .addPartitionKeyColumn("pk", Int32Type.instance)
                                                .addRegularColumn(vCol, Int32Type.instance)
                                                .build();
    ClusteringComparator comparatorSimple = metadataSimple.comparator;
    ColumnMetadata vSimple = metadataSimple.getColumn(vCol);

    final Row.Builder rowBuilder = BTreeRow.unsortedBuilder();

    private static final TableMetadata ROWS = TableMetadata.builder("ks", "t")
                                                           .partitioner(Murmur3Partitioner.instance)
                                                           .addPartitionKeyColumn("pk", Int32Type.instance)
                                                           .addClusteringColumn("ck", Int32Type.instance)
                                                           .addRegularColumn("v", Int32Type.instance)
                                                           .addRegularColumn("w", Int32Type.instance)
                                                           .addRegularColumn("m", MapType.getInstance(Int32Type.instance, Int32Type.instance, true))
                                                           .build();


    ByteBuffer lastReturnedKey = ByteBufferUtil.bytes("lastReturnedKey");

    DataLimits cqlLimits = DataLimits.cqlLimits(19, 17);
    DataLimits cqlLimitsForPagingInRows = cqlLimits.forPaging(PageSize.inRows(13));
    DataLimits cqlLimitsForPagingInBytes = cqlLimits.forPaging(PageSize.inBytes(13));
    DataLimits cqlLimitsForPagingInRowsWithLastRow = cqlLimits.forPaging(PageSize.inRows(13), lastReturnedKey, 5);
    DataLimits cqlLimitsForPagingInBytesWithLastRow = cqlLimits.forPaging(PageSize.inBytes(13), lastReturnedKey, 5);
    DataLimits groupByLimits = DataLimits.groupByLimits(19, 17, NO_LIMIT, NO_LIMIT, AggregationSpecification.AGGREGATE_EVERYTHING);
    DataLimits groupByLimitsForPagingInRows = groupByLimits.forPaging(PageSize.inRows(13));
    DataLimits groupByLimitsForPagingInBytes = groupByLimits.forPaging(PageSize.inBytes(13));
    DataLimits groupByLimitsForPagingInRowsWithLastRow = groupByLimits.forPaging(PageSize.inRows(13), lastReturnedKey, 5);
    DataLimits groupByLimitsForPagingInBytesWithLastRow = groupByLimits.forPaging(PageSize.inBytes(13), lastReturnedKey, 5);

    @BeforeClass
    public static void initClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void serializationTest()
    {
        for (MessagingService.Version version : MessagingService.Version.supportedVersions())
        {
            checkSerialization(version, cqlLimits, "cql limits");
            checkSerialization(version, cqlLimitsForPagingInRows, "cql limits for paging in rows");
            checkSerialization(version, cqlLimitsForPagingInBytes, "cql limits for paging in bytes");
            checkSerialization(version, cqlLimitsForPagingInRowsWithLastRow, "cql limits for paging in rows with last row");
            checkSerialization(version, cqlLimitsForPagingInBytesWithLastRow, "cql limits for paging in bytes with last row");
            checkSerialization(version, groupByLimits, "group by limits");
            checkSerialization(version, groupByLimitsForPagingInRows, "group by limits for paging in rows");
            checkSerialization(version, groupByLimitsForPagingInBytes, "group by limits for paging in bytes");
            checkSerialization(version, groupByLimitsForPagingInRowsWithLastRow, "group by limits for paging in rows with last row");
            checkSerialization(version, groupByLimitsForPagingInBytesWithLastRow, "group by limits for paging in bytes with last row");
        }
    }

    /**
     * At 10 (the older DSE migration dialect) and, in DSE 6 compatibility mode, at 11 (its dialect) the kind is written
     * with DSE's ordinal, which lacks THRIFT_LIMIT and SUPER_COLUMN_COUNTING_LIMIT: the GROUP BY kinds are 2
     * and 3 there, 4 and 5 from 4.0. Neither dialect has the bytes limit of the DS versions.
     */
    @Test
    public void kindOrdinalsBelow40AreDseOnes() throws IOException
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            checkKindOrdinals(true);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
        // With the mode off, only version 10 uses the DSE ordinals.
        checkKindOrdinals(false);
    }

    private void checkKindOrdinals(boolean dse6Mode) throws IOException
    {
        TableMetadata metadata = SchemaLoader.standardCFMD("ks", "cf", 1, IntegerType.instance, IntegerType.instance, IntegerType.instance).build();
        int[] versions = { MessagingService.VERSION_30, MessagingService.VERSION_3014, MessagingService.VERSION_40 };
        for (int version : versions)
        {
            boolean pre40 = version == MessagingService.VERSION_30 || (dse6Mode && version == MessagingService.VERSION_3014);
            // CQL_LIMIT: kind, row limit, per-partition limit, distinct
            assertThat(ByteBufferUtil.bytesToHex(ByteBuffer.wrap(serialize(cqlLimits, version, metadata)))).isEqualTo("00131100");
            // CQL_PAGING_LIMIT: then the last returned key (vint length) and the rows remaining in it
            assertThat(serialize(cqlLimitsForPagingInRowsWithLastRow, version, metadata)).isEqualTo(expected(1, out -> {
                out.writeUnsignedVInt32(13);
                out.writeUnsignedVInt32(17);
                out.writeBoolean(false);
                ByteBufferUtil.writeWithVIntLength(lastReturnedKey, out);
                out.writeUnsignedVInt32(5);
            }));
            // CQL_GROUP_BY_LIMIT: group limit, group per-partition limit, row limit, the aggregation (AGGREGATE_EVERYTHING,
            // ordinal 0) and an empty grouping state
            assertThat(serialize(groupByLimits, version, metadata)).isEqualTo(expected(pre40 ? 2 : 4, out -> {
                out.writeUnsignedVInt32(19);
                out.writeUnsignedVInt32(17);
                out.writeUnsignedVInt32(NO_LIMIT);
                out.writeByte(0);
                out.writeBoolean(false);
            }));
            // CQL_GROUP_BY_PAGING_LIMIT: then the last returned key and the rows remaining in it
            assertThat(serialize(groupByLimitsForPagingInRowsWithLastRow, version, metadata)).isEqualTo(expected(pre40 ? 3 : 5, out -> {
                out.writeUnsignedVInt32(19);
                out.writeUnsignedVInt32(17);
                out.writeUnsignedVInt32(13);
                out.writeByte(0);
                out.writeBoolean(false);
                ByteBufferUtil.writeWithVIntLength(lastReturnedKey, out);
                out.writeUnsignedVInt32(5);
            }));
        }
    }

    /**
     * In DSE 6 compatibility mode an ordinal no kind has, sent by a DSE 6 peer at 11, is refused with an explicit error;
     * with the mode off an unknown ordinal fails the assertion at version 10 and with an ArrayIndexOutOfBoundsException
     * from 4.0 on.
     */
    @Test
    public void unknownKindOrdinalIsRefused()
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        TableMetadata metadata = SchemaLoader.standardCFMD("ks", "cf", 1, IntegerType.instance, IntegerType.instance, IntegerType.instance).build();
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            // 4 is CQL_GROUP_BY_LIMIT from 4.0, but DSE has no fifth kind
            assertThatThrownBy(() -> deserialize(new byte[]{ 4 }, MessagingService.VERSION_3014, metadata))
            .isInstanceOf(IOException.class)
            .hasMessage("Unknown DataLimits.Kind ordinal 4 at messaging version " + MessagingService.VERSION_3014);
            assertThatThrownBy(() -> deserialize(new byte[]{ 9 }, MessagingService.VERSION_3014, metadata))
            .isInstanceOf(IOException.class)
            .hasMessage("Unknown DataLimits.Kind ordinal 9 at messaging version " + MessagingService.VERSION_3014);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
        assertThatThrownBy(() -> deserialize(new byte[]{ 4 }, MessagingService.VERSION_30, metadata))
        .isInstanceOf(AssertionError.class)
        .hasMessage("Unknown DataLimits.Kind with ordinal 4 and version " + MessagingService.VERSION_30);
        assertThatThrownBy(() -> deserialize(new byte[]{ 9 }, MessagingService.VERSION_40, metadata))
        .isInstanceOf(ArrayIndexOutOfBoundsException.class);
    }

    /**
     * In DSE 5.1 compatibility mode the pre-4.0 layout is Apache Cassandra 3.11's, which DSE 5.1 speaks: every kind is
     * written and read at 10 and 11 with the ordinal of the enum, GROUP BY at 4 and 5, as from 4.0 on, and each kind
     * reads back as itself; in DSE 6 compatibility mode the same kinds keep DSE's ordinals.
     */
    @Test
    public void kindOrdinalsBelow40AreApacheOnesInDse51Mode() throws IOException
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_5_1);
        TableMetadata metadata = SchemaLoader.standardCFMD("ks", "cf", 1, IntegerType.instance, IntegerType.instance,
                                                           IntegerType.instance).build();
        DataLimits[] every = { cqlLimits, cqlLimitsForPagingInRows, cqlLimitsForPagingInRowsWithLastRow, groupByLimits,
                               groupByLimitsForPagingInRows, groupByLimitsForPagingInRowsWithLastRow };
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (int version : new int[]{ MessagingService.VERSION_30, MessagingService.VERSION_3014 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
                assertThat(serialize(groupByLimits, version, metadata)[0]).isEqualTo((byte) 4);
                assertThat(serialize(groupByLimitsForPagingInRowsWithLastRow, version, metadata)[0])
                .isEqualTo((byte) 5);
                for (DataLimits limits : every)
                {
                    DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
                    byte[] dse51 = serialize(limits, version, metadata);
                    assertThat(dse51[0]).as("%s at %s", limits.kind(), version)
                                        .isEqualTo((byte) limits.kind().ordinal());
                    // read back as a DSE 5.1 coordinator sends it: the same kind and limits
                    assertSameLimits(limits, deserialize(dse51, version, metadata), version);
                    assertThat(Arrays.copyOfRange(dse51, 1, dse51.length))
                    .as("%s at %s, after the kind", limits.kind(), version)
                    .isEqualTo(Arrays.copyOfRange(serialize(limits, MessagingService.VERSION_40, metadata), 1,
                                                  dse51.length));
                    DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
                    byte[] dse6 = serialize(limits, version, metadata);
                    assertThat(dse6[0]).as("%s at %s in DSE_6", limits.kind(), version)
                                       .isEqualTo((byte) limits.kind().dseCompatibilityOrdinal());
                    assertSameLimits(limits, deserialize(dse6, version, metadata), version);
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    /** In DSE 5.1 compatibility mode an ordinal no kind has is refused, at 10 and 11. */
    @Test
    public void anUnknownKindIsRefusedInDse51Mode()
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_5_1);
        TableMetadata metadata = SchemaLoader.standardCFMD("ks", "cf", 1, IntegerType.instance, IntegerType.instance,
                                                           IntegerType.instance).build();
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        try
        {
            for (int version : new int[]{ MessagingService.VERSION_30, MessagingService.VERSION_3014 })
                assertThatThrownBy(() -> deserialize(new byte[]{ 6 }, version, metadata))
                .isInstanceOf(IOException.class)
                .hasMessage("Unknown DataLimits.Kind ordinal 6 at messaging version " + version);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    /** The kind and the limits of {@code read} are those of {@code written}, at a pre-4.0 {@code version}. */
    private static void assertSameLimits(DataLimits written, DataLimits read, int version)
    {
        String as = written.kind() + " at " + version;
        assertThat(read.kind()).as(as).isEqualTo(written.kind());
        assertThat(read.count()).as(as).isEqualTo(written.count());
        assertThat(read.perPartitionCount()).as(as).isEqualTo(written.perPartitionCount());
        assertThat(read.isDistinct()).as(as).isEqualTo(written.isDistinct());
        assertThat(read.toString()).as(as).isEqualTo(written.toString());
    }

    private interface Writer
    {
        void write(DataOutputBuffer out) throws IOException;
    }

    private static byte[] expected(int ordinal, Writer body) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeByte(ordinal);
            body.write(out);
            return out.toByteArray();
        }
    }

    private static byte[] serialize(DataLimits limits, int version, TableMetadata metadata) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            DataLimits.serializer.serialize(limits, out, version, metadata.comparator);
            byte[] bytes = out.toByteArray();
            assertThat(DataLimits.serializer.serializedSize(limits, version, metadata.comparator)).isEqualTo(bytes.length);
            try (DataInputBuffer in = new DataInputBuffer(bytes))
            {
                assertThat(DataLimits.serializer.deserialize(in, version, metadata).kind()).isEqualTo(limits.kind());
            }
            return bytes;
        }
    }

    private static DataLimits deserialize(byte[] bytes, int version, TableMetadata metadata) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes))
        {
            return DataLimits.serializer.deserialize(in, version, metadata);
        }
    }

    @Test
    public void byteLimitIsOnlySerializedFrom60() throws IOException
    {
        for (MessagingService.Version version : MessagingService.Version.supportedVersions())
        {
            // The 4.0 and 5.0 format contains only the kind, row limits and distinct flag. DataStax 6.0 adds whether
            // the bytes count as DataStax 5.0 does.
            byte[] expected = MessagingService.carriesBytesCount(version.value)
                              ? new byte[] { 0, 19, 17, 13, 0, 0 }
                              : MessagingService.supportsBytesLimit(version.value)
                                ? new byte[] { 0, 19, 17, 13, 0 }
                                : new byte[] { 0, 19, 17, 0 };
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                DataLimits.serializer.serialize(cqlLimitsForPagingInBytes, out, version.value, comparatorSimple);
                assertThat(out.asNewBuffer()).isEqualTo(ByteBuffer.wrap(expected));
            }
        }
    }

    /**
     * Whether the bytes count as DataStax 5.0 does goes with the limits from DS 30, and follows the version before:
     * the DataStax versions before DS 30 count so. The limits made from limits with a bytes limit keep it.
     */
    @Test
    public void dataStax50BytesCountSerialization() throws IOException
    {
        for (DataLimits limits : new DataLimits[]{ cqlLimitsForPagingInBytes, cqlLimitsForPagingInBytesWithLastRow,
                                                   groupByLimitsForPagingInBytes, groupByLimitsForPagingInBytesWithLastRow })
        {
            assertThat(limits.countsBytesAsDataStax50()).isFalse();
            DataLimits dataStax50 = roundTrip(limits, MessagingService.VERSION_DS_22);
            assertThat(dataStax50.countsBytesAsDataStax50()).isTrue();
            assertThat(roundTrip(dataStax50, MessagingService.VERSION_DS_30).countsBytesAsDataStax50()).isTrue();
            assertThat(roundTrip(limits, MessagingService.VERSION_DS_30).countsBytesAsDataStax50()).isFalse();
            assertThat(roundTrip(dataStax50, MessagingService.VERSION_60).countsBytesAsDataStax50()).isFalse();

            assertThat(dataStax50.withCountedLimit(3).countsBytesAsDataStax50()).isTrue();
            assertThat(dataStax50.withBytesLimit(3).countsBytesAsDataStax50()).isTrue();
            assertThat(dataStax50.withoutState().countsBytesAsDataStax50()).isTrue();
            if (!dataStax50.isPagingContinuation())
                assertThat(dataStax50.forPaging(PageSize.inRows(3)).countsBytesAsDataStax50()).isTrue();
        }
        assertThat(roundTrip(cqlLimitsForPagingInBytes, MessagingService.VERSION_DS_22).forShortReadRetry(3).countsBytesAsDataStax50()).isTrue();
    }

    /**
     * Only a read with a bytes limit at a DataStax 4.0 version comes from a DataStax 4.0 coordinator, which counts the
     * bytes as DataStax 4.0 does.
     */
    @Test
    public void testBytesCountOfReadsFromDataStax40() throws IOException
    {
        for (DataLimits limits : new DataLimits[]{ cqlLimitsForPagingInBytes, cqlLimitsForPagingInBytesWithLastRow,
                                                   groupByLimitsForPagingInBytes, groupByLimitsForPagingInBytesWithLastRow })
        {
            assertThat(roundTrip(limits, MessagingService.VERSION_DS_12).countsBytesAsDataStax40()).isTrue();
            assertThat(roundTrip(limits, MessagingService.VERSION_DS_20).countsBytesAsDataStax40()).isFalse();
            assertThat(roundTrip(limits, MessagingService.VERSION_60).countsBytesAsDataStax40()).isFalse();
            assertThat(limits.countsBytesAsDataStax40()).isFalse();
        }
        assertThat(roundTrip(cqlLimitsForPagingInRows, MessagingService.VERSION_DS_12).countsBytesAsDataStax40()).isFalse();

        long now = 1000;
        DataLimits page = DataLimits.cqlLimits(NO_LIMIT).forPaging(PageSize.inBytes(120));
        assertThat(countedRows(roundTrip(page, MessagingService.VERSION_DS_12, ROWS), now)).isEqualTo(2);
        assertThat(countedRows(roundTrip(page, MessagingService.VERSION_DS_20, ROWS), now)).isEqualTo(1);
        assertThat(countedRows(page, now)).isEqualTo(1);
    }

    /** The rows that the limits' counter takes from a partition of three rows of {@link #row}. */
    private static int countedRows(DataLimits limits, long now)
    {
        PartitionUpdate.Builder update = PartitionUpdate.builder(ROWS, ByteBufferUtil.bytes(0), ROWS.regularAndStaticColumns(), 3);
        for (int ck = 0; ck < 3; ck++)
            update.add(row(ck, now, DeletionTime.LIVE));
        DataLimits.Counter counter = limits.newCounter(now, false, true, false);
        try (UnfilteredRowIterator rows = counter.applyTo(update.build().unfilteredIterator()))
        {
            while (rows.hasNext())
                rows.next();
        }
        return counter.counted();
    }

    /**
     * A row of the given clustering with an expiring liveness, a live cell of v, a cell tombstone of w, and a live, an
     * expiring and a deleted cell of m with the given complex deletion.
     */
    private static Row row(int ck, long now, DeletionTime complexDeletion)
    {
        ColumnMetadata v = ROWS.getColumn(ByteBufferUtil.bytes("v"));
        ColumnMetadata w = ROWS.getColumn(ByteBufferUtil.bytes("w"));
        ColumnMetadata m = ROWS.getColumn(ByteBufferUtil.bytes("m"));
        long timestamp = now * 1000000;
        ByteBuffer one = ByteBufferUtil.bytes(1);
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.make(ByteBufferUtil.bytes(ck)));
        builder.addPrimaryKeyLivenessInfo(LivenessInfo.expiring(timestamp, 10, now));
        builder.addCell(BufferCell.live(v, timestamp, one));
        builder.addCell(BufferCell.tombstone(w, timestamp, now));
        builder.addComplexDeletion(m, complexDeletion);
        builder.addCell(BufferCell.live(m, timestamp, one, CellPath.create(ByteBufferUtil.bytes(1))));
        builder.addCell(BufferCell.expiring(m, timestamp, 10, now, one, CellPath.create(ByteBufferUtil.bytes(2))));
        builder.addCell(BufferCell.tombstone(m, timestamp, now, CellPath.create(ByteBufferUtil.bytes(3))));
        return builder.build();
    }

    private DataLimits roundTrip(DataLimits limits, int version) throws IOException
    {
        return roundTrip(limits, version, metadataSimple);
    }

    private static DataLimits roundTrip(DataLimits limits, int version, TableMetadata metadata) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            DataLimits.serializer.serialize(limits, out, version, metadata.comparator);
            try (DataInputBuffer in = new DataInputBuffer(out.getData()))
            {
                return DataLimits.serializer.deserialize(in, version, metadata);
            }
        }
    }

    /**
     * DataStax 5.0 counts nothing for a complex column whose deletion isn't live, and the live size of the rest of a
     * row, as Apache 6.0 does.
     */
    @Test
    public void testDataStax50LiveDataSize()
    {
        TableMetadata metadata = TableMetadata.builder("ks", "complex")
                                              .addPartitionKeyColumn("pk", Int32Type.instance)
                                              .addClusteringColumn("ck", Int32Type.instance)
                                              .addRegularColumn("v", Int32Type.instance)
                                              .addRegularColumn("m", MapType.getInstance(Int32Type.instance, Int32Type.instance, true))
                                              .build();
        ColumnMetadata v = metadata.getColumn(ColumnIdentifier.getInterned("v", false));
        ColumnMetadata m = metadata.getColumn(ColumnIdentifier.getInterned("m", false));
        long now = 1000;
        long timestamp = now * 1000000;
        Cell<?> simple = BufferCell.live(v, timestamp, ByteBufferUtil.bytes(0));
        Cell<?> live = BufferCell.live(m, timestamp, ByteBufferUtil.bytes(1), CellPath.create(ByteBufferUtil.bytes(1)));
        Cell<?> expired = BufferCell.expiring(m, timestamp, 10, now - 20, ByteBufferUtil.bytes(2), CellPath.create(ByteBufferUtil.bytes(2)));

        Row appended = row(m, LivenessInfo.expiring(timestamp, 10, now - 20), simple, DeletionTime.LIVE, live, expired);
        assertThat(DataLimits.dataStax50LiveDataSize(appended, now)).isEqualTo(appended.liveDataSize(now));

        Row overwritten = row(m, LivenessInfo.create(timestamp), simple, DeletionTime.build(timestamp - 1, now), live, expired);
        Row withoutMap = row(m, LivenessInfo.create(timestamp), simple, DeletionTime.LIVE);
        assertThat(overwritten.liveDataSize(now)).isGreaterThan(withoutMap.liveDataSize(now));
        assertThat(DataLimits.dataStax50LiveDataSize(overwritten, now)).isEqualTo(withoutMap.liveDataSize(now));

        // the same for rows from a trie memtable
        assertThat(DataLimits.dataStax50LiveDataSize(TrieBackedRow.from(metadata, appended), now)).isEqualTo(appended.liveDataSize(now));
        assertThat(DataLimits.dataStax50LiveDataSize(TrieBackedRow.from(metadata, overwritten), now)).isEqualTo(withoutMap.liveDataSize(now));
    }

    private static Row row(ColumnMetadata complex, LivenessInfo liveness, Cell<?> simple, DeletionTime complexDeletion, Cell<?>... cells)
    {
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.make(ByteBufferUtil.bytes(0)));
        builder.addPrimaryKeyLivenessInfo(liveness);
        builder.addCell(simple);
        if (!complexDeletion.isLive())
            builder.addComplexDeletion(complex, complexDeletion);
        for (Cell<?> cell : cells)
            builder.addCell(cell);
        return builder.build();
    }

    @Test
    public void toStringTest()
    {
        String lastRetKeyStr = String.format("lastReturnedKey=%s", ByteBufferUtil.bytesToHex(lastReturnedKey));
        String lastRetKeyRemainingStr = "lastReturnedKeyRemaining=5";

        assertThat(cqlLimits.toString()).contains("LIMIT 19").contains("PER PARTITION LIMIT 17").doesNotContain("BYTES LIMIT");
        assertThat(cqlLimitsForPagingInRows.toString()).contains("LIMIT 13").contains("PER PARTITION LIMIT 17").doesNotContain("BYTES LIMIT");
        assertThat(cqlLimitsForPagingInBytes.toString()).contains("BYTES LIMIT 13").contains("LIMIT 19").contains("PER PARTITION LIMIT 17");
        assertThat(cqlLimitsForPagingInRowsWithLastRow.toString()).contains("LIMIT 13").contains("PER PARTITION LIMIT 17").doesNotContain("BYTES LIMIT").contains(lastRetKeyStr).contains(lastRetKeyRemainingStr);
        assertThat(cqlLimitsForPagingInBytesWithLastRow.toString()).contains("BYTES LIMIT 13").contains("LIMIT 19").contains("PER PARTITION LIMIT 17").contains(lastRetKeyStr).contains(lastRetKeyRemainingStr);

        assertThat(groupByLimits.toString()).contains("GROUP LIMIT 19").contains("GROUP PER PARTITION LIMIT 17").doesNotContain("BYTES LIMIT");
        assertThat(groupByLimitsForPagingInRows.toString()).contains("GROUP LIMIT 19").contains("GROUP PER PARTITION LIMIT 17").contains("LIMIT 13").doesNotContain("BYTES LIMIT");
        assertThat(groupByLimitsForPagingInBytes.toString()).contains("GROUP LIMIT 19").contains("GROUP PER PARTITION LIMIT 17").contains("BYTES LIMIT 13");
        assertThat(groupByLimitsForPagingInRowsWithLastRow.toString()).contains("GROUP LIMIT 19").contains("GROUP PER PARTITION LIMIT 17").contains("LIMIT 13").doesNotContain("BYTES LIMIT").contains(lastRetKeyStr).contains(lastRetKeyRemainingStr);
        assertThat(groupByLimitsForPagingInBytesWithLastRow.toString()).contains("GROUP LIMIT 19").contains("GROUP PER PARTITION LIMIT 17").contains("BYTES LIMIT 13").contains(lastRetKeyStr).contains(lastRetKeyRemainingStr);
    }

    private void checkSerialization(MessagingService.Version version, DataLimits limits, String name)
    {
        String msg = String.format("serialization of %s for version %s", name, version);
        int size = (int) DataLimits.serializer.serializedSize(limits, version.value, comparatorSimple);
        try (DataOutputBuffer out = new DataOutputBuffer(2 * size))
        {
            DataLimits.serializer.serialize(limits, out, version.value, comparatorSimple);
            out.flush();
            assertThat(out.getLength()).describedAs(msg).isEqualTo(size);
            try (DataInputBuffer in = new DataInputBuffer(out.getData()))
            {
                DataLimits deserializedLimits = DataLimits.serializer.deserialize(in, version.value, metadataSimple);
                assertThat(deserializedLimits.count()).describedAs(msg).isEqualTo(limits.count());

                if (MessagingService.supportsBytesLimit(version.value))
                    assertThat(deserializedLimits.bytes()).describedAs(msg).isEqualTo(limits.bytes());
                else
                    assertThat(deserializedLimits.bytes()).describedAs(msg).isEqualTo(NO_LIMIT);

                assertThat(deserializedLimits.rows()).describedAs(msg).isEqualTo(limits.rows());
                assertThat(deserializedLimits.perPartitionCount()).describedAs(msg).isEqualTo(limits.perPartitionCount());
                assertThat(deserializedLimits.isDistinct()).describedAs(msg).isEqualTo(limits.isDistinct());
                assertThat(deserializedLimits.isUnlimited()).describedAs(msg).isEqualTo(limits.isUnlimited());
                assertThat(deserializedLimits.kind()).describedAs(msg).isEqualTo(limits.kind());
                assertThat(deserializedLimits.isGroupByLimit()).describedAs(msg).isEqualTo(limits.isGroupByLimit());
            }
            catch (IOException | RuntimeException e)
            {
                logger.error("Failed to deserialize: " + msg, e);
                fail(msg);
            }
        }
        catch (IOException | RuntimeException e)
        {
            logger.error("Failed to serialize: " + msg, e);
            fail(msg);
        }
    }

    @Test
    public void verifyApplyingCqlLimits()
    {
        int rowSize = makeSimpleRow().dataSize();

        verifyApplyingCqlLimits(DataLimits.cqlLimits(3), 7, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(7), 3, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(3, 5), 7, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(3, 7), 5, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(5, 3), 7, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(5, 7), 3, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(7, 5), 3, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(7, 3), 5, 3);

        verifyApplyingCqlLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inRows(3)), 15, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inRows(7)), 15, 5);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inBytes(3 * rowSize)), 15, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inBytes(7 * rowSize)), 15, 5);

        verifyApplyingCqlLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inRows(3)), 15, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inRows(7)), 15, 5);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inBytes(3 * rowSize)), 15, 3);
        verifyApplyingCqlLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inBytes(7 * rowSize)), 15, 5);
    }

    @Test
    public void forPagingTest()
    {
        assertDataLimits(DataLimits.cqlLimits(10), 10, 10, NO_LIMIT, NO_LIMIT);
        assertDataLimits(DataLimits.cqlLimits(10, 5), 10, 10, NO_LIMIT, 5);
        assertDataLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inRows(3)), 3, 3, NO_LIMIT, 5);
        assertDataLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inRows(13)), 10, 10, NO_LIMIT, 5);
        assertDataLimits(DataLimits.cqlLimits(10, 5).forPaging(PageSize.inBytes(128)), 10, 10, 128, 5);
    }

    private void assertDataLimits(DataLimits limits, int count, int rows, int bytes, int perPartitionCount)
    {
        assertThat(limits.count()).isEqualTo(count);
        assertThat(limits.rows()).isEqualTo(rows);
        assertThat(limits.bytes()).isEqualTo(bytes);
        assertThat(limits.perPartitionCount()).isEqualTo(perPartitionCount);
    }

    private Row makeSimpleRow()
    {
        rowBuilder.newRow(Clustering.EMPTY);
        rowBuilder.addCell(BufferCell.live(metadataSimple.getColumn(vCol), past1InMs, Int32Type.instance.decompose(1)));
        return rowBuilder.build();
    }

    private void verifyApplyingCqlLimits(DataLimits limits, int cnt, int expectedRows)
    {
        TableMetadata metadata = metadataSimple;
        RowIterator rowIt = createRowIterator(pk(1), metadata, metadata.regularAndStaticColumns(), Rows.EMPTY_STATIC_ROW, cnt, i -> makeSimpleRow());
        assertThat(verifyRowIterator(rowIt, cnt, limits)).isEqualTo(expectedRows);
    }

    private int verifyRowIterator(RowIterator rowIterator, int rowsCnt, DataLimits limits)
    {
        DataLimits.Counter counter = limits.newCounter(nowInSec, true, true, false);
        RowIterator limRowIt = counter.applyTo(rowIterator);

        assertCounter(counter, 0, 0, 0, 0);

        AtomicInteger i = new AtomicInteger(0);
        AtomicInteger s = new AtomicInteger(0);
        AtomicInteger lastRowSize = new AtomicInteger(0);
        limRowIt.forEachRemaining(row -> {
            assertThat(row).isNotNull();
            int n = i.incrementAndGet();
            int rowSize = row.dataSize();
            lastRowSize.set(rowSize);
            int dataSize = s.addAndGet(rowSize);
            assertCounter(counter, n, n, n, limits.bytes() < NO_LIMIT ? dataSize : 0);
        });

        int rowsLimit = Math.min(limits.count(), limits.perPartitionCount());

        assertThat(i.get()).isLessThanOrEqualTo(Math.min(rowsCnt, rowsLimit));
        assertThat(s.get() - lastRowSize.get()).isLessThanOrEqualTo(limits.bytes());
        assertThat(counter.isDone()).isEqualTo(i.get() == limits.rows() || s.get() >= limits.bytes());
        assertThat(counter.isDoneForPartition()).isEqualTo(counter.isDone() || i.get() == limits.perPartitionCount());
        return i.get();
    }

    private static void assertCounter(DataLimits.Counter counter, int counted, int rowsCountedInPartition, int rowsCounted, int bytesCounted)
    {
        assertThat(counter.counted()).isEqualTo(counted);
        assertThat(counter.rowsCounted()).isEqualTo(rowsCounted);
        assertThat(counter.bytesCounted()).isEqualTo(bytesCounted);
        assertThat(counter.rowsCountedInCurrentPartition()).isEqualTo(rowsCountedInPartition);
    }

    private RowIterator createRowIterator(DecoratedKey partitionKey, TableMetadata metadata, RegularAndStaticColumns columns, Row staticRow, int count, IntFunction<Row> rowGen)
    {
        AtomicInteger idx = new AtomicInteger(0);
        RowIterator rowIterator = mock(RowIterator.class);
        when(rowIterator.hasNext()).thenAnswer(ignored -> idx.get() < count);
        when(rowIterator.isEmpty()).thenReturn(count > 0);
        when(rowIterator.next()).thenAnswer(ignored -> {
            int i = idx.getAndIncrement();
            if (i >= count)
                throw new NoSuchElementException();
            return rowGen.apply(i);
        });
        when(rowIterator.isReverseOrder()).thenReturn(false);
        when(rowIterator.staticRow()).thenReturn(staticRow);
        when(rowIterator.partitionKey()).thenReturn(partitionKey);
        when(rowIterator.metadata()).thenReturn(metadata);
        when(rowIterator.columns()).thenReturn(columns);
        return rowIterator;
    }

    private PartitionIterator createPartitionIterator(int partitionCount, IntFunction<RowIterator> rowIteratorGen)
    {
        AtomicInteger partitionIdx = new AtomicInteger(0);

        PartitionIterator partitionIterator = mock(PartitionIterator.class);
        when(partitionIterator.hasNext()).thenAnswer(ignored -> partitionIdx.get() < partitionCount);
        when(partitionIterator.next()).thenAnswer(ignored -> {
            int idx = partitionIdx.getAndIncrement();
            if (idx >= partitionCount)
                throw new NoSuchElementException();
            return rowIteratorGen.apply(idx);
        });

        return partitionIterator;
    }

    private DecoratedKey pk(int i)
    {
        ByteBuffer key = Int32Type.instance.decompose(i);
        return new BufferDecoratedKey(DatabaseDescriptor.getPartitioner().getToken(key), key);
    }
}
