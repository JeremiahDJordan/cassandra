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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

import com.google.common.collect.Iterables;
import com.google.common.io.Files;

import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.exceptions.UnknownColumnException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.PartitionDescriptor;
import org.apache.cassandra.io.sstable.SSTableCursorReader;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.UnfilteredDescriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.db.rows.UnfilteredSerializerTest.INT_DELETION_TIME_ROW;
import static org.apache.cassandra.db.rows.UnfilteredSerializerTest.UINT_DELETION_TIME_ROW;
import static org.apache.cassandra.db.rows.UnfilteredSerializerTest.setsRow;
import static org.apache.cassandra.db.rows.UnfilteredSerializerTest.setsStats;
import static org.apache.cassandra.db.rows.UnfilteredSerializerTest.setsTable;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.CELL_END;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.CELL_HEADER_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.CELL_VALUE_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.DONE;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.PARTITION_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.ROW_START;
import static org.assertj.core.api.Assertions.assertThat;


public class SerializationHeaderTest
{
    private static final String KEYSPACE = "SerializationHeaderTest";

    private final static Version versionWithExplicitFrozenTuples;
    private final static Version versionWithImplicitFrozenTuples;

    static
    {
        DatabaseDescriptor.daemonInitialization();

        versionWithImplicitFrozenTuples = BtiFormat.getInstance().getVersion("cb");
        assertThat(versionWithImplicitFrozenTuples.hasImplicitlyFrozenTuples()).isTrue();

        versionWithExplicitFrozenTuples = BtiFormat.getInstance().getVersion("cc");
        assertThat(versionWithExplicitFrozenTuples.hasImplicitlyFrozenTuples()).isFalse();
    }

    /** The schema, the header and its component all share one clustering-type array (no copy). */
    @Test
    public void testClusteringTypesSharingContract()
    {
        TableMetadata schema = TableMetadata.builder(KEYSPACE, "testClusteringTypesSharingContract")
                                            .addPartitionKeyColumn("k", Int32Type.instance)
                                            .addClusteringColumn("c", Int32Type.instance)
                                            .build();

        AbstractType<?>[] schemaTypes = schema.comparator.subtypes();
        SerializationHeader header = SerializationHeader.makeWithoutStats(schema);
        Assert.assertSame(schemaTypes, header.clusteringTypes());
        Assert.assertSame(schemaTypes, header.toComponent().getClusteringTypes());
        Assert.assertArrayEquals(new AbstractType<?>[]{ Int32Type.instance }, schemaTypes);
    }

    @Test
    public void testComponentEqualityIsContentBased() throws Exception
    {
        Function<String, TableMetadata> schema = name -> TableMetadata.builder(KEYSPACE, name)
                                                                      .addPartitionKeyColumn("k", Int32Type.instance)
                                                                      .addClusteringColumn("c1", Int32Type.instance)
                                                                      .addClusteringColumn("c2", LongType.instance)
                                                                      .addRegularColumn("v", Int32Type.instance)
                                                                      .build();

        // distinct TableMetadata instances, hence distinct clusteringTypes arrays with equal content
        SerializationHeader.Component component = SerializationHeader.makeWithoutStats(schema.apply("t")).toComponent();
        SerializationHeader.Component same = SerializationHeader.makeWithoutStats(schema.apply("t")).toComponent();
        Assert.assertEquals(component, same);
        Assert.assertEquals(component.hashCode(), same.hashCode());

        TableMetadata otherClustering = TableMetadata.builder(KEYSPACE, "t")
                                                    .addPartitionKeyColumn("k", Int32Type.instance)
                                                    .addClusteringColumn("c1", Int32Type.instance)
                                                    .addRegularColumn("v", Int32Type.instance)
                                                    .build();
        Assert.assertNotEquals(component, SerializationHeader.makeWithoutStats(otherClustering).toComponent());

        SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SerializationHeader.serializer.serialize(format.getLatestVersion(), component, out);
            SerializationHeader.Component deserialized =
                SerializationHeader.serializer.deserialize(format.getLatestVersion(), new DataInputBuffer(out.buffer(), true));
            Assert.assertEquals(component, deserialized);
            Assert.assertEquals(component.hashCode(), deserialized.hashCode());
        }
    }

    @Test
    public void testToStringRendersClusteringTypes() throws UnknownColumnException
    {
        TableMetadata schema = TableMetadata.builder(KEYSPACE, "testToStringRendersClusteringTypes")
                                            .addPartitionKeyColumn("k", Int32Type.instance)
                                            .addClusteringColumn("c1", Int32Type.instance)
                                            .addClusteringColumn("c2", LongType.instance)
                                            .build();

        SerializationHeader.Component component = SerializationHeader.makeWithoutStats(schema).toComponent();
        String expectedTypes = Int32Type.instance + ", " + LongType.instance;
        Assert.assertTrue(component.toString(), component.toString().contains("cks=[" + expectedTypes + ']'));
        Assert.assertTrue(toHeader(component, schema).toString(),
                          toHeader(component, schema).toString().contains("cks=[" + expectedTypes + ']'));
    }

    /**
     * Common case: schema unchanged since the SSTable was written.
     */
    @Test
    public void testTypeMapNullWhenNoSchemaChanges() throws UnknownColumnException
    {
        TableMetadata schema = TableMetadata.builder(KEYSPACE, "testTypeMapNull")
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addRegularColumn("v", Int32Type.instance)
                .build();

        SerializationHeader.Component component = SerializationHeader.makeWithoutStats(schema).toComponent();
        SerializationHeader header = toHeader(component, schema);

        ColumnMetadata v = schema.getColumn(ColumnIdentifier.getInterned("v", false));
        // typeMap == null => getType() returns exactly column.type (same object reference)
        Assert.assertSame(v.type, header.getType(v));
    }

    /**
     * ALTER TABLE scenario: column was written as Int32Type, schema now has LongType.
     * toHeader() must retain typeMap so getType() returns the on-disk Int32Type and
     * not the current schema LongType, which would corrupt deserialization.
     */
    @Test
    public void testTypeMapNonNullWhenColumnTypeChanged() throws UnknownColumnException
    {
        ColumnIdentifier v = ColumnIdentifier.getInterned("v", false);
        TableMetadata schemaAtWrite = TableMetadata.builder(KEYSPACE, "testTypeMapNonNull")
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addRegularColumn("v", Int32Type.instance)
                .build();
        TableMetadata schemaAfterAlter = TableMetadata.builder(KEYSPACE, "testTypeMapNonNull")
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addRegularColumn("v", LongType.instance) // type is changed
                .build();

        SerializationHeader.Component component = SerializationHeader.makeWithoutStats(schemaAtWrite).toComponent();
        SerializationHeader header = toHeader(component, schemaAfterAlter);

        ColumnMetadata vNew = schemaAfterAlter.getColumn(v);
        // getType() must return the on-disk Int32Type, not the current LongType
        Assert.assertEquals(Int32Type.instance, header.getType(vNew));
    }

    /**
     * Column was dropped at the same type it was written with — no actual type mismatch.
     */
    @Test
    public void testTypeMapNullForDroppedColumnWithSameType() throws UnknownColumnException
    {
        ColumnIdentifier v = ColumnIdentifier.getInterned("v", false);
        TableMetadata schemaAtWrite = TableMetadata.builder(KEYSPACE, "testTypeMapDroppedSame")
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addRegularColumn("v", Int32Type.instance)
                .build();
        ColumnMetadata vColumn = schemaAtWrite.getColumn(v);
        TableMetadata schemaAfterDrop = schemaAtWrite.unbuild().recordColumnDrop(vColumn, 0L).build();

        SerializationHeader.Component component = SerializationHeader.makeWithoutStats(schemaAtWrite).toComponent();
        SerializationHeader header = toHeader(component, schemaAfterDrop);

        ColumnMetadata vDropped = schemaAfterDrop.getDroppedColumn(vColumn.name.bytes);
        // disk type == dropped type => typeMap null => same reference
        Assert.assertSame(vDropped.type, header.getType(vDropped));
        Assert.assertEquals(Int32Type.instance, header.getType(vDropped));
    }

    /**
     * Column was altered from Int32Type to LongType and then dropped.
     * An SSTable written before the ALTER stores Int32Type on disk, but the drop record
     * has LongType. The type mismatch must be detected and typeMap retained so
     * the Int32Type bytes can still be skipped correctly.
     */
    @Test
    public void testTypeMapNonNullForDroppedColumnWithChangedType() throws UnknownColumnException
    {
        ColumnIdentifier v = ColumnIdentifier.getInterned("v", false);
        TableMetadata schemaAtWrite = TableMetadata.builder(KEYSPACE, "testTypeMapDroppedChanged")
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addRegularColumn("v", Int32Type.instance)
                .build();
        TableMetadata schemaWithAlteredType = TableMetadata.builder(KEYSPACE, "testTypeMapDroppedChanged")
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addRegularColumn("v", LongType.instance) // type is changed
                .build();
        ColumnMetadata vLong = schemaWithAlteredType.getColumn(v);
        TableMetadata schemaAfterDrop = schemaWithAlteredType.unbuild()
                                                             .recordColumnDrop(vLong, 0L) // drop the value column
                                                             .build();

        SerializationHeader.Component component = SerializationHeader.makeWithoutStats(schemaAtWrite).toComponent();
        SerializationHeader header = toHeader(component, schemaAfterDrop);

        ColumnMetadata vDropped = schemaAfterDrop.getDroppedColumn(vLong.name.bytes);
        // disk type (Int32) != drop-record type (Long) => typeMap retained, returns Int32
        Assert.assertEquals(Int32Type.instance, header.getType(vDropped));
        Assert.assertNotSame(vDropped.type, header.getType(vDropped));
    }

    /**
     * Static-column variant of {@link #testTypeMapNonNullWhenColumnTypeChanged}.
     * The mismatch detection in toHeader() iterates staticColumns and regularColumns through
     * the same loop; this covers the static branch.
     */
    @Test
    public void testTypeMapNonNullWhenStaticColumnTypeChanged() throws UnknownColumnException
    {
        ColumnIdentifier s = ColumnIdentifier.getInterned("s", false);
        TableMetadata schemaAtWrite = TableMetadata.builder(KEYSPACE, "testTypeMapNonNullStatic")
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addStaticColumn("s", Int32Type.instance)
                .build();
        TableMetadata schemaAfterAlter = TableMetadata.builder(KEYSPACE, "testTypeMapNonNullStatic")
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addStaticColumn("s", LongType.instance) // static column type is changed
                .build();

        SerializationHeader.Component component = SerializationHeader.makeWithoutStats(schemaAtWrite).toComponent();
        SerializationHeader header = toHeader(component, schemaAfterAlter);

        ColumnMetadata sNew = schemaAfterAlter.getColumn(s);
        // getType() must return the on-disk Int32Type, not the current LongType
        Assert.assertEquals(Int32Type.instance, header.getType(sNew));
    }

    /**
     * Multi-cell vs frozen collections serialize differently and CollectionType.equals
     * checks isMultiCell. A schema flipping a list from multi-cell to frozen (or vice versa)
     * must be detected as a type mismatch so typeMap is retained.
     */
    @Test
    public void testTypeMapNonNullWhenCollectionMultiCellChanged() throws UnknownColumnException
    {
        ColumnIdentifier v = ColumnIdentifier.getInterned("v", false);
        ListType<Integer> multiCellList = ListType.getInstance(Int32Type.instance, true);
        ListType<Integer> frozenList = ListType.getInstance(Int32Type.instance, false);

        TableMetadata schemaAtWrite = TableMetadata.builder(KEYSPACE, "testTypeMapNonNullCollection")
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addRegularColumn("v", multiCellList)
                .build();
        TableMetadata schemaAfterFreeze = TableMetadata.builder(KEYSPACE, "testTypeMapNonNullCollection")
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addRegularColumn("v", frozenList) // multi-cell -> frozen
                .build();

        SerializationHeader.Component component = SerializationHeader.makeWithoutStats(schemaAtWrite).toComponent();
        SerializationHeader header = toHeader(component, schemaAfterFreeze);

        ColumnMetadata vNew = schemaAfterFreeze.getColumn(v);
        // getType() must return the on-disk multi-cell list, not the frozen schema type
        Assert.assertEquals(multiCellList, header.getType(vNew));
    }

    @Test
    public void testWrittenAsDifferentKind() throws Exception
    {
        SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();
        final String tableName = "testWrittenAsDifferentKind";
        ColumnIdentifier v = ColumnIdentifier.getInterned("v", false);
        TableMetadata schemaWithStatic = TableMetadata.builder(KEYSPACE, tableName)
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addStaticColumn("v", Int32Type.instance)
                .build();
        TableMetadata schemaWithRegular = TableMetadata.builder(KEYSPACE, tableName)
                .addPartitionKeyColumn("k", Int32Type.instance)
                .addClusteringColumn("c", Int32Type.instance)
                .addRegularColumn("v", Int32Type.instance)
                .build();
        ColumnMetadata columnStatic = schemaWithStatic.getColumn(v);
        ColumnMetadata columnRegular = schemaWithRegular.getColumn(v);
        schemaWithStatic = schemaWithStatic.unbuild().recordColumnDrop(columnRegular, 0L).build();
        schemaWithRegular = schemaWithRegular.unbuild().recordColumnDrop(columnStatic, 0L).build();

        SSTableReader readerWithStatic = null;
        SSTableReader readerWithRegular = null;
        Supplier<SequenceBasedSSTableId> id = Util.newSeqGen();
        File dir = new File(Files.createTempDir());
        try
        {
            BiFunction<TableMetadata, Function<ByteBuffer, Clustering<?>>, Callable<Descriptor>> writer = (schema, clusteringFunction) -> () -> {
                Descriptor descriptor = new Descriptor(format.getLatestVersion(), dir, schema.keyspace, schema.name, id.get());

                SerializationHeader header = SerializationHeader.makeWithoutStats(schema);
                try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, TableMetadataRef.forOfflineTools(schema));
                     SSTableWriter sstableWriter = descriptor.getFormat().getWriterFactory()
                                                             .builder(descriptor)
                                                             .setTableMetadataRef(TableMetadataRef.forOfflineTools(schema))
                                                             .setKeyCount(1)
                                                             .setSerializationHeader(header)
                                                             .setMetadataCollector(new MetadataCollector(schema.comparator))
                                                             .addDefaultComponents(Collections.emptySet())
                                                             .build(txn, null))
                {
                    ColumnMetadata cd = schema.getColumn(v);
                    for (int i = 0 ; i < 5 ; ++i) {
                        final ByteBuffer value = Int32Type.instance.decompose(i);
                        Cell<?> cell = BufferCell.live(cd, 1L, value);
                        Clustering<?> clustering = clusteringFunction.apply(value);
                        Row row = BTreeRow.singleCellRow(clustering, cell);
                        sstableWriter.append(PartitionUpdate.singleRowUpdate(schema, schema.partitioner.decorateKey(value), row).unfilteredIterator());
                    }
                    sstableWriter.finish(false, null);
                    txn.finish();
                }
                return descriptor;
            };

            Descriptor sstableWithRegular = writer.apply(schemaWithRegular, BufferClustering::new).call();
            Descriptor sstableWithStatic = writer.apply(schemaWithStatic, value -> Clustering.STATIC_CLUSTERING).call();
            readerWithStatic = SSTableReader.openNoValidation(null, sstableWithStatic, TableMetadataRef.forOfflineTools(schemaWithRegular));
            readerWithRegular = SSTableReader.openNoValidation(null, sstableWithRegular, TableMetadataRef.forOfflineTools(schemaWithStatic));

            try (ISSTableScanner partitions = readerWithStatic.getScanner()) {
                for (int i = 0 ; i < 5 ; ++i)
                {
                    UnfilteredRowIterator partition = partitions.next();
                    Assert.assertFalse(partition.hasNext());
                    long value = Int32Type.instance.compose(partition.staticRow().getCell(columnStatic).buffer());
                    Assert.assertEquals(value, (long)i);
                }
                Assert.assertFalse(partitions.hasNext());
            }
            try (ISSTableScanner partitions = readerWithRegular.getScanner()) {
                for (int i = 0 ; i < 5 ; ++i)
                {
                    UnfilteredRowIterator partition = partitions.next();
                    long value = Int32Type.instance.compose(((Row)partition.next()).getCell(columnRegular).buffer());
                    Assert.assertEquals(value, i);
                    Assert.assertTrue(partition.staticRow().isEmpty());
                    Assert.assertFalse(partition.hasNext());
                }
                Assert.assertFalse(partitions.hasNext());
            }
        }
        finally
        {
            if (readerWithStatic != null)
                readerWithStatic.selfRef().close();
            if (readerWithRegular != null)
                readerWithRegular.selfRef().close();
            FileUtils.deleteRecursive(dir);
        }
    }

    private static TableMetadata schemaWithClusteringColumns(int clusteringColumns)
    {
        TableMetadata.Builder builder = TableMetadata.builder(KEYSPACE, "testClusteringTypesContainer" + clusteringColumns)
                                                     .addPartitionKeyColumn("k", Int32Type.instance);
        for (int i = 0; i < clusteringColumns; i++)
            builder.addClusteringColumn("c" + i, Int32Type.instance);
        return builder.build();
    }

    private static SerializationHeader toHeader(SerializationHeader.Component component, TableMetadata schema) throws UnknownColumnException
    {
        return component.toHeader("test", schema, DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion(), false);
    }

    private static SerializationHeader deserializeHeader(SerializationHeader header, TableMetadata schema) throws Exception
    {
        SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SerializationHeader.serializer.serialize(format.getLatestVersion(), header.toComponent(), out);
            return SerializationHeader.serializer.deserialize(format.getLatestVersion(),
                                                              new DataInputBuffer(out.buffer(), true))
                                                 .toHeader("test", schema, format.getLatestVersion(), false);
        }
    }

    @Test
    public void testLiveComplexDeletionInSSTables() throws IOException
    {
        TableMetadata sets = setsTable().unbuild().compression(CompressionParams.noCompression()).build();
        Supplier<SequenceBasedSSTableId> id = Util.newSeqGen();
        File dir = new File(Files.createTempDir());
        try
        {
            for (Version version : new Version[]{ BigFormat.getInstance().getVersion("nb"), BtiFormat.getInstance().getVersion("cc"),
                                                  BigFormat.getInstance().getVersion("oa"), BtiFormat.getInstance().getVersion("da") })
            {
                Descriptor descriptor = writeSSTable(version, dir, id, sets, setsRow(sets), setsStats());
                String data = ByteBufferUtil.bytesToHex(ByteBuffer.wrap(Files.toByteArray(descriptor.fileFor(SSTableFormat.Components.DATA).toJavaIOFile())));
                // the row body, after the row flags of the message form: the sizes before it in the sstable depend on the partition
                String body = (version.hasUIntDeletionTime() ? UINT_DELETION_TIME_ROW : INT_DELETION_TIME_ROW).substring(2);
                assertThat(data).as(version.toString()).contains(body);
            }
        }
        finally
        {
            FileUtils.deleteRecursive(dir);
        }
    }

    @Test
    public void testLiveComplexDeletionThroughCursor() throws IOException
    {
        TableMetadata sets = setsTable().unbuild().partitioner(Murmur3Partitioner.instance).build();
        ColumnMetadata a = sets.getColumn(ByteBufferUtil.bytes("a"));
        ColumnMetadata b = sets.getColumn(ByteBufferUtil.bytes("b"));
        Row row = setsRow(sets);
        DeletionTime deletion = row.getComplexColumnData(b).complexDeletion();
        // the deleted column precedes the LIVE one
        Row.Builder reversedBuilder = BTreeRow.unsortedBuilder();
        reversedBuilder.newRow(Clustering.EMPTY);
        reversedBuilder.addComplexDeletion(a, deletion);
        reversedBuilder.addCell(BufferCell.live(a, deletion.markedForDeleteAt() + 1, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(Int32Type.instance.decompose(1))));
        reversedBuilder.addCell(BufferCell.live(b, deletion.markedForDeleteAt() + 1, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(Int32Type.instance.decompose(2))));
        Row reversed = reversedBuilder.build();

        long after2038 = 3_000_000_000L;
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.EMPTY);
        builder.addCell(BufferCell.live(a, 1, ByteBufferUtil.EMPTY_BYTE_BUFFER, CellPath.create(Int32Type.instance.decompose(1))));
        builder.addComplexDeletion(b, DeletionTime.build(1, after2038));
        Row rowAfter2038 = builder.build();

        Supplier<SequenceBasedSSTableId> id = Util.newSeqGen();
        File dir = new File(Files.createTempDir());
        try
        {
            for (Version version : new Version[]{ BigFormat.getInstance().getVersion("nb"), BtiFormat.getInstance().getVersion("cc"),
                                                  BigFormat.getInstance().getVersion("oa"), BtiFormat.getInstance().getVersion("da") })
            {
                Descriptor descriptor = writeSSTable(version, dir, id, sets, row, setsStats());
                assertThat(cursorComplexDeletions(descriptor, sets)).as(version.toString())
                                                                    .containsExactly(Map.entry("a", DeletionTime.LIVE),
                                                                                     Map.entry("b", deletion));
                descriptor = writeSSTable(version, dir, id, sets, reversed, setsStats());
                assertThat(cursorComplexDeletions(descriptor, sets)).as(version.toString())
                                                                    .containsExactly(Map.entry("a", deletion),
                                                                                     Map.entry("b", DeletionTime.LIVE));
                if (version.hasUIntDeletionTime())
                {
                    descriptor = writeSSTable(version, dir, id, sets, rowAfter2038, new EncodingStats(0, after2038, 0));
                    assertThat(cursorComplexDeletions(descriptor, sets)).as(version.toString())
                                                                        .containsExactly(Map.entry("a", DeletionTime.LIVE),
                                                                                         Map.entry("b", DeletionTime.build(1, after2038)));
                }
            }
        }
        finally
        {
            FileUtils.deleteRecursive(dir);
        }
    }

    private static Descriptor writeSSTable(Version version, File dir, Supplier<SequenceBasedSSTableId> id, TableMetadata table, Row row, EncodingStats stats)
    {
        Descriptor descriptor = new Descriptor(version, dir, table.keyspace, table.name, id.get());
        try (LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.WRITE, TableMetadataRef.forOfflineTools(table));
             SSTableWriter writer = descriptor.getFormat().getWriterFactory()
                                              .builder(descriptor)
                                              .setTableMetadataRef(TableMetadataRef.forOfflineTools(table))
                                              .setKeyCount(1)
                                              .setSerializationHeader(new SerializationHeader(true, table, table.regularAndStaticColumns(), stats))
                                              .setMetadataCollector(new MetadataCollector(table.comparator))
                                              .addDefaultComponents(Collections.emptySet())
                                              .build(txn, null))
        {
            writer.append(PartitionUpdate.singleRowUpdate(table, table.partitioner.decorateKey(Int32Type.instance.decompose(0)), row).unfilteredIterator());
            writer.finish(false, null);
            txn.finish();
        }
        return descriptor;
    }

    /** The deletion of each complex column of the sstable's rows, by column name, as {@link SSTableCursorReader} reads it. */
    private static Map<String, DeletionTime> cursorComplexDeletions(Descriptor descriptor, TableMetadata table) throws IOException
    {
        Map<String, DeletionTime> deletions = new LinkedHashMap<>();
        SSTableReader sstable = SSTableReader.openNoValidation(null, descriptor, TableMetadataRef.forOfflineTools(table));
        try (SSTableCursorReader cursor = new SSTableCursorReader(sstable))
        {
            PartitionDescriptor partition = new PartitionDescriptor(table.partitioner.createReusableKey(0));
            UnfilteredDescriptor unfiltered = new UnfilteredDescriptor(sstable.header.clusteringTypes());
            int state = cursor.state();
            while (state != DONE)
            {
                switch (state)
                {
                    case PARTITION_START:
                        state = cursor.readPartitionHeader(partition);
                        break;
                    case ROW_START:
                        state = cursor.readRowHeader(unfiltered);
                        break;
                    case CELL_HEADER_START:
                        state = cursor.readCellHeader();
                        SSTableCursorReader.CellCursor cells = cursor.cellCursor();
                        if (cells.cellColumn.isComplex() && (cells.producedCell || state == CELL_END))
                            deletions.put(cells.cellColumn.name.toString(), DeletionTime.ReusableDeletionTime.copy(cells.complexDeletion));
                        break;
                    case CELL_VALUE_START:
                        state = cursor.skipCellValue();
                        break;
                    default:
                        state = cursor.continueReading();
                }
            }
        }
        finally
        {
            sstable.selfRef().close();
        }
        return deletions;
    }

    @Test
    public void testWithoutDeprecatedSystemColumns()
    {
        TableMetadata system = TableMetadata.builder(SchemaConstants.SCHEMA_KEYSPACE_NAME, "tab")
                                            .addPartitionKeyColumn("k", Int32Type.instance)
                                            .addRegularColumn("v", Int32Type.instance)
                                            .recordDeprecatedSystemColumn("old", Int32Type.instance)
                                            .build();
        assertThat(columnNames(system)).containsExactly("v");

        // a user table keeps the column whatever the drop time
        TableMetadata user = TableMetadata.builder(KEYSPACE, "tab")
                                          .addPartitionKeyColumn("k", Int32Type.instance)
                                          .addRegularColumn("v", Int32Type.instance)
                                          .recordColumnDrop(ColumnMetadata.regularColumn(KEYSPACE, "tab", "old", Int32Type.instance, ColumnMetadata.NO_UNIQUE_ID), Long.MAX_VALUE)
                                          .build();
        assertThat(columnNames(user)).containsExactly("old", "v");
    }

    private static List<String> columnNames(TableMetadata metadata)
    {
        RegularAndStaticColumns columns = RegularAndStaticColumns.builder()
                                                                 .add(metadata.getColumn(ByteBufferUtil.bytes("v")))
                                                                 .add(metadata.getDroppedColumn(ByteBufferUtil.bytes("old")))
                                                                 .build();
        SerializationHeader header = SerializationHeader.make(metadata, columns, EncodingStats.NO_STATS);
        List<String> names = new ArrayList<>();
        for (ColumnMetadata column : header.columns())
            names.add(column.name.toString());
        return names;
    }

    @Test
    public void testDecodeFrozenTuplesEncodedAsNonFrozen() throws UnknownColumnException
    {
        TupleType multicellTupleType = new TupleType(Arrays.asList(Int32Type.instance, Int32Type.instance), true);
        AbstractType<?> frozenTupleType = multicellTupleType.freeze();

        TableMetadata metadata = TableMetadata.builder("ks", "tab")
                                              .addPartitionKeyColumn("k", frozenTupleType)
                                              .addStaticColumn("s", frozenTupleType)
                                              .addClusteringColumn("c", frozenTupleType)
                                              .addRegularColumn("v", frozenTupleType)
                                              .build();

        SerializationHeader.Component component = SerializationHeader.Component.buildComponentForTools(multicellTupleType,
                                                                                                       Arrays.asList(multicellTupleType),
                                                                                                       new LinkedHashMap<>(Map.of(ByteBufferUtil.bytes("s"), multicellTupleType)),
                                                                                                       new LinkedHashMap<>(Map.of(ByteBufferUtil.bytes("v"), multicellTupleType)),
                                                                                                       EncodingStats.NO_STATS);

        SerializationHeader header = component.toHeader("test-descriptor", metadata, versionWithImplicitFrozenTuples, false);
        assertThat(header.keyType().isMultiCell()).isFalse();
        assertThat(header.clusteringTypes()[0].isMultiCell()).isFalse();
        assertThat(header.columns().statics.iterator().next().type.isMultiCell()).isFalse();
        assertThat(header.columns().regulars.iterator().next().type.isMultiCell()).isFalse();

        // Tuples are always fixed regardless of version (type.isTuple() triggers the fix path),
        // so the explicit frozen version should produce the same result as the implicit frozen version.
        SerializationHeader header2 = component.toHeader("test-descriptor", metadata, versionWithExplicitFrozenTuples, false);
        assertThat(header2.keyType().isMultiCell()).isFalse();
        assertThat(header2.clusteringTypes()[0].isMultiCell()).isFalse();
        assertThat(header2.columns().statics.iterator().next().type.isMultiCell()).isFalse();
        assertThat(header2.columns().regulars.iterator().next().type.isMultiCell()).isFalse();
    }

    @Test
    public void testDecodeDroppedUTDsEncodedAsNonFrozenTuples() throws UnknownColumnException
    {
        TupleType multicellTupleType = new TupleType(Arrays.asList(Int32Type.instance, Int32Type.instance), true);

        TableMetadata metadata = TableMetadata.builder("ks", "tab")
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .addStaticColumn("s", Int32Type.instance)
                                              .addClusteringColumn("c", Int32Type.instance)
                                              .addRegularColumn("v", Int32Type.instance)
                                              .recordColumnDrop(ColumnMetadata.regularColumn("ks", "tab", "dv", multicellTupleType, ColumnMetadata.NO_UNIQUE_ID), 0L)
                                              .recordColumnDrop(ColumnMetadata.staticColumn("ks", "tab", "ds", multicellTupleType, ColumnMetadata.NO_UNIQUE_ID), 0L)
                                              .build();

        SerializationHeader.Component component = SerializationHeader.Component.buildComponentForTools(multicellTupleType,
                                                                                                       Arrays.asList(Int32Type.instance),
                                                                                                       new LinkedHashMap<>(Map.of(ByteBufferUtil.bytes("s"), Int32Type.instance,
                                                                                                                                  ByteBufferUtil.bytes("ds"), multicellTupleType)),
                                                                                                       new LinkedHashMap<>(Map.of(ByteBufferUtil.bytes("v"), Int32Type.instance,
                                                                                                                                  ByteBufferUtil.bytes("dv"), multicellTupleType)),
                                                                                                       EncodingStats.NO_STATS);

        SerializationHeader header = component.toHeader("tab", metadata, versionWithImplicitFrozenTuples, false);
        assertThat(Iterables.find(header.columns().regulars, md -> md.name.toString().equals("dv")).type.isMultiCell()).isTrue();
        assertThat(Iterables.find(header.columns().statics, md -> md.name.toString().equals("ds")).type.isMultiCell()).isTrue();

        // Tuples are always fixed regardless of version (type.isTuple() triggers the fix path),
        // so the explicit frozen version should produce the same result as the implicit frozen version.
        SerializationHeader header2 = component.toHeader("tab", metadata, versionWithExplicitFrozenTuples, false);
        assertThat(Iterables.find(header2.columns().regulars, md -> md.name.toString().equals("dv")).type.isMultiCell()).isTrue();
        assertThat(Iterables.find(header2.columns().statics, md -> md.name.toString().equals("ds")).type.isMultiCell()).isTrue();
    }

    /**
     * Verify that DeletionTime.LIVE round-trips correctly through writeDeletionTime/readDeletionTime
     * when the header has realistic (non-epoch) encoding stats. This exercises the fix for the 32-bit
     * overflow bug where Long.MAX_VALUE (LIVE's localDeletionTime) minus a realistic minLocalDeletionTime
     * doesn't fit in an int.
     */
    @Test
    public void testLiveDeletionTimeRoundTrip() throws IOException
    {
        // Use realistic encoding stats — a real compaction would have a recent minLocalDeletionTime,
        // which makes the delta (Long.MAX_VALUE - minLocalDeletionTime) overflow a 32-bit int.
        long realisticTimestamp = System.currentTimeMillis() * 1000;
        long realisticLocalDeletionTime = System.currentTimeMillis() / 1000;
        EncodingStats stats = new EncodingStats(realisticTimestamp, realisticLocalDeletionTime, 0);

        TableMetadata metadata = TableMetadata.builder("ks", "tab")
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .addRegularColumn("v", Int32Type.instance)
                                              .build();
        SerializationHeader header = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), stats);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            header.writeDeletionTime(DeletionTime.LIVE, true, out);

            try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
            {
                DeletionTime result = header.readDeletionTime(in, MessagingService.current_version);
                assertThat(result.isLive()).isTrue();
                assertThat(result).isEqualTo(DeletionTime.LIVE);
            }
        }
    }

    /**
     * Verify that old (broken) sstables where LIVE DeletionTime was written with the overflow bug
     * are still read back as LIVE. In the broken encoding, markedForDeleteAt is Long.MIN_VALUE
     * (correctly delta-encoded) but localDeletionTime is garbage (-1 after 32-bit overflow).
     * The read side should recognize LIVE by markedForDeleteAt == Long.MIN_VALUE and ignore the
     * corrupt localDeletionTime.
     */
    @Test
    public void testLiveDeletionTimeReadBackwardCompatibility() throws IOException
    {
        long realisticTimestamp = System.currentTimeMillis() * 1000;
        long realisticLocalDeletionTime = System.currentTimeMillis() / 1000;
        EncodingStats stats = new EncodingStats(realisticTimestamp, realisticLocalDeletionTime, 0);

        TableMetadata metadata = TableMetadata.builder("ks", "tab")
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .addRegularColumn("v", Int32Type.instance)
                                              .build();
        SerializationHeader header = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), stats);

        // Simulate the old broken encoding: write the timestamp delta for Long.MIN_VALUE (correct),
        // then write -1 as the localDeletionTime delta (what the old code produced from overflow).
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            // Write timestamp: Long.MIN_VALUE - stats.minTimestamp (this is what the old code wrote correctly)
            header.writeTimestamp(Long.MIN_VALUE, out);
            // Write the overflowed localDeletionTime delta: the old broken code cast
            // (Long.MAX_VALUE - minLocalDeletionTime) to int, which wraps to -1 for realistic stats.
            // writeUnsignedVInt32 with -1 (0xFFFFFFFF) produces a specific byte sequence.
            out.writeUnsignedVInt32(-1);

            try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
            {
                DeletionTime result = header.readDeletionTime(in, MessagingService.current_version);
                assertThat(result.isLive()).isTrue();
            }
        }
    }

    @Test
    public void testDeletionTimeOfDataStax40Message() throws IOException
    {
        // the header minimum of a partition holding an overflowed expiration time is negative, and the deltas from it wrap
        long minimum = -1867678643L;
        long valid = Integer.MAX_VALUE - 1;
        EncodingStats stats = new EncodingStats(LivenessInfo.NO_TIMESTAMP, minimum, 0);
        TableMetadata metadata = TableMetadata.builder(KEYSPACE, "testDeletionTimeOfDataStax40Message")
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .addRegularColumn("v", Int32Type.instance)
                                              .build();
        SerializationHeader header = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), stats);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeUnsignedVInt32(0);
            out.writeUnsignedVInt32((int) (valid - minimum));

            try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
            {
                assertThat(header.readLocalDeletionTime(in, MessagingService.VERSION_DS_12)).isEqualTo(minimum);
                assertThat(header.readLocalDeletionTime(in, MessagingService.VERSION_DS_12)).isEqualTo(valid);
            }
        }
    }

    @Test
    public void testDeletionTimeAfter2038() throws IOException
    {
        long localDeletionTime = 2200000000L;
        EncodingStats stats = new EncodingStats(FBUtilities.timestampMicros(), localDeletionTime, 0);
        TableMetadata metadata = TableMetadata.builder(KEYSPACE, "testDeletionTimeAfter2038")
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .addRegularColumn("v", Int32Type.instance)
                                              .build();
        SerializationHeader header = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), stats);
        DeletionTime deletionTime = DeletionTime.build(FBUtilities.timestampMicros(), localDeletionTime);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            EncodingStats.serializer.serialize(stats, out);
            header.writeDeletionTime(deletionTime, true, out);

            try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
            {
                SerializationHeader readHeader = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), EncodingStats.serializer.deserialize(in));
                assertThat(readHeader.readDeletionTime(in, MessagingService.VERSION_50)).isEqualTo(deletionTime);
            }
        }
    }
}
