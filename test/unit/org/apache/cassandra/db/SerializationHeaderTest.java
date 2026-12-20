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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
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
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dsecompat.DseFixtures;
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
import org.apache.cassandra.io.sstable.metadata.MetadataType;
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
import org.apache.cassandra.utils.StorageCompatibilityMode;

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
import static org.assertj.core.api.Assertions.assertThatThrownBy;


public class SerializationHeaderTest
{
    private static final String KEYSPACE = "SerializationHeaderTest";
    private static final String MARSHAL = "org.apache.cassandra.db.marshal.";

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
            header.writeDeletionTime(DeletionTime.LIVE, out);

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

    /**
     * A LIVE deletion time sent to a pre-4.0 peer (a DSE 6 node, in DSE 6 compatibility mode) or written in an sstable
     * in that mode is written with the local deletion time delta that a 32-bit reader, as DSE 6 and Cassandra 3.x
     * have, decodes to {@code Integer.MAX_VALUE}, and is sized so; in that mode also at the versions from 4.0 on
     * without extended deletion times (12, the version of the rows of {@code system.paxos} and
     * {@code system.batches}). The other modes write the LIVE of a message at every version without extended deletion
     * times as the DSE 6 modes do. At the other versions LIVE is written as without a version; other deletion times are
     * written as without a version at every version.
     */
    @Test
    public void testLiveDeletionTimeForPre40Peers() throws IOException
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        long minLocalDeletionTime = System.currentTimeMillis() / 1000;
        EncodingStats stats = new EncodingStats(System.currentTimeMillis() * 1000, minLocalDeletionTime, 0);
        TableMetadata metadata = TableMetadata.builder("ks", "tab")
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .addRegularColumn("v", Int32Type.instance)
                                              .build();
        RegularAndStaticColumns columns = metadata.regularAndStaticColumns();
        SerializationHeader forMessaging = new SerializationHeader(false, metadata, columns, stats);
        SerializationHeader forSSTable = new SerializationHeader(true, metadata, columns, stats);
        DeletionTime deletion = DeletionTime.build(stats.minTimestamp + 10, minLocalDeletionTime + 10);
        int[] pre40 = { MessagingService.VERSION_30, MessagingService.VERSION_3014 };

        StorageCompatibilityMode previous = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            for (MessagingService.Version version : MessagingService.Version.values())
            {
                for (SerializationHeader header : new SerializationHeader[]{ forMessaging, forSSTable })
                {
                    byte[] live = written(header, DeletionTime.LIVE, version.value);
                    if (header == forMessaging && version.supportsExtendedDeletionTime)
                    {
                        assertThat(live).isEqualTo(written(header, DeletionTime.LIVE));
                        continue;
                    }
                    try (DataInputBuffer in = new DataInputBuffer(live))
                    {
                        assertThat(header.readTimestamp(in)).isEqualTo(Long.MIN_VALUE);
                        assertThat((int) in.readUnsignedVInt() + (int) minLocalDeletionTime)
                            .isEqualTo(Integer.MAX_VALUE);
                        assertThat(in.available()).isZero();
                    }
                    // and this software reads it back as LIVE
                    try (DataInputBuffer in = new DataInputBuffer(live))
                    {
                        assertThat(header.readDeletionTime(in, version.value)).isEqualTo(DeletionTime.LIVE);
                    }
                    assertThat(live).isNotEqualTo(written(header, DeletionTime.LIVE));
                }
            }
            for (MessagingService.Version version : MessagingService.Version.values())
            {
                for (SerializationHeader header : new SerializationHeader[]{ forMessaging, forSSTable })
                    assertThat(written(header, deletion, version.value)).isEqualTo(written(header, deletion));
            }
            // the other modes write LIVE in that form in every message at a version from 4.0 on without extended
            // deletion times, 12 included, and with the default encoding at the other versions
            for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
            {
                if (mode.isDse6())
                    continue;
                DatabaseDescriptor.setStorageCompatibilityMode(mode);
                for (MessagingService.Version version : MessagingService.Version.values())
                {
                    if (version.value < MessagingService.VERSION_40)
                        continue;
                    byte[] live = written(forMessaging, DeletionTime.LIVE, version.value);
                    if (!version.supportsExtendedDeletionTime)
                    {
                        try (DataInputBuffer in = new DataInputBuffer(live))
                        {
                            assertThat(forMessaging.readTimestamp(in)).isEqualTo(Long.MIN_VALUE);
                            assertThat((int) in.readUnsignedVInt() + (int) minLocalDeletionTime)
                                .as("%s %s", mode, version)
                                .isEqualTo(Integer.MAX_VALUE);
                            assertThat(in.available()).isZero();
                        }
                        try (DataInputBuffer in = new DataInputBuffer(live))
                        {
                            assertThat(forMessaging.readDeletionTime(in, version.value)).isEqualTo(DeletionTime.LIVE);
                        }
                    }
                    else
                    {
                        assertThat(live).as("%s %s", mode, version).isEqualTo(written(forMessaging, DeletionTime.LIVE));
                    }
                    // a deletion that is not LIVE is written as without a version
                    assertThat(written(forMessaging, deletion, version.value))
                    .as("%s %s", mode, version)
                    .isEqualTo(written(forMessaging, deletion));
                    assertThat(written(forSSTable, DeletionTime.LIVE, version.value))
                    .as("%s %s", mode, version)
                    .isEqualTo(written(forSSTable, DeletionTime.LIVE));
                }
            }
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);

            // a header minimum past 2038 cannot be encoded for a 32-bit reader: refused, as such a deletion time is
            long past2038 = Integer.MAX_VALUE + 1000L;
            EncodingStats pastCap = new EncodingStats(stats.minTimestamp, past2038, 0);
            SerializationHeader pastCapForMessaging = new SerializationHeader(false, metadata, columns, pastCap);
            SerializationHeader pastCapForSSTable = new SerializationHeader(true, metadata, columns, pastCap);
            String refusal = "DSE compatibility mode: local deletion time " + past2038 +
                             " is past 2038 and cannot be serialized at messaging version %d," +
                             " whose deletion times are 32-bit";
            for (int version : pre40)
            {
                try (DataOutputBuffer out = new DataOutputBuffer())
                {
                    assertThatThrownBy(() -> pastCapForMessaging.writeDeletionTime(DeletionTime.LIVE, out, version))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessage(String.format(refusal, version));
                }
                assertThatThrownBy(() -> pastCapForMessaging.deletionTimeSerializedSize(DeletionTime.LIVE, version))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(String.format(refusal, version));
            }
            assertThatThrownBy(() -> written(pastCapForSSTable, DeletionTime.LIVE, MessagingService.VERSION_50))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("DSE 6 compatibility mode: local deletion time " + past2038 +
                            " is past 2038 and cannot be written in an sstable that DSE 6 reads," +
                            " whose deletion times are 32-bit");
            // 12 has 32-bit deletion times too: the rows of system.paxos and system.batches refuse it as well (the
            // commit log of the mode refuses such a time first)
            assertThatThrownBy(() -> written(pastCapForMessaging, DeletionTime.LIVE, MessagingService.VERSION_40))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(String.format(refusal, MessagingService.VERSION_40));
            assertThat(written(pastCapForMessaging, DeletionTime.LIVE, MessagingService.VERSION_50))
                .isEqualTo(written(pastCapForMessaging, DeletionTime.LIVE));
            // and in DSE_5_1, which writes them in the same form at 12; its sstables are not written for DSE 6
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            assertThatThrownBy(() -> written(pastCapForMessaging, DeletionTime.LIVE, MessagingService.VERSION_40))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(String.format(refusal, MessagingService.VERSION_40));
            assertThat(written(pastCapForSSTable, DeletionTime.LIVE, MessagingService.VERSION_40))
                .isEqualTo(written(pastCapForSSTable, DeletionTime.LIVE));

            DatabaseDescriptor.setStorageCompatibilityMode(previous);
            for (int version : pre40)
                assertThat(written(forMessaging, DeletionTime.LIVE, version))
                    .isEqualTo(written(forMessaging, DeletionTime.LIVE, MessagingService.VERSION_40));
            for (MessagingService.Version version : MessagingService.Version.values())
                assertThat(written(forSSTable, DeletionTime.LIVE, version.value))
                    .isEqualTo(written(forSSTable, DeletionTime.LIVE));
            assertThat(written(pastCapForSSTable, DeletionTime.LIVE, MessagingService.VERSION_50))
                .isEqualTo(written(pastCapForSSTable, DeletionTime.LIVE));
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(previous);
        }
    }

    private static byte[] written(SerializationHeader header, DeletionTime deletionTime, int version) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            header.writeDeletionTime(deletionTime, out, version);
            assertThat(header.deletionTimeSerializedSize(deletionTime, version)).isEqualTo(out.getLength());
            return out.toByteArray();
        }
    }

    private static byte[] written(SerializationHeader header, DeletionTime deletionTime) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            header.writeDeletionTime(deletionTime, out);
            assertThat(header.deletionTimeSerializedSize(deletionTime)).isEqualTo(out.getLength());
            return out.toByteArray();
        }
    }

    /**
     * The header of a big me sstable (DSE 5.1's version, written in the DSE 5.1 compatibility mode) writes a LIVE
     * deletion time as Cassandra 3.x writes it: a 32-bit reader, which adds the delta to the header's minimum in 32-bit
     * arithmetic and takes {@code Integer.MAX_VALUE} for LIVE, reads it as LIVE, and so does this software; a deletion
     * that is not LIVE, the headers of the other versions and the versionless encoding of a messaging header keep the
     * default encoding, a zero delta.
     */
    @Test
    public void aLiveDeletionTimeIsWrittenForA32BitReaderInMe() throws IOException
    {
        long minTimestamp = 1793958609519670L;
        int minLocalDeletionTime = 1793958609;
        EncodingStats stats = new EncodingStats(minTimestamp, minLocalDeletionTime, 0);
        TableMetadata metadata = TableMetadata.builder("ks", "tab")
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .addRegularColumn("v", Int32Type.instance)
                                              .build();
        RegularAndStaticColumns columns = metadata.regularAndStaticColumns();
        SerializationHeader sstable = new SerializationHeader(true, metadata, columns, stats);
        Version me = BigFormat.getInstance().getVersion("me");
        assertThat(me.hasPre40Encoding()).isTrue();
        SerializationHeader forMe = sstable.forSSTableVersion(me);
        assertThat(forMe).isNotSameAs(sstable);
        assertThat(forMe.forSSTableVersion(me)).isSameAs(forMe);
        for (Version version : new Version[]{ BigFormat.getInstance().getVersion("oa"), BtiFormat.getInstance().getVersion("da") })
            assertThat(sstable.forSSTableVersion(version)).as(version.toString()).isSameAs(sstable);
        // the other versions with 32-bit deletion times write LIVE as me does
        for (Version version : new Version[]{ BigFormat.getInstance().getVersion("nb"), BtiFormat.getInstance().getVersion("bb"),
                                              BtiFormat.getInstance().getVersion("cc") })
            assertThat(sstable.forSSTableVersion(version)).as(version.toString()).isNotSameAs(sstable);
        SerializationHeader messaging = new SerializationHeader(false, metadata, columns, stats);
        assertThat(messaging.forSSTableVersion(me)).isSameAs(messaging);

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            forMe.writeDeletionTime(DeletionTime.LIVE, out);
            assertThat((long) out.getLength()).isEqualTo(forMe.deletionTimeSerializedSize(DeletionTime.LIVE));
            try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
            {
                // a 32-bit reader: the timestamp delta, then the local deletion time delta added in 32 bits
                long markedForDeleteAt = in.readUnsignedVInt() + minTimestamp;
                int localDeletionTime = (int) in.readUnsignedVInt() + minLocalDeletionTime;
                assertThat(markedForDeleteAt).isEqualTo(Long.MIN_VALUE);
                assertThat(localDeletionTime).isEqualTo(Integer.MAX_VALUE);
            }
            try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
            {
                assertThat(forMe.readDeletionTime(in, me.correspondingMessagingVersion())).isEqualTo(DeletionTime.LIVE);
            }
        }
        // a deletion that is not LIVE, in every header, and LIVE in the other headers: the default encoding
        DeletionTime deleted = DeletionTime.build(minTimestamp + 10, minLocalDeletionTime + 5);
        for (SerializationHeader header : new SerializationHeader[]{ forMe, sstable, messaging })
        {
            try (DataOutputBuffer expected = new DataOutputBuffer(); DataOutputBuffer out = new DataOutputBuffer())
            {
                expected.writeUnsignedVInt(10L);
                expected.writeUnsignedVInt32(5);
                header.writeDeletionTime(deleted, out);
                assertThat(out.toByteArray()).isEqualTo(expected.toByteArray());
            }
        }
        // the header of a me sstable reused by the writer of another version (a scrub, a stream) writes it as oa does
        SerializationHeader backToOa = forMe.forSSTableVersion(BigFormat.getInstance().getVersion("oa"));
        assertThat(backToOa).isNotSameAs(forMe);
        for (SerializationHeader header : new SerializationHeader[]{ sstable, messaging, backToOa })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                header.writeDeletionTime(DeletionTime.LIVE, out);
                try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
                {
                    in.readUnsignedVInt();
                    assertThat(in.readUnsignedVInt()).isZero();
                }
            }
        }
        // a minimum outside 32 bits, negative (CASSANDRA-14092 data) or past 2038: the delta wraps as the 32-bit
        // reader's sum does, and this software still reads LIVE
        for (long minimum : new long[]{ -5L, Integer.MIN_VALUE, Integer.MAX_VALUE, Integer.MAX_VALUE + 10L })
        {
            SerializationHeader header = new SerializationHeader(true, metadata, columns,
                                                                 new EncodingStats(minTimestamp, minimum, 0))
                                         .forSSTableVersion(me);
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                header.writeDeletionTime(DeletionTime.LIVE, out);
                assertThat((long) out.getLength()).as("%s", minimum)
                                                  .isEqualTo(header.deletionTimeSerializedSize(DeletionTime.LIVE));
                try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
                {
                    in.readUnsignedVInt();
                    int localDeletionTime = (int) in.readUnsignedVInt() + (int) minimum;
                    assertThat(localDeletionTime).as("%s", minimum).isEqualTo(Integer.MAX_VALUE);
                }
                try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
                {
                    assertThat(header.readDeletionTime(in, me.correspondingMessagingVersion())).as("%s", minimum)
                                                                                    .isEqualTo(DeletionTime.LIVE);
                }
            }
        }
    }

    /**
     * In the DSE 5.1 compatibility mode the header of a big me sstable names the types as Cassandra 3.x does: a frozen
     * tuple without {@code FrozenType}, at the top, reversed and inside a collection. Outside the mode, and for the
     * other versions, the names of this software are written.
     */
    @Test
    public void theTypeNamesOfMeAreThoseDse51Reads()
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_5_1);
        TupleType tuple = new TupleType(Arrays.asList(Int32Type.instance, UTF8Type.instance));
        TableMetadata metadata = TableMetadata.builder("ks", "tuples")
                                              .addPartitionKeyColumn("k", tuple)
                                              .addClusteringColumn("c", ReversedType.getInstance(tuple))
                                              .addRegularColumn("l", ListType.getInstance(tuple, true))
                                              .addStaticColumn("s", tuple)
                                              .build();
        SerializationHeader header = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(),
                                                             EncodingStats.NO_STATS);
        Version me = BigFormat.getInstance().getVersion("me");
        String tupleName = MARSHAL + "TupleType(" + MARSHAL + "Int32Type," + MARSHAL + "UTF8Type)";
        String frozenTuple = MARSHAL + "FrozenType(" + tupleName + ')';
        assertThat(tuple.toString()).isEqualTo(frozenTuple);

        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            assertThat(typeNames(header, me)).contains(tupleName)
                                             .doesNotContain("FrozenType")
                                             .contains(MARSHAL + "ListType(" + tupleName + ')')
                                             .contains(MARSHAL + "ReversedType(" + tupleName + ')');
            // the other versions keep the names of this software
            assertThat(typeNames(header, BigFormat.getInstance().getVersion("nb"))).contains(frozenTuple);

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            assertThat(typeNames(header, me)).contains(frozenTuple);
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    /** A vector, which DSE 5.1 cannot read, is refused in the header of a big me sstable written in the mode. */
    @Test
    public void aTypeDse51CannotReadIsRefusedInMe()
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_5_1);
        TableMetadata metadata = TableMetadata.builder("ks", "vectors")
                                              .addPartitionKeyColumn("k", Int32Type.instance)
                                              .addRegularColumn("v", VectorType.getInstance(FloatType.instance, 2))
                                              .build();
        SerializationHeader header = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(),
                                                             EncodingStats.NO_STATS);
        Version me = BigFormat.getInstance().getVersion("me");
        StorageCompatibilityMode before = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
            assertThatThrownBy(() -> typeNames(header, me))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageStartingWith("A big me sstable for DSE 5.1 cannot hold a column of type " +
                                    "org.apache.cassandra.db.marshal.VectorType(")
            .hasMessageContaining(": DSE 5.1 does not read org.apache.cassandra.db.marshal.VectorType(");
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            assertThat(typeNames(header, me)).contains("VectorType");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(before);
        }
    }

    /** The header component of {@code header} serialized for {@code version}, as text, checked against its size. */
    private static String typeNames(SerializationHeader header, Version version)
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SerializationHeader.Component component = header.toComponent();
            SerializationHeader.serializer.serialize(version, component, out);
            assertThat(out.getLength()).isEqualTo(SerializationHeader.serializer.serializedSize(version, component));
            return new String(out.toByteArray(), StandardCharsets.ISO_8859_1);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * The header of an sstable of {@code system.peers} or {@code system.local} that names the five columns DSE 5.1
     * adds is read, the five as dropped regular columns of their types; one of the five with another type, and any
     * other unknown column, is refused, and so are the five for another table.
     */
    @Test
    public void theColumnsDse51AddsToTheLocalAndPeersTablesAreReadAsDropped() throws UnknownColumnException
    {
        Version version = BigFormat.getInstance().getLatestVersion();
        for (TableMetadata table : Arrays.asList(SystemKeyspace.LegacyPeers, SystemKeyspace.Local))
        {
            TableMetadata withDse51Columns = withDse51Columns(table);
            SerializationHeader.Component written = SerializationHeader.makeWithoutStats(withDse51Columns)
                                                                       .toComponent();
            SerializationHeader read = written.toHeader("dse51", table, version, false);
            for (Map.Entry<String, AbstractType<?>> column : Dse51SystemTables.COLUMNS.entrySet())
            {
                ColumnMetadata dropped = named(read.columns().regulars, column.getKey());
                assertThat(dropped).as("%s in %s", column.getKey(), table).isNotNull();
                assertThat(dropped.isDropped()).isTrue();
                assertThat(dropped.type).isEqualTo(column.getValue());
            }
            assertThat(read.columns().regulars.size()).isEqualTo(withDse51Columns.regularColumns().size());

            SerializationHeader.Component other = SerializationHeader.makeWithoutStats(userTable(withDse51Columns))
                                                                     .toComponent();
            assertThatThrownBy(() -> other.toHeader("other", userTable(table), version, false))
            .isInstanceOf(UnknownColumnException.class)
            .hasMessageMatching("Unknown column (workload|workloads|graph|dse_version|server_id) " +
                                "during deserialization");

            SerializationHeader.Component unknown = SerializationHeader.makeWithoutStats(withColumnFoo(table))
                                                                       .toComponent();
            assertThatThrownBy(() -> unknown.toHeader("unknown", table, version, false))
            .isInstanceOf(UnknownColumnException.class)
            .hasMessage("Unknown column foo during deserialization");

            for (String name : Dse51SystemTables.COLUMNS.keySet())
            {
                TableMetadata withOtherType = table.unbuild().addRegularColumn(name, Int32Type.instance).build();
                SerializationHeader.Component otherType = SerializationHeader.makeWithoutStats(withOtherType)
                                                                             .toComponent();
                assertThatThrownBy(() -> otherType.toHeader("other type", table, version, false))
                .isInstanceOf(UnknownColumnException.class)
                .hasMessage("Unknown column " + name + " during deserialization");
            }
        }
    }

    /**
     * The header of a bb sstable of {@code system.peers} or {@code system.local} that DSE 6 rewrote, after a rollback,
     * with all the columns of its definitions is read, the columns DSE 6 has and this node does not as dropped regular
     * columns; one of them with another type is refused.
     */
    @Test
    public void theColumnsDse6DefinesInTheLocalAndPeersTablesAreReadAsDropped() throws UnknownColumnException
    {
        Version bb = BtiFormat.getInstance().getVersion("bb");
        for (TableMetadata table : Arrays.asList(SystemKeyspace.LegacyPeers, SystemKeyspace.Local))
        {
            TableMetadata.Builder builder = withDse51Columns(table).unbuild();
            for (Map.Entry<String, AbstractType<?>> column : Dse51SystemTables.DSE6_COLUMNS.entrySet())
                builder.addRegularColumn(column.getKey(), column.getValue());
            TableMetadata dse6 = builder.build();
            SerializationHeader read = SerializationHeader.makeWithoutStats(dse6).toComponent()
                                                          .toHeader("dse6", table, bb, false);
            for (Map.Entry<String, AbstractType<?>> column : Dse51SystemTables.DSE6_COLUMNS.entrySet())
            {
                ColumnMetadata dropped = named(read.columns().regulars, column.getKey());
                assertThat(dropped).as("%s in %s", column.getKey(), table).isNotNull();
                assertThat(dropped.isDropped()).isTrue();
                assertThat(dropped.type).isEqualTo(column.getValue());
            }
            assertThat(read.columns().regulars.size()).isEqualTo(dse6.regularColumns().size());

            TableMetadata withOtherType = table.unbuild().addRegularColumn("jmx_port", UTF8Type.instance).build();
            SerializationHeader.Component otherType = SerializationHeader.makeWithoutStats(withOtherType)
                                                                         .toComponent();
            assertThatThrownBy(() -> otherType.toHeader("other type", table, bb, false))
            .isInstanceOf(UnknownColumnException.class)
            .hasMessage("Unknown column jmx_port during deserialization");
        }
    }

    /**
     * The serialization header of the {@code system.local} sstable DSE 6.9.26 wrote by compacting those of HCD 2.0: the
     * twelve columns DSE 6 adds to the table are read as dropped, with DSE's types, the others as the table's.
     */
    @Test
    public void theHeaderOfTheLocalTableDse6WroteIsRead() throws Exception
    {
        Path directory = java.nio.file.Files.createTempDirectory("dse6-local-header");
        try
        {
            Path statistics = DseFixtures.dse6926SystemLocalStatistics();
            java.nio.file.Files.copy(statistics, directory.resolve(statistics.getFileName()));
            File copy = new File(directory.resolve(statistics.getFileName()));
            Descriptor descriptor = Descriptor.fromFileWithComponent(copy, false).left;
            SerializationHeader.Component component =
                (SerializationHeader.Component) descriptor.getMetadataSerializer()
                                                          .deserialize(descriptor, MetadataType.HEADER);
            SerializationHeader read = component.toHeader("fixture", SystemKeyspace.Local, descriptor.version, false);
            Map<String, AbstractType<?>> dse = new HashMap<>(Dse51SystemTables.COLUMNS);
            dse.putAll(Dse51SystemTables.DSE6_COLUMNS);
            assertThat(dse).hasSize(12);
            for (Map.Entry<String, AbstractType<?>> column : dse.entrySet())
            {
                ColumnMetadata dropped = named(read.columns().regulars, column.getKey());
                assertThat(dropped).as(column.getKey()).isNotNull();
                assertThat(dropped.isDropped()).as(column.getKey()).isTrue();
                assertThat(dropped.type).as(column.getKey()).isEqualTo(column.getValue());
            }
            for (ColumnMetadata column : read.columns().regulars)
                if (!dse.containsKey(column.name.toString()))
                    assertThat(column).isEqualTo(SystemKeyspace.Local.getColumn(column.name));
        }
        finally
        {
            new File(directory).deleteRecursive();
        }
    }

    /**
     * The columns of an update of {@code system.peers} naming a column DSE 5.1 adds are read below messaging version
     * 4.0, as in the commit log segments DSE 5.1 wrote, that column as dropped; at a later version that column is
     * refused, and another unknown column at any version. {@code DseCommitLogReplayTest} replays the updates DSE 5.1.51
     * wrote.
     */
    @Test
    public void anUpdateNamingAColumnDse51AddsIsRead() throws IOException
    {
        TableMetadata peers = SystemKeyspace.LegacyPeers;
        TableMetadata withDse51Columns = withDse51Columns(peers);
        ByteBuffer dataCenter = UTF8Type.instance.decompose("data_center");
        Columns written = Columns.from(Arrays.asList(withDse51Columns.getColumn(dataCenter),
                                                     withDse51Columns.getColumn(UTF8Type.instance.decompose("graph"))));
        Columns unknown = Columns.of(withColumnFoo(peers).getColumn(UTF8Type.instance.decompose("foo")));
        Columns read = deserializeColumns(written, peers, MessagingService.VERSION_30);
        assertThat(named(read, "data_center")).isEqualTo(peers.getColumn(dataCenter));
        assertThat(named(read, "graph").isDropped()).isTrue();
        assertThat(named(read, "graph").type).isEqualTo(BooleanType.instance);
        assertThatThrownBy(() -> deserializeColumns(written, peers, MessagingService.current_version))
        .hasMessage("Unknown column graph during deserialization of system.peers");
        assertThatThrownBy(() -> deserializeColumns(unknown, peers, MessagingService.VERSION_30))
        .hasMessage("Unknown column foo during deserialization of system.peers");
    }

    /** {@code table} with the five columns DSE 5.1 adds as regular columns, as DSE 5.1 defines it. */
    private static TableMetadata withDse51Columns(TableMetadata table)
    {
        TableMetadata.Builder builder = withoutDroppedColumns(table);
        for (Map.Entry<String, AbstractType<?>> column : Dse51SystemTables.COLUMNS.entrySet())
            builder.addRegularColumn(column.getKey(), column.getValue());
        return builder.build();
    }

    /** {@code table} with its columns and no dropped column, numbered again. */
    private static TableMetadata.Builder withoutDroppedColumns(TableMetadata table)
    {
        TableMetadata.Builder builder = TableMetadata.builder(table.keyspace, table.name, table.id);
        for (ColumnMetadata column : table.partitionKeyColumns())
            builder.addPartitionKeyColumn(column.name, column.type);
        for (ColumnMetadata column : table.clusteringColumns())
            builder.addClusteringColumn(column.name, column.type);
        for (ColumnMetadata column : table.regularColumns())
            builder.addRegularColumn(column.name, column.type);
        return builder;
    }

    /** The column named {@code name} in {@code columns}, null if none. */
    private static ColumnMetadata named(Columns columns, String name)
    {
        for (ColumnMetadata column : columns)
        {
            if (column.name.toString().equals(name))
                return column;
        }
        return null;
    }

    /** A table of the keyspace of this test with the name and the columns of {@code source}. */
    private static TableMetadata userTable(TableMetadata source)
    {
        TableMetadata.Builder builder = TableMetadata.builder(KEYSPACE, source.name);
        for (ColumnMetadata column : source.partitionKeyColumns())
            builder.addPartitionKeyColumn(column.name, column.type);
        for (ColumnMetadata column : source.clusteringColumns())
            builder.addClusteringColumn(column.name, column.type);
        for (ColumnMetadata column : source.regularColumns())
            builder.addRegularColumn(column.name, column.type);
        return builder.build();
    }

    /** {@code table} with a regular column {@code foo}, unknown to {@code table}, and no dropped column. */
    private static TableMetadata withColumnFoo(TableMetadata table)
    {
        return withoutDroppedColumns(table).addRegularColumn("foo", UTF8Type.instance).build();
    }

    /** {@code columns} written as an update writes them, read back with {@code metadata}. */
    private static Columns deserializeColumns(Columns columns, TableMetadata metadata, int version) throws IOException
    {
        SerializationHeader header = new SerializationHeader(false, metadata,
                                                             new RegularAndStaticColumns(Columns.NONE, columns),
                                                             EncodingStats.NO_STATS);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            SerializationHeader.serializer.serializeForMessaging(header, null, out, false);
            try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
            {
                return SerializationHeader.serializer.deserializeForMessaging(in, metadata, null, false, version)
                                                     .columns().regulars;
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
            header.writeDeletionTime(deletionTime, out);

            try (DataInputBuffer in = new DataInputBuffer(out.getData(), 0, out.getLength()))
            {
                SerializationHeader readHeader = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), EncodingStats.serializer.deserialize(in));
                assertThat(readHeader.readDeletionTime(in, MessagingService.VERSION_50)).isEqualTo(deletionTime);
            }
        }
    }
}
