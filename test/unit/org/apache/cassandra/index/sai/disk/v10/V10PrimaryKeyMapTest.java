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

package org.apache.cassandra.index.sai.disk.v10;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import com.google.common.base.Stopwatch;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.MetadataWriter;
import org.apache.cassandra.index.sai.disk.v1.bitpack.NumericValuesMeta;
import org.apache.cassandra.index.sai.disk.v1.bitpack.NumericValuesWriter;
import org.apache.cassandra.index.sai.disk.v2.V2RowAwarePrimaryKeyFactory;
import org.apache.cassandra.index.sai.disk.v9.V9RowAwarePrimaryKeyFactory;
import org.apache.cassandra.index.sai.disk.v9.keystore.KeyLookup;
import org.apache.cassandra.index.sai.disk.v9.keystore.KeyLookupMeta;
import org.apache.cassandra.index.sai.disk.v9.keystore.KeyStoreWriter;
import org.apache.cassandra.index.sai.memory.RowMapping;
import org.apache.cassandra.index.sai.utils.AbstractPrimaryKeyTest;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.UUIDBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class V10PrimaryKeyMapTest extends AbstractPrimaryKeyTest
{
    private static final TableMetadata SKINNY_BLOB_TABLE = TableMetadata.builder("test", "skinny_blob")
                                                                        .partitioner(Murmur3Partitioner.instance)
                                                                        .addPartitionKeyColumn("pk", BytesType.instance)
                                                                        .addRegularColumn("v", Int32Type.instance)
                                                                        .build();

    private static final TableMetadata WIDE_MIXED_TABLE = TableMetadata.builder("test", "wide_mixed")
                                                                       .partitioner(Murmur3Partitioner.instance)
                                                                       .addPartitionKeyColumn("pk", BytesType.instance)
                                                                       .addClusteringColumn("ck1", ReversedType.getInstance(Int32Type.instance))
                                                                       .addClusteringColumn("ck2", UTF8Type.instance)
                                                                       .addStaticColumn("s", Int32Type.instance)
                                                                       .addRegularColumn("v", Int32Type.instance)
                                                                       .build();

    private static final TupleType INT_PAIR_TUPLE = new TupleType(Arrays.asList(Int32Type.instance, Int32Type.instance));

    private static final TableMetadata WIDE_TUPLE_TABLE = TableMetadata.builder("test", "wide_tuple")
                                                                       .partitioner(Murmur3Partitioner.instance)
                                                                       .addPartitionKeyColumn("pk", Int32Type.instance)
                                                                       .addClusteringColumn("ck", INT_PAIR_TUPLE)
                                                                       .addRegularColumn("v", Int32Type.instance)
                                                                       .build();

    @Before
    public void selectJA()
    {
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void resetVersion()
    {
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testZeroRowAndTombstoneOnlyPartitions() throws Throwable
    {
        for (TableMetadata table : new TableMetadata[]{ SKINNY_BLOB_TABLE, WIDE_MIXED_TABLE })
        {
            V9RowAwarePrimaryKeyFactory factory = new V9RowAwarePrimaryKeyFactory(table.comparator);
            // 0 partitions
            IndexDescriptor emptyDesc = newClusteringIndexDescriptor(table);
            new V10SSTableComponentsWriter(emptyDesc.newPerSSTableComponentsForWrite()).complete(Stopwatch.createStarted());
            verifyEmptyMap(table, emptyDesc, factory);

            // Only 0-row (tombstone-only) partitions, with ascending order enforced across them
            List<DecoratedKey> keys = sortedBlobKeys(new byte[]{ 1 }, new byte[]{ 2 }, new byte[]{ 3 });
            IndexDescriptor tombDesc = newClusteringIndexDescriptor(table);
            V10SSTableComponentsWriter writer = new V10SSTableComponentsWriter(tombDesc.newPerSSTableComponentsForWrite());
            writer.startPartition(keys.get(0), -1);
            writer.startPartition(keys.get(1), -1);
            assertThatThrownBy(() -> writer.startPartition(keys.get(0), -1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Partition keys must be in ascending order");
            writer.startPartition(keys.get(2), -1);
            writer.complete(Stopwatch.createStarted());
            verifyEmptyMap(table, tombDesc, factory);
        }
    }

    private void verifyEmptyMap(TableMetadata table, IndexDescriptor descriptor, V9RowAwarePrimaryKeyFactory factory) throws Throwable
    {
        SSTableReader sstable = mockSSTable(table);
        DecoratedKey probeDk = Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes(42));
        PrimaryKey probeKey = table.hasClustering()
                              ? factory.create(probeDk, table.comparator.make(1, "a"))
                              : factory.create(probeDk, Clustering.EMPTY);
        try (PrimaryKeyMap.Factory mapFactory = V10OnDiskFormat.instance.newPrimaryKeyMapFactory(descriptor.perSSTableComponents(), factory, sstable);
             PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap())
        {
            assertEquals(0, mapFactory.count());
            assertEquals(0, map.count());
            assertEquals(Long.MIN_VALUE, map.exactRowIdOrInvertedCeiling(probeKey));
            assertEquals(-1, map.ceiling(probeKey));
            assertEquals(-1, map.floor(probeKey));
            assertEquals(-1, map.ceilingOfToken(probeKey));
        }
    }

    @Test
    public void testSkinnyPrimaryKeyMapWithCollisionsZeroBytesAndSkippedPartitions() throws Throwable
    {
        V9RowAwarePrimaryKeyFactory factory = new V9RowAwarePrimaryKeyFactory(SKINNY_BLOB_TABLE.comparator);

        // Colliding keys, keys with embedded 0x00 bytes, and skipped tombstone-only partitions
        List<DecoratedKey> collisions = Util.generateMurmurCollisions(Murmur3Partitioner.instance, "skinny", 3);
        List<DecoratedKey> allKeys = new ArrayList<>(collisions);
        allKeys.add(Murmur3Partitioner.instance.decorateKey(ByteBuffer.wrap(new byte[]{ 0x00, 0x01, 0x00, 0x00 })));
        allKeys.add(Murmur3Partitioner.instance.decorateKey(ByteBuffer.wrap(new byte[]{ 0x00, 0x01, 0x00, 0x01 })));
        allKeys.add(Murmur3Partitioner.instance.decorateKey(ByteBuffer.wrap(new byte[]{ 0x00, 0x00, 0x00 })));
        for (int i = 1; i < 40; i++)
            allKeys.add(Murmur3Partitioner.instance.decorateKey(ByteBuffer.wrap(new byte[]{ (byte) (i >> 8), 0x00, (byte) i })));
        allKeys.sort(Comparator.naturalOrder());

        // Skip some partitions as 0-row tombstone-only partitions (first, middle, last), keeping colliding keys populated
        List<DecoratedKey> writtenKeys = new ArrayList<>();
        IndexDescriptor descriptor = newClusteringIndexDescriptor(SKINNY_BLOB_TABLE);
        V10SSTableComponentsWriter writer = new V10SSTableComponentsWriter(descriptor.newPerSSTableComponentsForWrite());
        for (int i = 0; i < allKeys.size(); i++)
        {
            DecoratedKey dk = allKeys.get(i);
            writer.startPartition(dk, -1);
            boolean skip = (i == 0 || i == allKeys.size() - 1 || i % 7 == 0) && !collisions.contains(dk);
            if (!skip)
            {
                writer.nextRow(factory.create(dk, Clustering.EMPTY));
                writtenKeys.add(dk);
            }
        }
        writer.complete(Stopwatch.createStarted());

        SSTableReader sstable = mockSSTable(SKINNY_BLOB_TABLE);
        verifySkinnyMap(descriptor, factory, sstable, writtenKeys, collisions);
    }

    private void verifySkinnyMap(IndexDescriptor descriptor,
                                 V9RowAwarePrimaryKeyFactory factory,
                                 SSTableReader sstable,
                                 List<DecoratedKey> writtenKeys,
                                 List<DecoratedKey> collisions) throws Throwable
    {
        try (PrimaryKeyMap.Factory mapFactory = V10OnDiskFormat.instance.newPrimaryKeyMapFactory(descriptor.perSSTableComponents(), factory, sstable);
             PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap())
        {
            assertEquals(writtenKeys.size(), mapFactory.count());
            assertEquals(writtenKeys.size(), map.count());

            for (int i = 0; i < writtenKeys.size(); i++)
            {
                PrimaryKey read = map.primaryKeyFromRowId(i).loadDeferred();
                assertEquals(writtenKeys.get(i), read.partitionKey());
                assertEquals(Clustering.EMPTY, read.clustering());

                PrimaryKey lookup = factory.create(writtenKeys.get(i), Clustering.EMPTY);
                assertEquals(i, map.exactRowIdOrInvertedCeiling(lookup));
                assertEquals(i, map.ceiling(lookup));
                assertEquals(i, map.floor(lookup));

                // Same-source PrimaryKeyWithSource fast path
                PrimaryKey min = factory.create(writtenKeys.get(0), Clustering.EMPTY);
                PrimaryKey max = factory.create(writtenKeys.get(writtenKeys.size() - 1), Clustering.EMPTY);
                PrimaryKey withSource = map.primaryKeyFromRowId(i, min, max);
                assertEquals(i, map.exactRowIdOrInvertedCeiling(withSource));
                assertEquals(i, map.ceiling(withSource));
                assertEquals(i, map.floor(withSource));
                assertFalse(map.isBefore(i, withSource));
            }

            // Colliding token checks
            int firstCollisionIdx = writtenKeys.indexOf(collisions.get(0));
            Token collisionToken = collisions.get(0).getToken();
            PrimaryKey tokenOnly = factory.createTokenOnly(collisionToken);
            try (PrimaryKeyMap fresh = mapFactory.newPerSSTablePrimaryKeyMap())
            {
                assertEquals(firstCollisionIdx, fresh.exactRowIdOrInvertedCeiling(tokenOnly));
                assertEquals(firstCollisionIdx, fresh.ceiling(tokenOnly));
                assertEquals(firstCollisionIdx, fresh.ceilingOfToken(tokenOnly));
                assertEquals(firstCollisionIdx + 2, fresh.floor(tokenOnly));
                assertTrue(fresh.isBefore(firstCollisionIdx, factory.create(collisions.get(1), Clustering.EMPTY)));
                assertFalse(fresh.isBefore(firstCollisionIdx + 1, factory.create(collisions.get(1), Clustering.EMPTY)));
            }

            // Past-EOF key returns Long.MIN_VALUE, -1, and count - 1
            PrimaryKey pastMaxToken = factory.createTokenOnly(new Murmur3Partitioner.LongToken(Long.MAX_VALUE));
            try (PrimaryKeyMap fresh = mapFactory.newPerSSTablePrimaryKeyMap())
            {
                assertEquals(Long.MIN_VALUE, fresh.exactRowIdOrInvertedCeiling(pastMaxToken));
                assertEquals(-1, fresh.ceiling(pastMaxToken));
                assertEquals(writtenKeys.size() - 1, fresh.floor(pastMaxToken));
            }

            // Before-first key
            PrimaryKey beforeMin = factory.createTokenOnly(new Murmur3Partitioner.LongToken(Long.MIN_VALUE + 1));
            try (PrimaryKeyMap beforeMap = mapFactory.newPerSSTablePrimaryKeyMap())
            {
                assertEquals(~0L, beforeMap.exactRowIdOrInvertedCeiling(beforeMin));
                assertEquals(0L, beforeMap.ceiling(beforeMin));
                assertEquals(-1L, beforeMap.floor(beforeMin));
            }
        }
    }

    @Test
    public void testWidePrimaryKeyMapAllEdgeCases() throws Throwable
    {
        V9RowAwarePrimaryKeyFactory factory = new V9RowAwarePrimaryKeyFactory(WIDE_MIXED_TABLE.comparator);

        // Write collisions 0, 2, 3 and leave collision 1 absent as a missing-key probe between them
        List<DecoratedKey> collisions = Util.generateMurmurCollisions(Murmur3Partitioner.instance, "wide", 4);
        DecoratedKey missingMidCollision = collisions.get(1);

        List<DecoratedKey> allPartitions = new ArrayList<>();
        allPartitions.add(collisions.get(0));
        allPartitions.add(collisions.get(2));
        allPartitions.add(collisions.get(3));
        allPartitions.add(Murmur3Partitioner.instance.decorateKey(ByteBuffer.wrap(new byte[]{ 0x00, 0x00, 0x05 })));
        allPartitions.add(Murmur3Partitioner.instance.decorateKey(ByteBuffer.wrap(new byte[]{ 0x00, 0x00, 0x06 })));
        for (int i = 0; i < 20; i++)
            allPartitions.add(Murmur3Partitioner.instance.decorateKey(ByteBuffer.wrap(new byte[]{ 0x01, 0x00, (byte) i })));
        allPartitions.sort(Comparator.naturalOrder());

        List<PrimaryKey> writtenRows = new ArrayList<>();
        List<DecoratedKey> writtenPartitions = new ArrayList<>();
        List<Integer> partitionStarts = new ArrayList<>();
        List<Integer> partitionEnds = new ArrayList<>();

        IndexDescriptor descriptor = newClusteringIndexDescriptor(WIDE_MIXED_TABLE);
        V10SSTableComponentsWriter writer = new V10SSTableComponentsWriter(descriptor.newPerSSTableComponentsForWrite());
        for (int p = 0; p < allPartitions.size(); p++)
        {
            DecoratedKey dk = allPartitions.get(p);
            writer.startPartition(dk, -1);
            if (p == 1 && !collisions.contains(dk))
                continue; // 0-row tombstone-only partition

            int start = writtenRows.size();
            writtenPartitions.add(dk);
            partitionStarts.add(start);

            if (p == 0)
            {
                // Single-row partition with empty text clustering
                PrimaryKey row = factory.create(dk, WIDE_MIXED_TABLE.comparator.make(10, ""));
                writer.nextRow(row);
                writtenRows.add(row);
            }
            else
            {
                if (p % 2 == 0)
                {
                    PrimaryKey staticRow = factory.create(dk, Clustering.STATIC_CLUSTERING);
                    writer.nextRow(staticRow);
                    writtenRows.add(staticRow);
                }
                for (int ck1 : new int[]{ 100, 50, 10 })
                {
                    for (String ck2 : new String[]{ "", "alpha", "zeta" })
                    {
                        PrimaryKey row = factory.create(dk, WIDE_MIXED_TABLE.comparator.make(ck1, ck2));
                        writer.nextRow(row);
                        writtenRows.add(row);
                    }
                }
            }
            partitionEnds.add(writtenRows.size());
        }
        writer.complete(Stopwatch.createStarted());

        SSTableReader sstable = mockSSTable(WIDE_MIXED_TABLE);
        verifyWideMap(descriptor, factory, sstable, writtenRows, writtenPartitions, partitionStarts, partitionEnds, collisions, missingMidCollision);
    }

    private void verifyWideMap(IndexDescriptor descriptor,
                               V9RowAwarePrimaryKeyFactory factory,
                               SSTableReader sstable,
                               List<PrimaryKey> writtenRows,
                               List<DecoratedKey> writtenPartitions,
                               List<Integer> partitionStarts,
                               List<Integer> partitionEnds,
                               List<DecoratedKey> collisions,
                               DecoratedKey missingMidCollision) throws Throwable
    {
        try (PrimaryKeyMap.Factory mapFactory = V10OnDiskFormat.instance.newPrimaryKeyMapFactory(descriptor.perSSTableComponents(), factory, sstable))
        {
            assertEquals(writtenRows.size(), mapFactory.count());

            try (PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap())
            {
                assertEquals(writtenRows.size(), map.count());
                for (int rowId = 0; rowId < writtenRows.size(); rowId++)
                {
                    PrimaryKey expected = writtenRows.get(rowId);
                    PrimaryKey actual = map.primaryKeyFromRowId(rowId);
                    assertEquals(expected.token(), actual.token());
                    actual.loadDeferred();
                    assertEquals(expected.partitionKey(), actual.partitionKey());
                    assertEquals(expected.clustering(), actual.clustering());
                    assertFalse(map.isBefore(rowId, expected));
                }
            }

            try (PrimaryKeyMap exactMap = mapFactory.newPerSSTablePrimaryKeyMap();
                 PrimaryKeyMap ceilMap = mapFactory.newPerSSTablePrimaryKeyMap();
                 PrimaryKeyMap floorMap = mapFactory.newPerSSTablePrimaryKeyMap())
            {
                for (int rowId = 0; rowId < writtenRows.size(); rowId++)
                {
                    PrimaryKey key = writtenRows.get(rowId);
                    assertEquals(rowId, exactMap.exactRowIdOrInvertedCeiling(key));
                    assertEquals(rowId, ceilMap.ceiling(key));
                    assertEquals(rowId, ceilMap.ceilingOfToken(key));
                    if (key.clustering() == Clustering.STATIC_CLUSTERING)
                    {
                        int pIdx = writtenPartitions.indexOf(key.partitionKey());
                        assertEquals(partitionEnds.get(pIdx) - 1, floorMap.floor(key));
                    }
                    else
                    {
                        assertEquals(rowId, floorMap.floor(key));
                    }
                }
            }

            // Partition-only and static keys on every partition (single-row first and multi-row last)
            for (int pIdx = 0; pIdx < writtenPartitions.size(); pIdx++)
            {
                DecoratedKey dk = writtenPartitions.get(pIdx);
                int pStart = partitionStarts.get(pIdx);
                int pEnd = partitionEnds.get(pIdx);
                for (PrimaryKey key : new PrimaryKey[]{ factory.createPartitionKeyOnly(dk),
                                                        factory.create(dk, Clustering.STATIC_CLUSTERING) })
                {
                    try (PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap())
                    {
                        assertEquals(pStart, map.exactRowIdOrInvertedCeiling(key));
                        assertEquals(pStart, map.ceiling(key));
                        assertEquals(pEnd - 1, map.floor(key));
                    }
                }

                // Missing clustering strictly after all rows of partition pIdx
                PrimaryKey afterPartitionRows = factory.create(dk, WIDE_MIXED_TABLE.comparator.make(-999, "zzz"));
                try (PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap())
                {
                    if (pIdx + 1 < writtenPartitions.size())
                    {
                        assertEquals(~(long) pEnd, map.exactRowIdOrInvertedCeiling(afterPartitionRows));
                        assertEquals(pEnd, map.ceiling(afterPartitionRows));
                        assertEquals(pEnd - 1, map.floor(afterPartitionRows));
                    }
                    else
                    {
                        assertEquals(Long.MIN_VALUE, map.exactRowIdOrInvertedCeiling(afterPartitionRows));
                        assertEquals(-1L, map.ceiling(afterPartitionRows));
                        assertEquals(writtenRows.size() - 1, map.floor(afterPartitionRows));
                    }
                }
            }

            // Colliding token lookups and missing colliding partition key in the middle
            int firstColPart = writtenPartitions.indexOf(collisions.get(0));
            int secondColPart = writtenPartitions.indexOf(collisions.get(2));
            int thirdColPart = writtenPartitions.indexOf(collisions.get(3));
            PrimaryKey tokenOnly = factory.createTokenOnly(collisions.get(0).getToken());
            try (PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap())
            {
                assertEquals((long) partitionStarts.get(firstColPart), map.exactRowIdOrInvertedCeiling(tokenOnly));
                assertEquals((long) partitionStarts.get(firstColPart), map.ceiling(tokenOnly));
                assertEquals((long) partitionEnds.get(thirdColPart) - 1, map.floor(tokenOnly));
            }
            PrimaryKey missingMidKey = factory.create(missingMidCollision, WIDE_MIXED_TABLE.comparator.make(50, "alpha"));
            try (PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap())
            {
                assertEquals(~(long) partitionStarts.get(secondColPart), map.exactRowIdOrInvertedCeiling(missingMidKey));
                assertEquals((long) partitionStarts.get(secondColPart), map.ceiling(missingMidKey));
                assertEquals((long) partitionEnds.get(firstColPart) - 1, map.floor(missingMidKey));
            }

            // Same-source PrimaryKeyWithSource fast path
            try (PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap())
            {
                PrimaryKey pws = map.primaryKeyFromRowId(writtenRows.size() - 1, writtenRows.get(0), writtenRows.get(writtenRows.size() - 1));
                assertEquals(writtenRows.size() - 1, map.exactRowIdOrInvertedCeiling(pws));
                assertEquals(writtenRows.size() - 1, map.ceiling(pws));
                assertEquals(writtenRows.size() - 1, map.floor(pws));
            }
        }
    }

    @Test
    public void testDirectBytePathWriteAndEmptyClusteringFieldError() throws Throwable
    {
        V9RowAwarePrimaryKeyFactory factory = new V9RowAwarePrimaryKeyFactory(WIDE_MIXED_TABLE.comparator);
        List<DecoratedKey> keys = sortedBlobKeys(new byte[]{ 0x00, 0x10 }, new byte[]{ 0x00, 0x20 });
        List<Clustering<?>> clusterings = Arrays.asList(Clustering.STATIC_CLUSTERING,
                                                        WIDE_MIXED_TABLE.comparator.make(50, ""),
                                                        WIDE_MIXED_TABLE.comparator.make(50, "mid"),
                                                        WIDE_MIXED_TABLE.comparator.make(10, "end"));

        // Write via nextRow(DecoratedKey, byte[], int, int) reusing and mutating a single buffer
        IndexDescriptor rawDesc = newClusteringIndexDescriptor(WIDE_MIXED_TABLE);
        V10SSTableComponentsWriter rawWriter = new V10SSTableComponentsWriter(rawDesc.newPerSSTableComponentsForWrite());
        byte[] reusedBuffer = new byte[128];
        List<PrimaryKey> expected = new ArrayList<>();
        for (DecoratedKey dk : keys)
        {
            rawWriter.startPartition(dk, -1);
            for (Clustering<?> c : clusterings)
            {
                byte[] encoded = ByteSourceInverse.readBytes(WIDE_MIXED_TABLE.comparator.asByteComparable(c)
                                                                                        .asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
                int offset = 5;
                System.arraycopy(encoded, 0, reusedBuffer, offset, encoded.length);
                rawWriter.nextRow(dk, reusedBuffer, offset, encoded.length);
                Arrays.fill(reusedBuffer, (byte) 0x7F);
                expected.add(factory.create(dk, c));
            }
        }
        rawWriter.complete(Stopwatch.createStarted());

        SSTableReader sstable = mockSSTable(WIDE_MIXED_TABLE);
        try (PrimaryKeyMap.Factory mapFactory = V10OnDiskFormat.instance.newPrimaryKeyMapFactory(rawDesc.perSSTableComponents(), factory, sstable);
             PrimaryKeyMap map = mapFactory.newPerSSTablePrimaryKeyMap())
        {
            assertEquals(expected.size(), map.count());
            for (int i = 0; i < expected.size(); i++)
            {
                PrimaryKey actual = map.primaryKeyFromRowId(i).loadDeferred();
                assertEquals(expected.get(i).partitionKey(), actual.partitionKey());
                assertEquals(expected.get(i).clustering(), actual.clustering());
            }
        }

        // Verify EMPTY_CLUSTERING_FIELD_ROW_ERROR on PrimaryKey overload with a tuple clustering column
        // containing an empty int field that encodes identically to a null field.
        V9RowAwarePrimaryKeyFactory tupleFactory = new V9RowAwarePrimaryKeyFactory(WIDE_TUPLE_TABLE.comparator);
        DecoratedKey dk = Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(1));
        ByteBuffer nullFieldTuple = TupleType.buildValue(new ByteBuffer[]{ null, Int32Type.instance.decompose(1) });
        ByteBuffer emptyFieldTuple = TupleType.buildValue(new ByteBuffer[]{ ByteBufferUtil.EMPTY_BYTE_BUFFER, Int32Type.instance.decompose(1) });
        PrimaryKey nullRow = tupleFactory.create(dk, WIDE_TUPLE_TABLE.comparator.make(nullFieldTuple));
        PrimaryKey emptyRow = tupleFactory.create(dk, WIDE_TUPLE_TABLE.comparator.make(emptyFieldTuple));

        IndexDescriptor pkErrDesc = newClusteringIndexDescriptor(WIDE_TUPLE_TABLE);
        V10SSTableComponentsWriter pkErrWriter = new V10SSTableComponentsWriter(pkErrDesc.newPerSSTableComponentsForWrite());
        pkErrWriter.startPartition(dk, -1);
        pkErrWriter.nextRow(nullRow);
        String expectedMessage = String.format(StorageAttachedIndex.EMPTY_CLUSTERING_FIELD_ROW_ERROR, emptyRow);
        assertThatThrownBy(() -> pkErrWriter.nextRow(emptyRow))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining(expectedMessage);
        pkErrWriter.abort(null);
    }

    @Test
    public void testRawKeyStoreZeroBytesAndEmptyKeyRejection() throws Throwable
    {
        IndexDescriptor descriptor = newIndexDescriptor();
        IndexComponents.ForWrite components = descriptor.newPerSSTableComponentsForWrite();
        List<byte[]> keys = new ArrayList<>();
        keys.add(new byte[]{ 0x00 });
        keys.add(new byte[]{ 0x00, 0x00 });
        keys.add(new byte[]{ 0x00, 0x00 }); // duplicate raw key
        keys.add(new byte[]{ 0x00, 0x01, 0x00, (byte) 0xFF });
        for (int i = 0; i < 40; i++)
        {
            byte[] k = new byte[20 + (i % 10)];
            k[0] = 0x00;
            k[k.length - 1] = (byte) i;
            keys.add(k);
        }

        try (MetadataWriter metadataWriter = new MetadataWriter(components))
        {
            NumericValuesWriter offsets = new NumericValuesWriter(components.addOrGet(IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS),
                                                                  metadataWriter, true);
            try (KeyStoreWriter writer = new KeyStoreWriter(components.addOrGet(IndexComponentType.PARTITION_KEY_BLOCKS),
                                                            metadataWriter, offsets, 4, false))
            {
                assertThatThrownBy(() -> writer.addRaw(ByteBufferUtil.EMPTY_BYTE_BUFFER))
                    .isInstanceOf(IllegalArgumentException.class);
                assertThatThrownBy(() -> writer.addRaw(new byte[0], 0, 0))
                    .isInstanceOf(IllegalArgumentException.class);

                for (byte[] k : keys)
                    writer.addRaw(ByteBuffer.wrap(k));
            }
        }
        components.markComplete();

        IndexComponents.ForRead read = descriptor.perSSTableComponents();
        MetadataSource source = MetadataSource.loadMetadata(read);
        KeyLookupMeta keysMeta = new KeyLookupMeta(source.get(read.get(IndexComponentType.PARTITION_KEY_BLOCKS)));
        NumericValuesMeta offsetsMeta = new NumericValuesMeta(source.get(read.get(IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS)));
        try (FileHandle keysHandle = read.get(IndexComponentType.PARTITION_KEY_BLOCKS).createFileHandle();
             FileHandle offsetsHandle = read.get(IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS).createFileHandle())
        {
            KeyLookup lookup = new KeyLookup(keysHandle, offsetsHandle, keysMeta, offsetsMeta, ByteComparable.Version.OSS50);
            try (KeyLookup.Cursor cursor = lookup.openCursor())
            {
                for (int i = keys.size() - 1; i >= 0; i--)
                {
                    ByteBuffer actual = cursor.seekToRawPointId(i);
                    assertEquals(ByteBuffer.wrap(keys.get(i)), actual);
                    assertEquals(0, cursor.compareRawPointId(i, ByteBuffer.wrap(keys.get(i))));
                }
                assertTrue(cursor.compareRawPointId(0, ByteBuffer.wrap(keys.get(1))) < 0);
                assertTrue(cursor.compareRawPointId(3, ByteBuffer.wrap(keys.get(1))) > 0);
            }
        }
    }

    @Test
    public void testRowMappingDirectBytePathAndEncodingCompatibility() throws Throwable
    {
        V9RowAwarePrimaryKeyFactory v9Factory = new V9RowAwarePrimaryKeyFactory(WIDE_MIXED_TABLE.comparator);
        V2RowAwarePrimaryKeyFactory v2Factory = new V2RowAwarePrimaryKeyFactory(WIDE_MIXED_TABLE.comparator);
        RowMapping mapping = RowMapping.create(OperationType.FLUSH, v9Factory, TrieBackedPartition.BYTE_COMPARABLE_VERSION);

        List<DecoratedKey> pks = sortedBlobKeys(new byte[]{ 0x00, 0x01 }, new byte[]{ 0x00, 0x02 });
        Clustering<?> staticC = Clustering.STATIC_CLUSTERING;
        Clustering<?> c1 = WIDE_MIXED_TABLE.comparator.make(10, "");
        Clustering<?> c2 = WIDE_MIXED_TABLE.comparator.make(5, "xyz");

        byte[] reused = new byte[128];
        int rowId = 0;
        List<PrimaryKey> v9Keys = new ArrayList<>();
        List<PrimaryKey> v2Keys = new ArrayList<>();
        for (DecoratedKey dk : pks)
        {
            for (Clustering<?> c : new Clustering<?>[]{ staticC, c1, c2 })
            {
                byte[] encoded = ByteSourceInverse.readBytes(WIDE_MIXED_TABLE.comparator.asByteComparable(c)
                                                                                        .asComparableBytes(TrieBackedPartition.BYTE_COMPARABLE_VERSION));
                System.arraycopy(encoded, 0, reused, 3, encoded.length);
                mapping.add(dk, reused, 3, encoded.length, rowId++);
                Arrays.fill(reused, (byte) 0x55);
                v9Keys.add(v9Factory.create(dk, c));
                v2Keys.add(v2Factory.create(dk, c));
            }
        }
        mapping.complete();

        assertEquals(v9Keys.get(0).partitionKey(), mapping.minKey.partitionKey());
        assertEquals(v9Keys.get(0).clustering(), mapping.minKey.clustering());
        assertEquals(v9Keys.get(v9Keys.size() - 1).partitionKey(), mapping.maxKey.partitionKey());
        assertEquals(v9Keys.get(v9Keys.size() - 1).clustering(), mapping.maxKey.clustering());

        for (int i = 0; i < v9Keys.size(); i++)
        {
            assertEquals(i, mapping.get(v9Keys.get(i)));
            assertEquals(i, mapping.get(v2Keys.get(i)));
        }
    }

    private static List<DecoratedKey> sortedBlobKeys(byte[]... rawKeys)
    {
        List<DecoratedKey> result = new ArrayList<>(rawKeys.length);
        for (byte[] raw : rawKeys)
            result.add(Murmur3Partitioner.instance.decorateKey(ByteBuffer.wrap(raw)));
        result.sort(Comparator.naturalOrder());
        return result;
    }

    private static SSTableReader mockSSTable(TableMetadata table)
    {
        SSTableReader sstable = mock(SSTableReader.class);
        when(sstable.metadata()).thenReturn(table);
        when(sstable.getId()).thenReturn(UUIDBasedSSTableId.Builder.instance.generator(Stream.empty()).get());
        return sstable;
    }
}
