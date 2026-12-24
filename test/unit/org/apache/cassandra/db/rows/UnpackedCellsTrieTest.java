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

package org.apache.cassandra.db.rows;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.InMemoryDeletionAwareTrie;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

import static org.apache.cassandra.db.partitions.TrieBackedPartition.BYTE_COMPARABLE_VERSION;
import static org.junit.Assert.assertEquals;

public class UnpackedCellsTrieTest
{
    @BeforeClass
    public static void setUpClass()
    {
        CassandraRelevantProperties.TRIE_DEBUG.setBoolean(true);
        DatabaseDescriptor.daemonInitialization();
    }

    private final TableMetadata metadata = TableMetadata.builder("ks", "tbl")
                                                        .addPartitionKeyColumn("pk", Int32Type.instance)
                                                        .addClusteringColumn("ck", Int32Type.instance)
                                                        .addRegularColumn("m", MapType.getInstance(UTF8Type.instance, UTF8Type.instance, true))
                                                        .build();
    private final ColumnMetadata column = metadata.getColumn(ByteBufferUtil.bytes("m"));
    private final byte[] rowPath = bytes(metadata.comparator.asByteComparable(Util.clustering(metadata.comparator, 1)));
    private final byte[] columnPath = concat(rowPath, bytes(TrieBackedRow.encodeUnsignedInt(0)));

    @Test
    public void testTailTriesInsidePackedCells() throws TrieSpaceExhaustedException
    {
        String[] keys = { "a", "aaaa", "aab", "b", "bcdefgh", "c" };
        DeletionAwareTrie<Object, TrieTombstoneMarker> partition = partitionWith(packedCells(keys));
        for (String key : keys)
        {
            byte[] path = PackedCells.triePath(column, ByteBufferUtil.bytes(key));
            for (int length = 0; length <= path.length; length++)
            {
                byte[] prefix = Arrays.copyOf(path, length);
                List<String> expected = new ArrayList<>();
                for (String other : keys)
                {
                    if (startsWith(PackedCells.triePath(column, ByteBufferUtil.bytes(other)), prefix))
                        expected.add(other);
                }
                assertValues(expected, partition.tailTrie(preencoded(concat(columnPath, prefix))));
            }
        }
    }

    @Test
    public void testTailTriesOfPackedCellsThatAreAllDeleted() throws TrieSpaceExhaustedException
    {
        DeletionAwareTrie<Object, TrieTombstoneMarker> partition = partitionWith(packedCells("a", "b").deletedUpTo(100));
        assertValues(List.of(), partition);
        assertValues(List.of(), partition.tailTrie(preencoded(rowPath)));
        DeletionAwareTrie<Object, TrieTombstoneMarker> tail = partition.tailTrie(preencoded(columnPath));
        assertValues(List.of(), tail);
        assertValues(List.of(), tail.tailTrie(ByteComparable.EMPTY));
    }

    /// Cells with the timestamp 100 whose values are their keys.
    private static PackedCells packedCells(String... keys)
    {
        PackedCellsBuilder cells = new PackedCellsBuilder();
        for (String key : keys)
            cells.add(ByteBufferUtil.bytes(key), new BufferCellData(ByteBufferUtil.bytes(key), 100, CellData.NO_DELETION_TIME, CellData.NO_TTL, false));
        return PackedCells.of(cells);
    }

    private DeletionAwareTrie<Object, TrieTombstoneMarker> partitionWith(PackedCells cells) throws TrieSpaceExhaustedException
    {
        InMemoryDeletionAwareTrie<Object, TrieTombstoneMarker> data = TrieBackedRow.newTrie();
        data.putSingleton(preencoded(rowPath), LivenessInfo.create(100, 0), (x, y) -> y);
        data.putSingleton(preencoded(columnPath), cells, (x, y) -> y);
        return UnpackedCellsTrie.of(data, ColumnsByIndex.of(metadata.regularAndStaticColumns()));
    }

    private static void assertValues(List<String> expected, DeletionAwareTrie<Object, TrieTombstoneMarker> trie)
    {
        for (Direction direction : Direction.values())
        {
            List<String> values = new ArrayList<>();
            trie.contentOnlyTrie().forEachValue(direction, content -> {
                if (content instanceof CellData)
                    values.add(UTF8Type.instance.compose(((CellData<?, ?>) content).buffer()));
            });
            if (!direction.isForward())
                Collections.reverse(values);
            assertEquals(expected, values);
        }
    }

    private static boolean startsWith(byte[] path, byte[] prefix)
    {
        return path.length >= prefix.length && Arrays.equals(Arrays.copyOf(path, prefix.length), prefix);
    }

    private static byte[] bytes(ByteComparable key)
    {
        return ByteSourceInverse.readBytes(key.asComparableBytes(BYTE_COMPARABLE_VERSION));
    }

    private static ByteComparable preencoded(byte[] path)
    {
        return ByteComparable.preencoded(BYTE_COMPARABLE_VERSION, path);
    }

    private static byte[] concat(byte[] a, byte[] b)
    {
        byte[] both = Arrays.copyOf(a, a.length + b.length);
        System.arraycopy(b, 0, both, a.length, b.length);
        return both;
    }
}
