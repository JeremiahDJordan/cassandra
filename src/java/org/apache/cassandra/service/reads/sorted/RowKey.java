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
package org.apache.cassandra.service.reads.sorted;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ClusteringIndexNamesFilter;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.btree.BTreeSet;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * The key of a row: that of its partition by its bytes, and its clustering as the table compares it. Clusterings that are equal for their types have one key
 * though their bytes can differ, as those of the decimals 1.1 and 1.10, so a row is the same one on replicas that have it in different forms.
 */
public final class RowKey implements Comparable<RowKey>
{
    public interface Source extends Closeable
    {
        /**
         * @return about how many keys {@link #next} gives, rather too many, from counts alone. There can be some if it is 0. If it is more than 10,000, so many
         * versions of rows in the sstables and the memtables match, and it isn't an estimate
         */
        long expected() throws IOException;

        /**
         * The keys are counted as rows, so one is left out if newer sstables have replaced or deleted all of its rows that match. One whose newer row is only in
         * a memtable can be given.
         *
         * @return the next key in the order of the tokens and keys, each once, or {@code null} after the last one
         */
        @Nullable
        RowKey next() throws IOException;

        @Override
        void close();
    }

    private static final ByteComparable.Version VERSION = ByteComparable.Version.OSS50;
    private static final byte[] NO_CLUSTERING = new byte[0];
    /** The values of a clustering have at most 64 KB together, and twice as many bytes in this form if all are escaped. */
    private static final int MAX_CLUSTERING_BYTES = 4 * FBUtilities.MAX_UNSIGNED_SHORT;

    public final DecoratedKey partitionKey;
    /** In its byte-comparable form, of no bytes in a table without clustering columns. */
    private final byte[] clustering;
    private volatile Clustering<?> decoded;

    private RowKey(DecoratedKey partitionKey, byte[] clustering)
    {
        this.partitionKey = partitionKey;
        this.clustering = clustering;
    }

    /**
     * @return the key of the only row of a partition, in a table without clustering columns
     */
    public static RowKey of(DecoratedKey partitionKey)
    {
        return new RowKey(partitionKey, NO_CLUSTERING);
    }

    public static RowKey of(DecoratedKey partitionKey, Clustering<?> clustering, ClusteringComparator comparator)
    {
        return comparator.size() == 0 ? of(partitionKey) : new RowKey(partitionKey, bytesOf(clustering, comparator));
    }

    /**
     * @param clustering that of a row, or a bound, which comes between those of the rows
     * @return what {@link #clusteringBytes} has, in a table with clustering columns
     */
    public static byte[] bytesOf(ClusteringPrefix<?> clustering, ClusteringComparator comparator)
    {
        return ByteSourceInverse.readBytes(comparator.asByteComparable(clustering).asComparableBytes(VERSION));
    }

    /**
     * @param clustering in the form of {@link #clusteringBytes}, from another node
     */
    public static RowKey ofBytes(DecoratedKey partitionKey, byte[] clustering)
    {
        return new RowKey(partitionKey, clustering);
    }

    /**
     * @return the clustering in its byte-comparable form, of no bytes in a table without clustering columns. They must not be changed
     */
    public ByteBuffer clusteringBytes()
    {
        return clustering.length == 0 ? ByteBufferUtil.EMPTY_BYTE_BUFFER : ByteBuffer.wrap(clustering);
    }

    /**
     * @return the clustering, or one that is equal to it for its types
     */
    public Clustering<?> clustering(ClusteringComparator comparator)
    {
        if (clustering.length == 0)
            return Clustering.EMPTY;
        if (decoded == null)
            decoded = comparator.clusteringFromByteComparable(ByteBufferAccessor.instance, ByteComparable.preencoded(VERSION, clustering), VERSION);
        return decoded;
    }

    /**
     * @return for a read of this row only. By its name the row is complete with the newest sstable that has all its columns
     */
    public ClusteringIndexFilter filter(ClusteringComparator comparator)
    {
        return comparator.size() == 0 ? new ClusteringIndexSliceFilter(Slices.ALL, false)
                                      : new ClusteringIndexNamesFilter(BTreeSet.of(comparator, clustering(comparator)), false);
    }

    public void serialize(DataOutputPlus out) throws IOException
    {
        ByteBufferUtil.writeWithVIntLength(partitionKey.getKey(), out);
        ByteBufferUtil.writeWithVIntLength(clusteringBytes(), out);
    }

    /**
     * For messages that don't name the table. All tables that other nodes read have the partitioner of the node.
     */
    public static RowKey deserialize(DataInputPlus in) throws IOException
    {
        return deserialize(in, DatabaseDescriptor.getPartitioner());
    }

    public static RowKey deserialize(DataInputPlus in, IPartitioner partitioner) throws IOException
    {
        ByteBuffer partitionKey = ByteBuffer.wrap(CheckedInput.readBytes(in, FBUtilities.MAX_UNSIGNED_SHORT));
        return ofBytes(partitioner.decorateKey(partitionKey), CheckedInput.readBytes(in, MAX_CLUSTERING_BYTES));
    }

    public long serializedSize()
    {
        return ByteBufferUtil.serializedSizeWithVIntLength(partitionKey.getKey()) + ByteBufferUtil.serializedSizeWithVIntLength(clusteringBytes());
    }

    /** The range of the key among sorted, disjoint ranges, or -1 if none has it. */
    public static int rangeOf(List<AbstractBounds<PartitionPosition>> ranges, DecoratedKey key)
    {
        int low = 0;
        int high = ranges.size() - 1;
        while (low < high)
        {
            int middle = (low + high) >>> 1;
            PartitionPosition right = ranges.get(middle).right;
            if (right.isMinimum() || right.compareTo(key) >= 0)
                high = middle;
            else
                low = middle + 1;
        }
        // the next one can start where this one ends
        for (int i = low; i < ranges.size() && i <= low + 1; i++)
        {
            if (ranges.get(i).contains(key))
                return i;
        }
        return -1;
    }

    @Override
    public int compareTo(RowKey other)
    {
        int order = partitionKey.compareTo(other.partitionKey);
        return order != 0 ? order : Arrays.compareUnsigned(clustering, other.clustering);
    }

    @Override
    public boolean equals(Object other)
    {
        return other instanceof RowKey
               && partitionKey.equals(((RowKey) other).partitionKey)
               && Arrays.equals(clustering, ((RowKey) other).clustering);
    }

    @Override
    public int hashCode()
    {
        return 31 * partitionKey.hashCode() + Arrays.hashCode(clustering);
    }

    @Override
    public String toString()
    {
        return partitionKey + (clustering.length == 0 ? "" : ", clustering of " + clustering.length + " bytes");
    }
}
