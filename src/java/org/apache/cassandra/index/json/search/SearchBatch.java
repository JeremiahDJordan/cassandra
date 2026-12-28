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

package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.ReadResponse;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.CheckedInput;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The next hits of a replica, in order and each key once.
 */
public final class SearchBatch
{
    public static final IVersionedSerializer<SearchBatch> serializer = new Serializer();

    /** The values of a clustering have at most 64 KB together, and twice as many bytes in this form if all are escaped. */
    private static final int MAX_CLUSTERING_BYTES = 4 * FBUtilities.MAX_UNSIGNED_SHORT;
    /** Of a string, with the byte of its type. */
    private static final int MAX_SORT_KEY_BYTES = 1 + AbstractJsonIndex.SORT_KEY_BYTES;

    /**
     * A row of the replica that matches.
     */
    static final class Hit
    {
        final SortedPlace place;
        /** Of the whole row as a query has it, with its deletions and timestamps. */
        @Nullable
        final ByteBuffer digest;
        /** With its deletions and timestamps, {@code null} when the request doesn't want it or it is too large. */
        @Nullable
        final ReadResponse row;

        Hit(SortedPlace place, @Nullable ByteBuffer digest, @Nullable ReadResponse row)
        {
            this.place = place;
            this.digest = digest;
            this.row = row;
        }
    }

    final List<Hit> hits;
    /** Only one replica and every hit has its row, so no digest will be compared. */
    final boolean hasAllRows;
    /** Whether the replica has no hit after these. */
    final boolean isLast;
    /** What the replica has used for the page, with that of the batches before. */
    final long usedSteps;
    /** For the coordinator's own rows, which have no serialized size. */
    final long localRowBytes;

    SearchBatch(List<Hit> hits, boolean isLast, long usedSteps)
    {
        this(hits, isLast, usedSteps, 0);
    }

    SearchBatch(List<Hit> hits, boolean isLast, long usedSteps, long localRowBytes)
    {
        this.localRowBytes = localRowBytes;
        this.hits = hits;
        this.hasAllRows = !hits.isEmpty() && hits.get(0).digest == null;
        this.isLast = isLast;
        this.usedSteps = usedSteps;
    }

    static void writePlace(SortedPlace place, DataOutputPlus out) throws IOException
    {
        ByteArrayUtil.writeWithVIntLength(place.sortKey, out);
        writeKey(place.key, out);
    }

    static SortedPlace readPlace(DataInputPlus in) throws IOException
    {
        byte[] sortKey = CheckedInput.readBytes(in, MAX_SORT_KEY_BYTES);
        return new SortedPlace(sortKey, readKey(in));
    }

    static long sizeOfPlace(SortedPlace place)
    {
        return ByteArrayUtil.serializedSizeWithVIntLength(place.sortKey) + sizeOfKey(place.key);
    }

    /**
     * For a paging state. Writes the clustering values so they can be checked by their types when the state comes back.
     */
    static void writePlaceOfState(SortedPlace place, ClusteringComparator comparator, DataOutputPlus out) throws IOException
    {
        ByteArrayUtil.writeWithVIntLength(place.sortKey, out);
        ByteBufferUtil.writeWithVIntLength(place.key.partitionKey.getKey(), out);
        out.writeUnsignedVInt32(comparator.size());
        ByteBuffer[] values = place.key.clustering(comparator).getBufferArray();
        for (ByteBuffer value : values)
        {
            out.writeBoolean(value != null);
            if (value != null)
                ByteBufferUtil.writeWithVIntLength(value, out);
        }
    }

    static SortedPlace readPlaceOfState(DataInputPlus in, ClusteringComparator comparator) throws IOException
    {
        byte[] sortKey = CheckedInput.readBytes(in, MAX_SORT_KEY_BYTES);
        DecoratedKey partitionKey = readPartitionKey(in);
        if (in.readUnsignedVInt32() != comparator.size())
            throw new IOException("The clustering of a paging state isn't one of the table");
        ByteBuffer[] values = new ByteBuffer[comparator.size()];
        for (int i = 0; i < values.length; i++)
        {
            if (!in.readBoolean())
                continue;
            values[i] = ByteBuffer.wrap(CheckedInput.readBytes(in, FBUtilities.MAX_UNSIGNED_SHORT));
            comparator.subtype(i).validate(values[i]);
        }
        return new SortedPlace(sortKey, values.length == 0 ? RowKey.of(partitionKey) : RowKey.of(partitionKey, Clustering.make(values), comparator));
    }

    static void writeKey(RowKey key, DataOutputPlus out) throws IOException
    {
        ByteBufferUtil.writeWithVIntLength(key.partitionKey.getKey(), out);
        ByteBufferUtil.writeWithVIntLength(key.clusteringBytes(), out);
    }

    static RowKey readKey(DataInputPlus in) throws IOException
    {
        return RowKey.ofBytes(readPartitionKey(in), CheckedInput.readBytes(in, MAX_CLUSTERING_BYTES));
    }

    private static DecoratedKey readPartitionKey(DataInputPlus in) throws IOException
    {
        return DatabaseDescriptor.getPartitioner().decorateKey(ByteBuffer.wrap(CheckedInput.readBytes(in, FBUtilities.MAX_UNSIGNED_SHORT)));
    }

    static long sizeOfKey(RowKey key)
    {
        return ByteBufferUtil.serializedSizeWithVIntLength(key.partitionKey.getKey()) + ByteBufferUtil.serializedSizeWithVIntLength(key.clusteringBytes());
    }

    private static final class Serializer implements IVersionedSerializer<SearchBatch>
    {
        @Override
        public void serialize(SearchBatch batch, DataOutputPlus out, int version) throws IOException
        {
            out.writeBoolean(batch.hasAllRows);
            out.writeUnsignedVInt32(batch.hits.size());
            for (Hit hit : batch.hits)
            {
                writePlace(hit.place, out);
                if (!batch.hasAllRows)
                {
                    ByteBufferUtil.writeWithVIntLength(hit.digest, out);
                    out.writeBoolean(hit.row != null);
                }
                if (batch.hasAllRows || hit.row != null)
                    ReadResponse.serializer.serialize(hit.row, out, version);
            }
            out.writeBoolean(batch.isLast);
            out.writeUnsignedVInt(batch.usedSteps);
        }

        @Override
        public SearchBatch deserialize(DataInputPlus in, int version) throws IOException
        {
            boolean hasAllRows = in.readBoolean();
            int count = CheckedInput.readCount(in, Integer.MAX_VALUE);
            List<Hit> hits = new ArrayList<>();
            for (int i = 0; i < count; i++)
                hits.add(new Hit(readPlace(in), hasAllRows ? null : ByteBuffer.wrap(CheckedInput.readBytes(in, FBUtilities.MAX_UNSIGNED_SHORT)),
                                 hasAllRows || in.readBoolean() ? ReadResponse.serializer.deserialize(in, version) : null));
            return new SearchBatch(hits, in.readBoolean(), in.readUnsignedVInt());
        }

        @Override
        public long serializedSize(SearchBatch batch, int version)
        {
            long size = TypeSizes.BOOL_SIZE + TypeSizes.sizeofUnsignedVInt(batch.hits.size()) + TypeSizes.sizeof(batch.isLast) + TypeSizes.sizeofUnsignedVInt(batch.usedSteps);
            for (Hit hit : batch.hits)
                size += sizeOfPlace(hit.place) + (batch.hasAllRows ? 0 : ByteBufferUtil.serializedSizeWithVIntLength(hit.digest) + TypeSizes.BOOL_SIZE)
                        + (hit.row == null ? 0 : ReadResponse.serializer.serializedSize(hit.row, version));
            return size;
        }
    }
}
