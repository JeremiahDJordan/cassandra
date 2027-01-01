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
package org.apache.cassandra.db;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * What a replica gives for a {@link SortedReadCommand}: its next hits in their order, or the rows of the first ones of
 * the keys that it was asked for.
 */
public final class SortedReadResponse extends ReadResponse
{
    public static final IVersionedSerializer<ReadResponse> serializer = new Serializer();

    private static final int IS_ROWS = 1;
    private static final int IS_LAST = 2;
    private static final int HAS_COUNTS = 4;

    // of the counts
    private static final int HAS_TOTALS = 1;

    static final SortedReadResponse EMPTY = new SortedReadResponse(Collections.emptyList(), false, 0, Collections.emptyList(), null);

    /**
     * A row of the replica that matches the query.
     */
    public static final class Hit
    {
        private static final int HAS_DIGEST = 1;
        private static final int HAS_ROW = 2;
        // 4 is kept for a partition that has more rows

        public final SortedPlace place;
        /** Of what the replica has for the row, with its deletions and timestamps. */
        @Nullable
        public final ByteBuffer digest;
        /** {@code null} if it wasn't asked for, or if it is too large with those before it. */
        @Nullable
        public final ReadResponse row;

        public Hit(SortedPlace place, @Nullable ByteBuffer digest, @Nullable ReadResponse row)
        {
            this.place = place;
            this.digest = digest;
            this.row = row;
        }
    }

    public final List<Hit> hits;
    /** Whether the replica has no hit after these. */
    public final boolean isLast;
    /** How many rows the replica has read beside the hits, as they were old or didn't match, or only to sort them. */
    public final long rowsLeftOut;
    /** The partitions of the first ones of the asked keys, each with its row if there is one, and with the deletions that cover it. */
    public final List<ReadResponse> rows;
    /** How many rows of the replica match, as {@link org.apache.cassandra.service.reads.sorted.PlacedRows#totals} has them. */
    @Nullable
    public final long[] totals;

    private SortedReadResponse(List<Hit> hits, boolean isLast, long rowsLeftOut, List<ReadResponse> rows, @Nullable long[] totals)
    {
        this.totals = totals;
        this.hits = hits;
        this.isLast = isLast;
        this.rowsLeftOut = rowsLeftOut;
        this.rows = rows;
    }

    public static SortedReadResponse ofHits(List<Hit> hits, boolean isLast, long rowsLeftOut)
    {
        return ofHits(hits, isLast, rowsLeftOut, null);
    }

    public static SortedReadResponse ofHits(List<Hit> hits, boolean isLast, long rowsLeftOut, @Nullable long[] totals)
    {
        return new SortedReadResponse(hits, isLast, rowsLeftOut, Collections.emptyList(), totals);
    }

    public static SortedReadResponse ofRows(List<ReadResponse> rows)
    {
        return new SortedReadResponse(Collections.emptyList(), false, 0, rows, null);
    }

    private int flags()
    {
        return !rows.isEmpty() ? IS_ROWS : (isLast ? IS_LAST : 0) | (totals == null ? 0 : HAS_COUNTS);
    }

    /**
     * They have a length of their own, so that there can be others beside the totals.
     */
    private static int sizeOfCounts(long[] totals)
    {
        int size = TypeSizes.sizeofUnsignedVInt(HAS_TOTALS) + TypeSizes.sizeofUnsignedVInt(totals.length);
        for (long total : totals)
            size += TypeSizes.sizeofUnsignedVInt(total);
        return size;
    }

    private static long[] readCounts(DataInputPlus in) throws IOException
    {
        try (DataInputBuffer counts = new DataInputBuffer(CheckedInput.readBytes(in, Integer.MAX_VALUE)))
        {
            int flags = counts.readUnsignedVInt32();
            if (flags != HAS_TOTALS)
                throw new IOException("Unknown flags of the counts of a sorted answer: " + flags);
            long[] totals = new long[CheckedInput.readCount(counts, Integer.MAX_VALUE)];
            for (int i = 0; i < totals.length; i++)
            {
                totals[i] = counts.readUnsignedVInt();
                if (totals[i] < 0)
                    throw new IOException("A sorted answer with a total of " + totals[i]);
            }
            if (counts.available() > 0)
                throw new IOException("The counts of a sorted answer have more than it says");
            return totals;
        }
    }

    @Override
    public UnfilteredPartitionIterator makeIterator(ReadCommand command)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public ByteBuffer digest(ReadCommand command)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public ByteBuffer repairedDataDigest()
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean isRepairedDigestConclusive()
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean mayIncludeRepairedDigest()
    {
        return false;
    }

    @Override
    public boolean isDigestResponse()
    {
        return false;
    }

    private static final class Serializer implements IVersionedSerializer<ReadResponse>
    {
        @Override
        public void serialize(ReadResponse response, DataOutputPlus out, int version) throws IOException
        {
            SortedReadResponse sorted = (SortedReadResponse) response;
            out.writeUnsignedVInt32(sorted.flags());
            if (!sorted.rows.isEmpty())
            {
                out.writeUnsignedVInt32(sorted.rows.size());
                for (ReadResponse row : sorted.rows)
                    ReadResponse.serializer.serialize(row, out, version);
                return;
            }
            out.writeUnsignedVInt32(sorted.hits.size());
            for (Hit hit : sorted.hits)
            {
                hit.place.serialize(out);
                out.writeByte((hit.digest == null ? 0 : Hit.HAS_DIGEST) | (hit.row == null ? 0 : Hit.HAS_ROW));
                if (hit.digest != null)
                    ByteBufferUtil.writeWithVIntLength(hit.digest, out);
                if (hit.row != null)
                    ReadResponse.serializer.serialize(hit.row, out, version);
            }
            out.writeUnsignedVInt(sorted.rowsLeftOut);
            if (sorted.totals == null)
                return;
            out.writeUnsignedVInt32(sizeOfCounts(sorted.totals));
            out.writeUnsignedVInt32(HAS_TOTALS);
            out.writeUnsignedVInt32(sorted.totals.length);
            for (long total : sorted.totals)
                out.writeUnsignedVInt(total);
        }

        @Override
        public ReadResponse deserialize(DataInputPlus in, int version) throws IOException
        {
            int answerFlags = in.readUnsignedVInt32();
            if (answerFlags != IS_ROWS && (answerFlags & ~(IS_LAST | HAS_COUNTS)) != 0)
                throw new IOException("Unknown flags of a sorted answer: " + answerFlags);
            int count = CheckedInput.readCount(in, Integer.MAX_VALUE);
            if (answerFlags == IS_ROWS)
            {
                List<ReadResponse> rows = new ArrayList<>();
                for (int i = 0; i < count; i++)
                    rows.add(ReadResponse.serializer.deserialize(in, version));
                return ofRows(rows);
            }
            List<Hit> hits = new ArrayList<>();
            for (int i = 0; i < count; i++)
            {
                SortedPlace place = SortedPlace.deserialize(in);
                int flags = in.readByte();
                if ((flags & ~(Hit.HAS_DIGEST | Hit.HAS_ROW)) != 0)
                    throw new IOException("Unknown flags of a hit: " + flags);
                ByteBuffer digest = (flags & Hit.HAS_DIGEST) == 0 ? null : ByteBuffer.wrap(CheckedInput.readBytes(in, FBUtilities.MAX_UNSIGNED_SHORT));
                ReadResponse row = (flags & Hit.HAS_ROW) == 0 ? null : ReadResponse.serializer.deserialize(in, version);
                hits.add(new Hit(place, digest, row));
            }
            long rowsLeftOut = in.readUnsignedVInt();
            return ofHits(hits, (answerFlags & IS_LAST) != 0, rowsLeftOut, (answerFlags & HAS_COUNTS) == 0 ? null : readCounts(in));
        }

        @Override
        public long serializedSize(ReadResponse response, int version)
        {
            SortedReadResponse sorted = (SortedReadResponse) response;
            long size = TypeSizes.sizeofUnsignedVInt(sorted.flags()) + TypeSizes.sizeofUnsignedVInt(sorted.rows.isEmpty() ? sorted.hits.size() : sorted.rows.size());
            size += sorted.rows.isEmpty() ? TypeSizes.sizeofUnsignedVInt(sorted.rowsLeftOut) : 0;
            for (Hit hit : sorted.hits)
            {
                size += hit.place.serializedSize() + 1; // flags
                size += hit.digest == null ? 0 : ByteBufferUtil.serializedSizeWithVIntLength(hit.digest);
                size += hit.row == null ? 0 : ReadResponse.serializer.serializedSize(hit.row, version);
            }
            if (sorted.totals != null)
                size += TypeSizes.sizeofUnsignedVInt(sizeOfCounts(sorted.totals)) + sizeOfCounts(sorted.totals);
            for (ReadResponse row : sorted.rows)
                size += ReadResponse.serializer.serializedSize(row, version);
            return size;
        }
    }
}
