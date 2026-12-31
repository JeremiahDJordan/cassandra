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
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadCommandVerbHandler;
import org.apache.cassandra.db.ReplicaRead;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.CheckedInput;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Asks a node for its next hits in the order of a sorted query. The command has the expression, the time of the query and,
 * as its limit, the number of hits.
 */
public final class SearchRequest
{
    public static final IVersionedSerializer<SearchRequest> serializer = new Serializer();
    public static final IVerbHandler<SearchRequest> handler = message ->
    {
        PartitionRangeReadCommand command = message.payload.command;
        ReadCommandVerbHandler.checkReadiness(command.metadata());
        ReplicaRead read = ReplicaRead.start(message, command.metadata());
        if (message.trackWarnings())
            command.trackWarnings();

        if (message.payload.rankedText != null)
        {
            NodeSearches.respond(message, read, ReplicaSearch.searchRanked(message.payload, message.from(), message.createdAtNanos(), message.expiresAtNanos()));
            return;
        }
        ReplicaAnswer<SearchBatch> batch = ReplicaSearch.searchByPath(message.payload, message.from(), message.createdAtNanos(), message.expiresAtNanos());
        read.respond(batch.answer, batch.params, batch.elapsedNanos);
    };

    /** In place of the bytes of the rows when the hits end before all of these are too large. */
    static final long ALL_ROWS = -1;
    /** In place of the number of words, on a page whose coordinator hasn't asked for the counts. */
    static final long UNKNOWN_WORDS = -1;

    final PartitionRangeReadCommand command;
    /** Sorted and without overlaps. */
    final List<AbstractBounds<PartitionPosition>> ranges;
    @Nullable
    final SortedPlace after;
    /** The weights of the words of a sort by score, {@code null} for another sort. */
    @Nullable
    final RankedText rankedText;
    /** That the filter lets through on a node, if they are so few that all words count, or {@link NarrowSearch#NOT_FEW}. */
    final int fewRows;
    /** Of {@link org.apache.cassandra.index.json.text.TextStatistics#foundWords}, or {@link #UNKNOWN_WORDS}. */
    final long foundWords;
    /** By which the coordinator knows the page. */
    final long page;
    /** What the replica has used for this page before. */
    final long usedSteps;
    /** Those of the ranges, by their number, whose hits have their rows. The others have their places only. */
    final BitSet rangesWithRows;
    /** Of all these rows together, or {@link #ALL_ROWS}. The first row that doesn't fit is left out, and those after it. */
    final long maxRowBytes;
    /** Whether to send digests even for hits with rows, for comparison with another replica. */
    final boolean needsDigests;
    final boolean mayRefuse;

    SearchRequest(PartitionRangeReadCommand command, List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after,
                  @Nullable RankedText rankedText, int fewRows, long foundWords, long page, long usedSteps, BitSet rangesWithRows, long maxRowBytes, boolean needsDigests, boolean mayRefuse)
    {
        this.command = command;
        this.ranges = ranges;
        this.after = after;
        this.rankedText = rankedText;
        this.fewRows = fewRows;
        this.foundWords = foundWords;
        this.page = page;
        this.usedSteps = usedSteps;
        this.rangesWithRows = rangesWithRows;
        this.maxRowBytes = maxRowBytes;
        this.needsDigests = needsDigests;
        this.mayRefuse = mayRefuse;
    }

    /**
     * @param key in one of the ranges
     */
    boolean wantsRow(RowKey key)
    {
        if (rangesWithRows.isEmpty())
            return false;
        int range = RowKey.rangeOf(ranges, key.partitionKey);
        return range >= 0 && rangesWithRows.get(range);
    }

    static void writeRanges(List<AbstractBounds<PartitionPosition>> ranges, DataOutputPlus out, int version) throws IOException
    {
        boolean named = NamedPartitions.areNamed(ranges);
        out.writeBoolean(named);
        out.writeUnsignedVInt32(ranges.size());
        for (AbstractBounds<PartitionPosition> range : ranges)
        {
            if (named)
                ByteBufferUtil.writeWithVIntLength(NamedPartitions.key(range).getKey(), out);
            else
                AbstractBounds.rowPositionSerializer.serialize(range, out, version);
        }
    }

    static List<AbstractBounds<PartitionPosition>> readRanges(PartitionRangeReadCommand command, DataInputPlus in, int version) throws IOException
    {
        List<AbstractBounds<PartitionPosition>> ranges;
        if (in.readBoolean())
            ranges = NamedPartitions.readFrom(in).ranges;
        else
        {
            int count = CheckedInput.readCount(in, Integer.MAX_VALUE);
            ranges = new ArrayList<>();
            for (int i = 0; i < count; i++)
                ranges.add(AbstractBounds.rowPositionSerializer.deserialize(in, command.metadata().partitioner, version));
        }
        return ranges;
    }

    static long sizeOfRanges(List<AbstractBounds<PartitionPosition>> ranges, int version)
    {
        long size = TypeSizes.BOOL_SIZE + TypeSizes.sizeofUnsignedVInt(ranges.size());
        boolean named = NamedPartitions.areNamed(ranges);
        for (AbstractBounds<PartitionPosition> range : ranges)
            size += named ? ByteBufferUtil.serializedSizeWithVIntLength(NamedPartitions.key(range).getKey()) : AbstractBounds.rowPositionSerializer.serializedSize(range, version);
        return size;
    }

    private static final class Serializer implements IVersionedSerializer<SearchRequest>
    {
        @Override
        public void serialize(SearchRequest request, DataOutputPlus out, int version) throws IOException
        {
            ReadCommand.serializer.serialize(request.command, out, version);
            writeRanges(request.ranges, out, version);
            out.writeBoolean(request.after != null);
            if (request.after != null)
                SearchBatch.writePlace(request.after, out);
            out.writeBoolean(request.rankedText != null);
            if (request.rankedText != null)
                RankedText.serializer.serialize(request.rankedText, out, version);
            NarrowSearch.writeFewRows(request.fewRows, out);
            out.writeUnsignedVInt(request.foundWords - UNKNOWN_WORDS);
            out.writeUnsignedVInt(request.page);
            out.writeUnsignedVInt(request.usedSteps);
            out.writeBoolean(request.needsDigests);
            out.writeBoolean(request.mayRefuse);
            out.writeUnsignedVInt(request.maxRowBytes - ALL_ROWS);
            if (request.maxRowBytes > 0)
                ByteArrayUtil.writeWithVIntLength(request.rangesWithRows.toByteArray(), out);
        }

        @Override
        public SearchRequest deserialize(DataInputPlus in, int version) throws IOException
        {
            PartitionRangeReadCommand command = (PartitionRangeReadCommand) ReadCommand.serializer.deserialize(in, version);
            List<AbstractBounds<PartitionPosition>> ranges = readRanges(command, in, version);
            SortedPlace after = in.readBoolean() ? SearchBatch.readPlace(in) : null;
            RankedText rankedText = in.readBoolean() ? RankedText.serializer.deserialize(in, version) : null;
            int fewRows = NarrowSearch.readFewRows(in);
            long foundWords = in.readUnsignedVInt() + UNKNOWN_WORDS;
            long page = in.readUnsignedVInt();
            long usedSteps = in.readUnsignedVInt();
            boolean needsDigests = in.readBoolean();
            boolean mayRefuse = in.readBoolean();
            long maxRowBytes = in.readUnsignedVInt() + ALL_ROWS;
            BitSet rangesWithRows = maxRowBytes > 0 ? BitSet.valueOf(CheckedInput.readBytes(in, (ranges.size() + 7) >>> 3)) : new BitSet();
            return new SearchRequest(command, ranges, after, rankedText, fewRows, foundWords, page, usedSteps, rangesWithRows, maxRowBytes, needsDigests, mayRefuse);
        }

        @Override
        public long serializedSize(SearchRequest request, int version)
        {
            long size = ReadCommand.serializer.serializedSize(request.command, version)
                        + sizeOfRanges(request.ranges, version)
                        + TypeSizes.sizeof(request.after != null)
                        + TypeSizes.sizeof(request.rankedText != null)
                        + NarrowSearch.sizeOfFewRows(request.fewRows)
                        + TypeSizes.sizeofUnsignedVInt(request.foundWords - UNKNOWN_WORDS)
                        + TypeSizes.sizeofUnsignedVInt(request.page)
                        + TypeSizes.sizeofUnsignedVInt(request.usedSteps)
                        + TypeSizes.sizeof(request.needsDigests)
                        + TypeSizes.sizeof(request.mayRefuse)
                        + TypeSizes.sizeofUnsignedVInt(request.maxRowBytes - ALL_ROWS);
            if (request.maxRowBytes > 0)
            {
                int bytes = (request.rangesWithRows.length() + 7) >>> 3;
                size += TypeSizes.sizeofUnsignedVInt(bytes) + bytes;
            }
            if (request.after != null)
                size += SearchBatch.sizeOfPlace(request.after);
            if (request.rankedText != null)
                size += RankedText.serializer.serializedSize(request.rankedText, version);
            return size;
        }
    }
}
