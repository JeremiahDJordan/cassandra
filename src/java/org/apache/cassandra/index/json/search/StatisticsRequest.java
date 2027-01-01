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
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadCommandVerbHandler;
import org.apache.cassandra.db.ReplicaRead;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.IndexNotAvailableException;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.text.ChosenWords;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.CountedRows;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.Future;

/**
 * Asks a replica for statistics before a sort by score, or for the count of its part of a query.
 */
public final class StatisticsRequest
{
    public static final IVersionedSerializer<StatisticsRequest> serializer = new Serializer();
    public static final IVerbHandler<StatisticsRequest> handler = message ->
    {
        TableMetadata table = message.payload.command.metadata();
        ReadCommandVerbHandler.checkReadiness(table);
        if (message.trackWarnings())
            message.payload.command.trackWarnings();
        ReplicaRead read = ReplicaRead.start(message, table);
        if (message.payload.question == Question.EXACT_COUNT)
        {
            ReplicaAnswer<StatisticsAnswer> answer = message.payload.exactCount(message.from(), message.createdAtNanos(), message.expiresAtNanos());
            read.respond(answer.answer, answer.params, answer.elapsedNanos);
        }
        else
            NodeSearches.respond(message, read, message.payload.execute(message.from(), message.createdAtNanos(), message.expiresAtNanos()));
    };

    enum Question
    {
        /** About how many rows does the filter let through? */
        FILTERED_ROWS,
        /** How frequent are the words? */
        STATISTICS,
        /** How frequent can a word be that begins with what somebody types? */
        COUNTS_OF_START,
        /** Which words have the hashes of a paging state? */
        WORDS,
        /** How many rows match in the ranges assigned to this replica? */
        EXACT_COUNT;

        boolean isAboutCounts()
        {
            return this == STATISTICS || this == COUNTS_OF_START;
        }
    }

    private final PartitionRangeReadCommand command;
    private final boolean countRows;
    private final Question question;
    /** With the hashes for {@link Question#WORDS}. */
    @Nullable
    private final RankedText ranked;
    /** Those of the query that the question is about, {@code null} if it has token ranges. */
    @Nullable
    private final NamedPartitions partitions;
    @Nullable
    final List<AbstractBounds<PartitionPosition>> ranges;
    /** Those that the replica has for the coordinator, {@code null} for the whole ring, with {@link #ranges} and with {@link #partitions}. */
    @Nullable
    final ReplicatedRanges replicated;
    /** By which the coordinator knows the page. */
    private final long page;
    /** What the replica has used for this page before. */
    private final long usedSteps;
    private final boolean mayRefuse;

    StatisticsRequest(PartitionRangeReadCommand command, boolean countRows, Question question, @Nullable RankedText ranked,
                      @Nullable NamedPartitions partitions, @Nullable List<AbstractBounds<PartitionPosition>> ranges,
                      @Nullable ReplicatedRanges replicated, long page, long usedSteps, boolean mayRefuse)
    {
        this.command = command;
        this.countRows = countRows;
        this.question = question;
        this.ranked = ranked;
        this.partitions = partitions;
        this.ranges = ranges;
        this.replicated = replicated;
        this.page = page;
        this.usedSteps = usedSteps;
        this.mayRefuse = mayRefuse;
    }

    /**
     * @param coordinator this node or another
     */
    Future<ReplicaAnswer<StatisticsAnswer>> execute(InetAddressAndPort coordinator, long createdAtNanos, long expiresAtNanos)
    {
        if (question == Question.EXACT_COUNT)
            return NodeSearches.read(() -> exactCount(coordinator, createdAtNanos, expiresAtNanos));
        PageLimit work = PageLimit.ofStatistics(expiresAtNanos, usedSteps);
        MonitoredSearch monitored = new MonitoredSearch(command::name, question.name().toLowerCase(Locale.ROOT), countRows || question == Question.FILTERED_ROWS, work, coordinator, createdAtNanos);
        Future<ReplicaAnswer<StatisticsAnswer>> answer = NodeSearches.instance.submitRanked(coordinator, page, work, 1, mayRefuse, () -> ReplicaAnswer.of(() -> answer(work, coordinator), command.isTrackingWarnings(),
                                                                                                                                                        new StatisticsAnswer(usedSteps, 0, null, null)));
        answer.addListener(monitored::end);
        return answer;
    }

    private ReplicaAnswer<StatisticsAnswer> exactCount(InetAddressAndPort coordinator, long createdAtNanos, long expiresAtNanos)
    {
        PageLimit work = PageLimit.ofCount(expiresAtNanos, usedSteps);
        MonitoredSearch monitored = new MonitoredSearch(command::name, "count", false, work, coordinator, createdAtNanos);
        return NodeSearches.instance.run(coordinator, page, work, () -> monitored.run(() ->
            ReplicaAnswer.of(() -> answer(work, coordinator), command.isTrackingWarnings(), new StatisticsAnswer(usedSteps, StatisticsAnswer.NOT_COUNTED, null, null))));
    }

    private StatisticsAnswer answer(PageLimit work, InetAddressAndPort coordinator)
    {
        AbstractJsonIndex index = index(command);
        JsonExpression expression = AbstractJsonIndex.expression(command);
        List<AbstractBounds<PartitionPosition>> named = partitions == null ? null : partitions.ranges;
        switch (question)
        {
            case EXACT_COUNT:
                long matches = index.countRanges(command, ranges, work).orElse(StatisticsAnswer.NOT_COUNTED);
                return new StatisticsAnswer(work.usedSteps(), matches, null, null);
            case FILTERED_ROWS:
                long rows = count(index, expression, named, work);
                return new StatisticsAnswer(work.usedSteps(), rows, null, null);
            case STATISTICS:
            case COUNTS_OF_START:
                TextQuery query = expression.query().sort().search();
                TextStatistics ofAll = question == Question.STATISTICS ? index.statistics(query, named, replicated, expression.query().tracksTotal(), work) : index.statisticsOfStart(query, replicated, work);
                if (countRows && ofAll.needsChoice(query))
                {
                    PageLimit filter = PageLimit.ofStatistics(work.expiresAtNanos, work.usedSteps());
                    return NodeSearches.instance.run(coordinator, page, filter, () -> {
                        try
                        {
                            long counted = count(index, expression, named, filter);
                            return new StatisticsAnswer(filter.usedSteps(), counted, ofAll, null);
                        }
                        catch (SearchTooExpensiveException e)
                        {
                            e.report();
                            return new StatisticsAnswer(work.usedSteps(), StatisticsAnswer.FILTER_TOO_EXPENSIVE, ofAll, null);
                        }
                        finally
                        {
                            // for the log of slow queries
                            work.countRowsRead((int) filter.rowsRead());
                        }
                    });
                }
                return new StatisticsAnswer(work.usedSteps(), StatisticsAnswer.NOT_COUNTED, ofAll, null);
            case WORDS:
                ChosenWords words = index.chosenWords(ranked, named, replicated, work);
                return new StatisticsAnswer(work.usedSteps(), 0, null, words);
            default:
                throw new AssertionError(question);
        }
    }

    private long count(AbstractJsonIndex index, JsonExpression expression, @Nullable List<AbstractBounds<PartitionPosition>> named, PageLimit work)
    {
        List<AbstractBounds<PartitionPosition>> ranges = named == null ? Collections.singletonList(command.dataRange().keyRange()) : named;
        // it reads the rows that the filter names
        try (CountedRows counted = work.countIn(new CountedRows(localRead(command, ranges), () -> work.countRowsRead(1)));
             RowKey.Source keys = NamedKeys.filteredKeys(index, command, expression, ranges, replicated, work))
        {
            return NarrowSearch.countRows(keys);
        }
        catch (IOException e)
        {
            throw new FSReadError("Failed to read index " + index.getIndexMetadata().name, e);
        }
        finally
        {
            index.onRowsFetched(work.rowsRead());
        }
    }

    /**
     * @return the index of a command, if this node can answer with it
     */
    static AbstractJsonIndex index(PartitionRangeReadCommand command)
    {
        if (command.indexQueryPlan() == null)
            throw new IndexNotAvailableException(command.metadata());
        Keyspace.openAndGetStore(command.metadata()).indexManager.checkQueryability(command.indexQueryPlan());
        return (AbstractJsonIndex) command.indexQueryPlan().getFirst();
    }

    /**
     * @return the read that a search is for the metrics and limits of the table
     */
    static ReadCommand localRead(PartitionRangeReadCommand command, List<AbstractBounds<PartitionPosition>> ranges)
    {
        if (!NamedPartitions.areNamed(ranges))
            return command;
        DecoratedKey key = NamedPartitions.key(ranges.get(0));
        return trackingAs(command, SinglePartitionReadCommand.create(command.metadata(), command.nowInSec(), key, command.columnFilter(), command.clusteringIndexFilter(key)));
    }

    private static SinglePartitionReadCommand trackingAs(ReadCommand command, SinglePartitionReadCommand read)
    {
        if (command.isTrackingWarnings())
            read.trackWarnings();
        return read;
    }

    private static void writeRanges(List<AbstractBounds<PartitionPosition>> ranges, DataOutputPlus out, int version) throws IOException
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

    private static List<AbstractBounds<PartitionPosition>> readRanges(PartitionRangeReadCommand command, DataInputPlus in, int version) throws IOException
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

    private static long sizeOfRanges(List<AbstractBounds<PartitionPosition>> ranges, int version)
    {
        long size = TypeSizes.BOOL_SIZE + TypeSizes.sizeofUnsignedVInt(ranges.size());
        boolean named = NamedPartitions.areNamed(ranges);
        for (AbstractBounds<PartitionPosition> range : ranges)
            size += named ? ByteBufferUtil.serializedSizeWithVIntLength(NamedPartitions.key(range).getKey()) : AbstractBounds.rowPositionSerializer.serializedSize(range, version);
        return size;
    }

    private static final class Serializer implements IVersionedSerializer<StatisticsRequest>
    {
        /** A node has at most one separate range for each of its tokens. */
        private static final int MAX_BYTES_OF_RANGES = 1 << 20;

        /**
         * @return nothing for the whole ring
         */
        private static byte[] replicated(StatisticsRequest request)
        {
            boolean isPart = request.replicated != null && !request.replicated.isWholeRing();
            return isPart ? request.replicated.serialize(request.command.metadata().partitioner) : ByteArrayUtil.EMPTY_BYTE_ARRAY;
        }

        @Override
        public void serialize(StatisticsRequest request, DataOutputPlus out, int version) throws IOException
        {
            ReadCommand.serializer.serialize(request.command, out, version);
            out.writeByte(request.question.ordinal());
            if (request.question.isAboutCounts())
                out.writeBoolean(request.countRows);
            if (request.question == Question.WORDS)
                RankedText.stateSerializer.serialize(request.ranked, out, version);
            if (request.question == Question.EXACT_COUNT)
                writeRanges(request.ranges, out, version);
            else
            {
                out.writeBoolean(request.partitions != null);
                if (request.partitions != null)
                    request.partitions.writeTo(out);
                else
                    ByteArrayUtil.writeWithVIntLength(replicated(request), out);
            }
            out.writeUnsignedVInt(request.page);
            out.writeUnsignedVInt(request.usedSteps);
            out.writeBoolean(request.mayRefuse);
        }

        @Override
        public StatisticsRequest deserialize(DataInputPlus in, int version) throws IOException
        {
            PartitionRangeReadCommand command = (PartitionRangeReadCommand) ReadCommand.serializer.deserialize(in, version);
            Question question = Question.values()[in.readByte()];
            boolean countRows = question.isAboutCounts() && in.readBoolean();
            RankedText ranked = question == Question.WORDS ? RankedText.stateSerializer.deserialize(in, version) : null;
            List<AbstractBounds<PartitionPosition>> ranges = question == Question.EXACT_COUNT ? readRanges(command, in, version) : null;
            NamedPartitions partitions = ranges == null && in.readBoolean() ? NamedPartitions.readFrom(in) : null;
            byte[] bytes = ranges == null && partitions == null ? CheckedInput.readBytes(in, MAX_BYTES_OF_RANGES) : ByteArrayUtil.EMPTY_BYTE_ARRAY;
            ReplicatedRanges replicated = bytes.length == 0 ? null : ReplicatedRanges.deserialize(bytes, command.metadata().partitioner);
            return new StatisticsRequest(command, countRows, question, ranked, partitions, ranges, replicated, in.readUnsignedVInt(), in.readUnsignedVInt(), in.readBoolean());
        }

        @Override
        public long serializedSize(StatisticsRequest request, int version)
        {
            return ReadCommand.serializer.serializedSize(request.command, version)
                   + 1 + (request.question.isAboutCounts() ? TypeSizes.BOOL_SIZE : 0)
                   + (request.question == Question.WORDS ? RankedText.stateSerializer.serializedSize(request.ranked, version) : 0)
                   + (request.question == Question.EXACT_COUNT ? sizeOfRanges(request.ranges, version)
                                                               : TypeSizes.BOOL_SIZE + (request.partitions != null ? request.partitions.size()
                                                                                                                         : ByteArrayUtil.serializedSizeWithVIntLength(replicated(request))))
                   + TypeSizes.sizeofUnsignedVInt(request.page) + TypeSizes.sizeofUnsignedVInt(request.usedSteps) + TypeSizes.sizeof(request.mayRefuse);
        }
    }
}
