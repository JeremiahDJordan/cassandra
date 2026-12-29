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
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import javax.annotation.Nullable;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReplicaRead;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.text.ChosenWords;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.concurrent.Future;

/**
 * Asks a replica about its rows before a page of a sort by score. The answer is about everything that the replica has, as
 * its counts aren't kept by token.
 */
public final class StatisticsRequest
{
    public static final IVersionedSerializer<StatisticsRequest> serializer = new Serializer();
    public static final IVerbHandler<StatisticsRequest> handler = message ->
    {
        TableMetadata table = message.payload.command.metadata();
        ReplicaRead.checkReadiness(table);
        if (message.trackWarnings())
            message.payload.command.trackWarnings();
        NodeSearches.respond(message, ReplicaRead.start(message, table), message.payload.execute(message.from(), message.createdAtNanos(), message.expiresAtNanos()));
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
        WORDS;

        boolean isAboutCounts()
        {
            return this == STATISTICS || this == COUNTS_OF_START;
        }
    }

    /** Names the index; the token range has no effect. */
    private final PartitionRangeReadCommand command;
    private final boolean countRows;
    private final Question question;
    /** With the hashes for {@link Question#WORDS}. */
    @Nullable
    private final RankedText ranked;
    /** Those of the query that the question is about, {@code null} if it has token ranges. */
    @Nullable
    private final NamedPartitions partitions;
    /** By which the coordinator knows the page. */
    private final long page;
    /** What the replica has used for this page before. */
    private final long usedSteps;
    private final boolean mayRefuse;

    StatisticsRequest(PartitionRangeReadCommand command, boolean countRows, Question question, @Nullable RankedText ranked,
                      @Nullable NamedPartitions partitions, long page, long usedSteps, boolean mayRefuse)
    {
        this.command = command;
        this.countRows = countRows;
        this.question = question;
        this.ranked = ranked;
        this.partitions = partitions;
        this.page = page;
        this.usedSteps = usedSteps;
        this.mayRefuse = mayRefuse;
    }

    /**
     * @param coordinator this node or another
     */
    Future<ReplicaAnswer<StatisticsAnswer>> execute(InetAddressAndPort coordinator, long createdAtNanos, long expiresAtNanos)
    {
        PageLimit work = PageLimit.ofStatistics(expiresAtNanos, usedSteps);
        MonitoredSearch monitored = new MonitoredSearch(command::name, question.name().toLowerCase(Locale.ROOT), false, work, coordinator, createdAtNanos);
        Future<ReplicaAnswer<StatisticsAnswer>> answer = NodeSearches.instance.submitRanked(coordinator, page, work, 1, mayRefuse, () -> ReplicaAnswer.of(() -> answer(work, coordinator), command.isTrackingWarnings(),
                                                                                                                                                        new StatisticsAnswer(usedSteps, 0, null, null)));
        answer.addListener(monitored::end);
        return answer;
    }

    private StatisticsAnswer answer(PageLimit work, InetAddressAndPort coordinator)
    {
        AbstractJsonIndex index = ReplicaSearch.index(command);
        JsonExpression expression = AbstractJsonIndex.expression(command);
        List<AbstractBounds<PartitionPosition>> named = partitions == null ? null : partitions.ranges;
        switch (question)
        {
            case FILTERED_ROWS:
                long rows = count(index, expression, named, work);
                return new StatisticsAnswer(work.usedSteps(), rows, null, null);
            case STATISTICS:
            case COUNTS_OF_START:
                TextQuery query = expression.query().sort().search();
                TextStatistics ofAll = question == Question.STATISTICS ? index.statistics(query, named, work) : index.statisticsOfStart(query, work);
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
                    });
                }
                return new StatisticsAnswer(work.usedSteps(), StatisticsAnswer.NOT_COUNTED, ofAll, null);
            case WORDS:
                ChosenWords words = index.chosenWords(ranked, named, work);
                return new StatisticsAnswer(work.usedSteps(), 0, null, words);
            default:
                throw new AssertionError(question);
        }
    }

    private long count(AbstractJsonIndex index, JsonExpression expression, @Nullable List<AbstractBounds<PartitionPosition>> named, PageLimit work)
    {
        List<AbstractBounds<PartitionPosition>> ranges = named == null ? Collections.singletonList(command.dataRange().keyRange()) : named;
        try (RowKey.Source keys = NamedKeys.filteredKeys(index, command, expression, ranges, work))
        {
            return NarrowSearch.countRows(keys);
        }
        catch (IOException e)
        {
            throw new FSReadError("Failed to read index " + index.getIndexMetadata().name, e);
        }
    }

    private static final class Serializer implements IVersionedSerializer<StatisticsRequest>
    {
        @Override
        public void serialize(StatisticsRequest request, DataOutputPlus out, int version) throws IOException
        {
            ReadCommand.serializer.serialize(request.command, out, version);
            out.writeByte(request.question.ordinal());
            if (request.question.isAboutCounts())
                out.writeBoolean(request.countRows);
            if (request.question == Question.WORDS)
                RankedText.stateSerializer.serialize(request.ranked, out, version);
            out.writeBoolean(request.partitions != null);
            if (request.partitions != null)
                request.partitions.writeTo(out);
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
            NamedPartitions partitions = in.readBoolean() ? NamedPartitions.readFrom(in) : null;
            return new StatisticsRequest(command, countRows, question, ranked, partitions, in.readUnsignedVInt(), in.readUnsignedVInt(), in.readBoolean());
        }

        @Override
        public long serializedSize(StatisticsRequest request, int version)
        {
            return ReadCommand.serializer.serializedSize(request.command, version)
                   + 1 + (request.question.isAboutCounts() ? TypeSizes.BOOL_SIZE : 0)
                   + (request.question == Question.WORDS ? RankedText.stateSerializer.serializedSize(request.ranked, version) : 0)
                   + TypeSizes.sizeof(request.partitions != null)
                   + (request.partitions == null ? 0 : request.partitions.size())
                   + TypeSizes.sizeofUnsignedVInt(request.page) + TypeSizes.sizeofUnsignedVInt(request.usedSteps) + TypeSizes.sizeof(request.mayRefuse);
        }
    }
}
