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
import javax.annotation.Nullable;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.index.json.text.ChosenWords;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;

/**
 * What a node answers to a {@link StatisticsRequest}, which asks for one of the three.
 */
public final class StatisticsAnswer
{
    public static final IVersionedSerializer<StatisticsAnswer> serializer = new Serializer();

    /** With those that the page has used on the node before. */
    final long usedSteps;
    static final long NOT_COUNTED = -1;
    static final long FILTER_TOO_EXPENSIVE = -2;
    final long filteredRows;
    /** Of the node that has the most. */
    final long mostFilteredRows;
    @Nullable
    final TextStatistics statistics;
    @Nullable
    final ChosenWords words;

    StatisticsAnswer(long usedSteps, long filteredRows, @Nullable TextStatistics statistics, @Nullable ChosenWords words)
    {
        this(usedSteps, filteredRows, filteredRows, statistics, words);
    }

    private StatisticsAnswer(long usedSteps, long filteredRows, long mostFilteredRows, @Nullable TextStatistics statistics, @Nullable ChosenWords words)
    {
        this.usedSteps = usedSteps;
        this.filteredRows = filteredRows;
        this.mostFilteredRows = mostFilteredRows;
        this.statistics = statistics;
        this.words = words;
    }

    /**
     * @param other of another node to the same question
     */
    StatisticsAnswer plus(StatisticsAnswer other)
    {
        if (statistics != null)
            statistics.add(other.statistics);
        if (words != null)
            words.add(other.words);
        return new StatisticsAnswer(0, filteredRows + other.filteredRows, Math.max(mostFilteredRows, other.mostFilteredRows), statistics, words);
    }

    /**
     * @param other of a node whose rows count already
     */
    StatisticsAnswer plusUnknownWords(StatisticsAnswer other)
    {
        if (statistics != null)
            statistics.addUnknownTerms(other.statistics);
        if (words != null)
            words.add(other.words);
        return new StatisticsAnswer(0, filteredRows, Math.max(mostFilteredRows, other.mostFilteredRows), statistics, words);
    }

    private static final class Serializer implements IVersionedSerializer<StatisticsAnswer>
    {
        @Override
        public void serialize(StatisticsAnswer answer, DataOutputPlus out, int version) throws IOException
        {
            out.writeUnsignedVInt(answer.usedSteps);
            out.writeUnsignedVInt(answer.filteredRows - FILTER_TOO_EXPENSIVE);
            out.writeBoolean(answer.statistics != null);
            if (answer.statistics != null)
                TextStatistics.serializer.serialize(answer.statistics, out, version);
            out.writeBoolean(answer.words != null);
            if (answer.words != null)
                ChosenWords.serializer.serialize(answer.words, out, version);
        }

        @Override
        public StatisticsAnswer deserialize(DataInputPlus in, int version) throws IOException
        {
            long usedSteps = in.readUnsignedVInt();
            long filteredRows = in.readUnsignedVInt() + FILTER_TOO_EXPENSIVE;
            TextStatistics statistics = in.readBoolean() ? TextStatistics.serializer.deserialize(in, version) : null;
            ChosenWords words = in.readBoolean() ? ChosenWords.serializer.deserialize(in, version) : null;
            return new StatisticsAnswer(usedSteps, filteredRows, statistics, words);
        }

        @Override
        public long serializedSize(StatisticsAnswer answer, int version)
        {
            return TypeSizes.sizeofUnsignedVInt(answer.usedSteps) + TypeSizes.sizeofUnsignedVInt(answer.filteredRows - FILTER_TOO_EXPENSIVE)
                   + TypeSizes.sizeof(answer.statistics != null)
                   + (answer.statistics == null ? 0 : TextStatistics.serializer.serializedSize(answer.statistics, version))
                   + TypeSizes.sizeof(answer.words != null)
                   + (answer.words == null ? 0 : ChosenWords.serializer.serializedSize(answer.words, version));
        }
    }
}
