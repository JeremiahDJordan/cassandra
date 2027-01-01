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
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.index.json.text.ChosenWords;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The messages of a sorted query, whole and with other bytes.
 */
public class SearchMessagesTest extends JsonCQLTester
{
    private static final int VERSION = MessagingService.current_version;

    private static <T> T check(T message, IVersionedSerializer<T> serializer) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            serializer.serialize(message, out, VERSION);
            assertThat(serializer.serializedSize(message, VERSION)).isEqualTo(out.getLength());
            byte[] bytes = out.toByteArray();
            T received = serializer.deserialize(new CheckedMemory.Frames(bytes), VERSION);
            try (DataOutputBuffer again = new DataOutputBuffer())
            {
                serializer.serialize(received, again, VERSION);
                assertThat(again.toByteArray()).isEqualTo(bytes);
            }
            return received;
        }
    }

    @Test
    public void testMessages() throws Exception
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        String index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, brand'}");
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"title\": \"red shoes\"}')");
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) parseReadCommand("SELECT * FROM %s WHERE expr(" + index + ", '{\"query\":{\"match_bool_prefix\":{\"title\":{\"query\":\"red sho\",\"max_expansions\":2}}}}') LIMIT 10");
        DecoratedKey key = command.metadata().partitioner.decorateKey(ByteBufferUtil.bytes("a"));
        SortedPlace place = new SortedPlace(SortedPlace.scoreKey(1.5f), RowKey.of(key));
        DecoratedKey other = command.metadata().partitioner.decorateKey(ByteBufferUtil.bytes("b"));
        Range<PartitionPosition> range = key.compareTo(other) < 0 ? new Range<>(key, other) : new Range<>(other, key);

        JsonExpression expression = AbstractJsonIndex.expression(command);
        TextQuery query = expression.query().sort().search();
        TextStatistics statistics = new TextStatistics(query);
        for (String term : new String[]{ "shoe", "shoes", "shop", "shovel" })
            statistics.addTerm(1, term.getBytes(StandardCharsets.UTF_8), 0, 3);
        RankedText ranked = RankedText.of(query, statistics, false);
        assertThat(ranked.hasChosenWords(1)).isTrue();

        for (RankedText weights : new RankedText[]{ ranked, ranked.withOtherWords() })
        {
            JsonOrder order = new JsonOrder(expression.withRankedText(weights), 20, 4);
            for (boolean mayRefuse : new boolean[]{ false, true })
            {
                SortedReadCommand read = SortedReadCommand.hitsOfRanges(command, command.dataRange(), null, null, 5, place, 5000, VERSION, 7).withOrder(order, mayRefuse);
                SortedReadCommand received = (SortedReadCommand) check(read, ReadCommand.serializer);
                assertThat(received.mayRefuse()).isEqualTo(mayRefuse);
                assertThat(received.slots()).isEqualTo(read.slots());
                assertThat(((JsonOrder) received.order()).fewRows).isEqualTo(20);
                assertThat(((JsonOrder) received.order()).foundWords).isEqualTo(4);
            }
        }
        check(new SearchStop(42), SearchStop.serializer);
        for (StatisticsRequest.Question question : StatisticsRequest.Question.values())
        {
            if (question == StatisticsRequest.Question.EXACT_COUNT)
            {
                StatisticsRequest count = new StatisticsRequest(command, false, question, null, null, List.of(range), null, 7, 300, false);
                assertThat(check(count, StatisticsRequest.serializer).ranges).containsExactly(range);
                continue;
            }
            RankedText known = question == StatisticsRequest.Question.WORDS ? ranked : null;
            check(new StatisticsRequest(command, true, question, known, null, null, null, 7, 300, true), StatisticsRequest.serializer);
            check(new StatisticsRequest(command, true, question, known, new NamedPartitions(List.of(key, other)), null, null, 7, 300, false), StatisticsRequest.serializer);
            ReplicatedRanges replicated = new ReplicatedRanges();
            replicated.add(key.getToken().minValue(), key.getToken());
            StatisticsRequest ofRanges = new StatisticsRequest(command, true, question, known, null, null, replicated, 7, 300, false);
            assertThat(check(ofRanges, StatisticsRequest.serializer).replicated).isEqualTo(replicated);
        }
        check(new StatisticsAnswer(300, 5, statistics, null), StatisticsAnswer.serializer);
        check(new StatisticsAnswer(300, 0, null, chosenWords()), StatisticsAnswer.serializer);
    }

    private static ChosenWords chosenWords() throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeUnsignedVInt32(2);
            out.writeUnsignedVInt32(0);
            out.writeUnsignedVInt32(2);
            ByteBufferUtil.writeWithVIntLength(ByteBufferUtil.bytes("shoe"), out);
            ByteBufferUtil.writeWithVIntLength(ByteBufferUtil.bytes("shoes"), out);
            return ChosenWords.serializer.deserialize(new DataInputBuffer(out.toByteArray()), VERSION);
        }
    }

    /**
     * What a word has for each path, and the pattern of a fuzzy one, is made for a search and not when the words are read.
     */
    @Test
    public void testManyWords() throws IOException
    {
        int paths = 32;
        for (boolean isFuzzy : new boolean[]{ true, false })
        {
            for (boolean isState : new boolean[]{ false, true })
            {
                byte[] bytes = manyWords(paths, isFuzzy, isState, 0, 0);
                IVersionedSerializer<RankedText> serializer = isState ? RankedText.stateSerializer : RankedText.serializer;
                assertThat(CheckedMemory.read("many words", () -> serializer.deserialize(new DataInputBuffer(bytes), VERSION))).isTrue();
            }
        }
    }

    /**
     * The words that a request has for its patterns take no more than all of it can.
     */
    @Test
    public void testManyFoundWords() throws IOException
    {
        for (int[] found : new int[][]{ { 1, 1000, 1, 1 }, { 1, 20, 1024, 1 }, { 1, 1001, 1, 0 }, { 1, 2, 1025, 0 }, { 400, 1000, 1, 0 }, { 400, 1, 1024, 0 } })
        {
            byte[] bytes = manyWords(1, true, false, found[1], found[2], found[0]);
            for (boolean isInFrames : new boolean[]{ false, true })
                assertThat(CheckedMemory.read("found words", () -> RankedText.serializer.deserialize(isInFrames ? new CheckedMemory.Frames(bytes) : new DataInputBuffer(bytes), VERSION)))
                .as("%s", Arrays.toString(found)).isEqualTo(found[3] == 1);
        }
    }

    private static byte[] manyWords(int paths, boolean isFuzzy, boolean isState, int found, int bytesOfFound) throws IOException
    {
        return manyWords(paths, isFuzzy, isState, found, bytesOfFound, isFuzzy ? 400 : 10);
    }

    /**
     * @param found how many words each pattern has beside it
     */
    private static byte[] manyWords(int paths, boolean isFuzzy, boolean isState, int found, int bytesOfFound, int words) throws IOException
    {
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.writeBoolean(false);
            out.writeBoolean(false);
            out.writeUnsignedVInt32(1);
            out.writeFloat(0);
            out.writeUnsignedVInt32(0);
            out.writeUnsignedVInt32(paths);
            for (int path = 0; path < paths; path++)
                writeWeight(path, out);
            out.writeUnsignedVInt32(words);
            for (int word = 0; word < words; word++)
            {
                out.writeByte(isFuzzy ? 1 : 0);
                out.writeBoolean(false);
                out.writeUnsignedVInt(1L);
                out.writeUnsignedVInt32(isFuzzy ? 2 : 0);
                out.writeUnsignedVInt32(0);
                out.writeUnsignedVInt32(0); // no member key
                int terms = isFuzzy ? 1 : 1024;
                out.writeUnsignedVInt32(terms);
                for (int term = 0; term < terms; term++)
                    ByteBufferUtil.writeWithVIntLength(isFuzzy ? ByteBufferUtil.bytes("abcdefghijklmnopqrstuvwxyz0123456789") : ByteBuffer.allocate(2).putShort(0, (short) term), out);
                int pathsOf = isFuzzy ? 1 : paths;
                out.writeUnsignedVInt32(pathsOf);
                for (int path = 0; path < pathsOf; path++)
                {
                    writeWeight(path, out);
                    if (isFuzzy)
                        out.writeFloat(1);
                }
                out.writeBoolean(false);
                if (isState)
                    continue;
                out.writeBoolean(found > 0);
                if (found > 0)
                    out.writeUnsignedVInt32(found);
                for (int i = 0; i < found; i++)
                    ByteBufferUtil.writeWithVIntLength(ByteBuffer.allocate(bytesOfFound), out);
            }
            return out.toByteArray();
        }
    }

    private static void writeWeight(int path, DataOutputBuffer out) throws IOException
    {
        out.writeUnsignedVInt32(path);
        out.writeFloat(1);
    }
}
