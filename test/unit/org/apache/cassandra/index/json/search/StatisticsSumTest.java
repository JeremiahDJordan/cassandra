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

import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class StatisticsSumTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    /** About 250 KB, near to what a node can give. */
    private static StatisticsAnswer answer(TextQuery query, int firstWord)
    {
        TextStatistics statistics = new TextStatistics(query);
        for (int i = 0; i < 250; i++)
            statistics.addTerm(0, ByteBufferUtil.getArray(ByteBufferUtil.bytes("zor" + (firstWord + i) + "q".repeat(990))), 0, 1);
        return new StatisticsAnswer(0, 0, statistics, null);
    }

    @Test
    public void testLimit() throws Exception
    {
        try (TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("title", null, null))))
        {
            TextQuery query = paths.query("zor", Map.of("title", 1f), new TextQuery.Options(false, 0, 0, true, 1000));
            StatisticsSum same = new StatisticsSum();
            for (int node = 0; node < 200; node++)
                same.add(answer(query, 0));
            assertThat(same.get().statistics.terms(0)).hasSize(251);
            assertThat(same.get().statistics.terms(0).values()).anyMatch(counts -> counts[0] == 200);

            StatisticsSum different = new StatisticsSum();
            for (int node = 0; node < 60; node++)
                different.add(answer(query, 1000 * node));
            assertThatThrownBy(() -> {
                for (int node = 60; node < 80; node++)
                    different.add(answer(query, 1000 * node));
            }).isInstanceOf(InvalidRequestException.class).hasMessageContaining("Too many words of the index");
        }
    }
}
