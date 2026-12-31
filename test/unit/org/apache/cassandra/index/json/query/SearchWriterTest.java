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

package org.apache.cassandra.index.json.query;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.text.Texts;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SearchWriterTest
{
    private static final int MAX_NUMBER_LENGTH = 1000;

    private static QueryExpression parse(ByteBuffer expression) throws InvalidExpressionException
    {
        return QueryExpressionParser.parseStatement(expression, MAX_NUMBER_LENGTH, Texts.NO_PATHS);
    }

    private static Filter.Condition condition(String filter) throws InvalidExpressionException
    {
        return (Filter.Condition) parse(SearchWriter.expression(filter, null)).filter();
    }

    /**
     * Each name comes back as it was, whatever characters it has.
     */
    @Test
    public void testNames() throws Exception
    {
        String[] parts = { "a", "B", "0", "12", ".", "&", ",", " ", "*", "\"", "\\", "é", "😀", "\u0001", "$", "'" };
        Random random = new Random(1);
        for (int i = 0; i < 2000; i++)
        {
            List<String> names = new ArrayList<>();
            for (int j = random.nextInt(3); j >= 0; j--)
            {
                StringBuilder name = new StringBuilder();
                for (int k = random.nextInt(4); k >= 0; k--)
                    name.append(parts[random.nextInt(parts.length)]);
                names.add(name.toString());
            }
            if (names.stream().anyMatch(name -> name.startsWith("$")))
                assertThatThrownBy(() -> SearchWriter.path(names)).isInstanceOf(InvalidRequestException.class);
            else
                assertThat(condition(SearchWriter.condition(SearchWriter.path(names), "$eq", "1")).segments()).isEqualTo(names);
        }
        assertThatThrownBy(() -> SearchWriter.path(List.of("a", ""))).isInstanceOf(InvalidRequestException.class);
        for (String path : List.of("a,b", " a", "a "))
            assertThatThrownBy(() -> SearchWriter.textPaths(List.of("c", path))).isInstanceOf(InvalidRequestException.class);
    }

    @Test
    public void testValues() throws Exception
    {
        for (String value : List.of("null", "true", "-1.50", "1e400", "\"a\\\"\\\\\\n\\u0001é😀\"", "{\"$date\":-5}", "{\"$uuid\":\"5b6962dd-3f90-4c93-8f61-eabfa4a803e2\"}",
                                    "{\"$objectId\":\"0123456789abcdef01234567\"}", "[]", "{}", "[1,[\"x\",{\"b\":null,\"a\":[{}]}]]"))
        {
            JsonValue parsed = DocumentParser.parse(ByteBufferUtil.bytes("{\"v\":" + value + '}'), MAX_NUMBER_LENGTH, DocumentParser.UNLIMITED_VALUES).root().get("v");
            assertThat(SearchWriter.value(parsed)).isEqualTo(value);
        }
    }

    @Test
    public void testExpression() throws Exception
    {
        String filter = SearchWriter.and(List.of(SearchWriter.isNotNull("a"), SearchWriter.not(SearchWriter.isNull("b"))));
        QueryExpression expression = parse(SearchWriter.expression(filter, SearchWriter.object("a", SearchWriter.order(true, true))));
        assertThat(FilterPrinter.print(expression.filter())).isEqualTo("{\"$and\":[{\"$and\":[{\"a\":{\"$exists\":true}},{\"a\":{\"$null\":false}}]}," +
                                                                      "{\"$and\":[{\"b\":{\"$exists\":true}},{\"b\":{\"$null\":false}}]}]}");
        assertThat(expression.sort().fields().get(0).isDescending).isTrue();
        assertThat(expression.sort().fields().get(0).missing).isEqualTo(SortOrder.Missing.LAST);
        assertThat(ByteBufferUtil.string(SearchWriter.expression(null, null))).isEqualTo("{}");
    }
}
