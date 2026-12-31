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

package org.apache.cassandra.index.json.matcher;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.TypedValueEncoder;

import static org.assertj.core.api.Assertions.assertThat;

public class ValueOrderTest
{
    private static final int SETS = 5_000;
    private static final int VALUES = 12;

    private static final char SCALAR = '\u4000';
    /** Next to each other those that are equal, or nearly. */
    private static final String[] SCALARS = { "null", "true", "false", "0", "-0.0", "1", "1.0", "10e-1",
                                              "9007199254740992", "9007199254740993", "9007199254740992.0",
                                              "9223372036854775807", "9223372036854775808", "1e400", "1e401", "1e400",
                                              "\"\"", "\"a\"", "\"\\u0061\"", "\"b\"", "\"\\ud800\"", "\"\ufffd\"",
                                              "\"\ue000\"", "\"\ud83d\ude00\"", "{\"$date\":1}", "{\"$date\":1.0}",
                                              "{\"$date\":1.5}", "{\"$date\":2}", "{\"$binary\":\"QQ==\"}",
                                              "{\"$binary\":\"QQ\"}", "{\"$binary\":\"!\"}", "\"QQ==\"",
                                              "{\"$objectId\":\"0123456789ABCDEF01234567\"}",
                                              "\"0123456789abcdef01234567\"",
                                              "{\"$uuid\":\"01234567-89AB-cdef-0123-456789abcdef\"}",
                                              "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}",
                                              "\"01234567-89ab-cdef-0123-456789abcdef\"" };

    /**
     * Two values are equal exactly when the hashes of two arrays with one of them each are: inside an array every value
     * has a hash.
     */
    @Test
    public void testEqualityIsThatOfTheHashes() throws Exception
    {
        int equalContainers = 0;
        int different = 0;
        for (int seed = 0; seed < SETS; seed++)
        {
            Random random = new Random(seed);
            List<String> texts = new ArrayList<>();
            for (int i = 0; i < VALUES; i++)
                texts.add(i > 0 && random.nextInt(3) == 0 ? similar(random, texts.get(random.nextInt(i)))
                                                          : text(random, 4));
            ArrayValue left = parse(texts);
            ArrayValue right = parse(texts);
            for (int i = 0; i < VALUES; i++)
            {
                for (int j = 0; j < VALUES; j++)
                {
                    boolean isEqual = ValueOrder.compare(left.element(i), right.element(j)) == 0;
                    boolean hasEqualHash = Arrays.equals(hash(texts.get(i)), hash(texts.get(j)));
                    assertThat(isEqual).as("seed %d: %s and %s", seed, withScalars(texts.get(i)),
                                                   withScalars(texts.get(j)))
                                       .isEqualTo(hasEqualHash);
                    if (!isEqual)
                        different++;
                    else if (i != j && left.element(i).isContainer())
                        equalContainers++;
                }
            }
        }
        assertThat(equalContainers).isGreaterThan(SETS);
        assertThat(different).isGreaterThan(SETS);
    }

    /**
     * What the search in a sorted list needs.
     */
    @Test
    public void testOrderIsTotal() throws Exception
    {
        for (int seed = 0; seed < SETS; seed++)
        {
            Random random = new Random(seed);
            List<String> texts = new ArrayList<>();
            for (int i = 0; i < VALUES; i++)
                texts.add(i > 0 && random.nextBoolean() ? similar(random, texts.get(random.nextInt(i)))
                                                        : text(random, 3));
            ArrayValue array = parse(texts);
            List<JsonValue> values = new ArrayList<>();
            for (int i = 0; i < VALUES; i++)
                values.add(array.element(i));
            values.sort(ValueOrder::compare);
            for (int i = 0; i < VALUES; i++)
            {
                for (int j = 0; j <= i; j++)
                {
                    int order = ValueOrder.compare(values.get(i), values.get(j));
                    assertThat(order).as("seed %d", seed).isGreaterThanOrEqualTo(0);
                    int opposite = ValueOrder.compare(values.get(j), values.get(i));
                    assertThat(Integer.signum(opposite)).as("seed %d", seed).isEqualTo(-Integer.signum(order));
                }
            }
        }
    }

    /**
     * @param values the texts, with the character {@link #SCALAR} plus a position in the list for each scalar
     */
    private static String withScalars(String values)
    {
        StringBuilder text = new StringBuilder();
        for (char c : values.toCharArray())
        {
            if (isScalar(c))
                text.append(SCALARS[c - SCALAR]);
            else
                text.append(c);
        }
        return text.toString();
    }

    private static boolean isScalar(char c)
    {
        return c >= SCALAR && c < SCALAR + SCALARS.length;
    }

    private static byte[] hash(String text) throws Exception
    {
        return TypedValueEncoder.containerHash(parse(List.of(text)));
    }

    private static ArrayValue parse(List<String> values) throws Exception
    {
        String document = "{\"a\":[" + withScalars(String.join(",", values)) + "]}";
        return (ArrayValue) DocumentParser.parse(Matchers.utf8(document), Matchers.MAX_NUMBER_LENGTH,
                                                 DocumentParser.UNLIMITED_VALUES).root().get("a");
    }

    private static String text(Random random, int depth)
    {
        int choice = depth == 0 ? 0 : random.nextInt(4);
        if (choice < 2)
            return String.valueOf((char) (SCALAR + random.nextInt(SCALARS.length)));
        StringBuilder text = new StringBuilder(choice == 2 ? "[" : "{");
        for (int i = 0, size = random.nextInt(4); i < size; i++)
        {
            text.append(i > 0 ? "," : "");
            if (choice == 3)
                text.append('"').append("ab\ue000".charAt(random.nextInt(3))).append("\":");
            text.append(text(random, depth - 1));
        }
        return text.append(choice == 2 ? ']' : '}').toString();
    }

    /**
     * @return the text, with one of its scalars replaced by the next of the list if there is one
     */
    private static String similar(Random random, String text)
    {
        int position = random.nextInt(text.length());
        char c = text.charAt(position);
        if (!isScalar(c) || !isScalar((char) (c + 1)))
            return text;
        return text.substring(0, position) + (char) (c + 1) + text.substring(position + 1);
    }
}
