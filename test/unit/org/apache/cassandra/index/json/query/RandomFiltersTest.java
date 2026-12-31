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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.index.json.text.Texts;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Random filters are written as JSON. What the parser gives is compared with the push-down of {@code $not} and the
 * simplification as they are defined, one after the other. Every filter has its own fixed seed, named by a failure.
 */
public class RandomFiltersTest
{
    private static final int FILTERS = 50_000;
    private static final int DEPTH = 5;
    private static final int MAX_OPERATORS = 100;

    private static final String EVERYTHING = "{}";
    private static final String NOTHING = "{\"$or\":[]}";
    /** The start of a filter for an element. */
    private static final String ON_MEMBER = "{\"m\":{\"$";

    private static final String[] PATHS = { "a", "b.c", "a&.b", ".x", "d.0", "\u20ac", "a,*", "_id", "$vector" };
    private static final String[] SCALARS = { "0", "-1.50", "1e2", "true", "false", "\"\"", "\"x y\"",
                                              "\"\ud83d\ude00\"", "{\"$date\":7}",
                                              "{\"$uuid\":\"01234567-89ab-cdef-0123-456789abcdef\"}",
                                              "{\"$objectId\":\"0123456789abcdef01234567\"}" };
    private static final String[] OTHER_LITERALS = { "null", "[]", "{}", "[1,[null]]", "{\"x\":{\"y\":[{}]}}" };
    private static final String[][] INVALID = { { "$gt", "null" }, { "$lte", "[1]" }, { "$in", "5" }, { "$all", "[]" },
                                                { "$size", "-1" }, { "$exists", "1" }, { "$nor", "1" },
                                                { "$eq", "1e400" }, { "$ne", "{\"$x\":1}" },
                                                { "$nin", "[1,\"\\ud800\"]" } };

    @Test
    public void testFiltersAreParsedAsDefined() throws Exception
    {
        Set<Filter.Kind> kinds = EnumSet.noneOf(Filter.Kind.class);
        int tooLarge = 0;
        for (int seed = 0; seed < FILTERS; seed++)
        {
            Random random = new Random(seed);
            Node written = Node.random(random, DEPTH);
            String text = "{\"filter\":" + written.text(random) + '}';
            int operators = 0;
            for (Node condition : written.conditions())
                operators += condition.operand.startsWith(ON_MEMBER) ? 2 : 1;
            if (operators > MAX_OPERATORS)
            {
                tooLarge++;
                assertInvalid(seed, text);
                continue;
            }

            Filter parsed = parse(text);
            String printed = FilterPrinter.print(parsed);
            assertThat(printed).as("seed %d", seed).isEqualTo(written.pushDown(false).simplify().normalized());
            // what is left is not changed by another pass
            String again = FilterPrinter.print(parse("{\"filter\":" + printed + '}'));
            assertThat(again).as("seed %d", seed).isEqualTo(printed);
            kinds.add(parsed.kind());
        }
        // $match and $phrase need an index with words
        assertThat(kinds).isEqualTo(EnumSet.complementOf(EnumSet.of(Filter.Kind.TEXT, Filter.Kind.PHRASE)));
        assertThat(tooLarge).isPositive();
    }

    /**
     * Wherever it is, also in a part that does not change the result.
     */
    @Test
    public void testOneInvalidConditionIsFound()
    {
        int invalid = 0;
        for (int seed = 0; seed < FILTERS; seed++)
        {
            Random random = new Random(seed);
            Node filter = Node.random(random, DEPTH);
            List<Node> conditions = filter.conditions();
            if (conditions.isEmpty())
                continue;
            Node condition = conditions.get(random.nextInt(conditions.size()));
            String[] replacement = INVALID[random.nextInt(INVALID.length)];
            condition.operator = replacement[0];
            condition.operand = replacement[1];
            assertInvalid(seed, "{\"filter\":" + filter.text(random) + '}');
            invalid++;
        }
        assertThat(invalid).isGreaterThan(FILTERS / 3);
    }

    private static void assertInvalid(int seed, String text)
    {
        assertThatThrownBy(() -> parse(text)).as("seed %d", seed).isInstanceOf(InvalidExpressionException.class);
    }

    private static Filter parse(String text) throws InvalidExpressionException
    {
        FilterLimits limits = new FilterLimits(1_000, MAX_OPERATORS, 1_000, 16);
        return QueryExpressionParser.parseStatement(utf8(text), 100, Texts.NO_PATHS, limits).filter();
    }

    private static ByteBuffer utf8(String text)
    {
        return ByteBuffer.wrap(text.getBytes(StandardCharsets.UTF_8));
    }

    private static <T> T any(Random random, T[] values)
    {
        return values[random.nextInt(values.length)];
    }

    private static String literal(Random random, boolean isScalar)
    {
        return any(random, isScalar || random.nextInt(3) > 0 ? SCALARS : OTHER_LITERALS);
    }

    /**
     * A part of a filter:
     * <ul>
     * <li>one operator, with a path and an operand;
     * <li>the operators on one path: no operator, and the path;
     * <li>a filter object: no operator and no path;
     * <li>{@code $and}, {@code $or} or {@code $not}, without a path;
     * <li>a constant, with only an operand, once it is simplified.
     * </ul>
     */
    private static final class Node
    {
        private String operator;
        private final String path;
        private String operand;
        private final List<Node> members = new ArrayList<>();

        private Node(String operator, String path, String operand)
        {
            this.operator = operator;
            this.path = path;
            this.operand = operand;
        }

        private static Node random(Random random, int depth)
        {
            Node filter = new Node(null, null, null);
            Set<String> names = new HashSet<>();
            for (int i = random.nextInt(4); i > 0; i--)
            {
                boolean isLogical = depth > 0 && random.nextInt(3) > 0;
                String name = isLogical ? any(random, new String[]{ "$and", "$or", "$not" }) : any(random, PATHS);
                if (!names.add(name))
                    continue;
                Node member = isLogical ? new Node(name, null, null) : onPath(random, name);
                if (isLogical)
                {
                    for (int j = name.equals("$not") ? 1 : random.nextInt(4); j > 0; j--)
                        member.members.add(random(random, depth - 1));
                }
                filter.members.add(member);
            }
            return filter;
        }

        private static Node onPath(Random random, String path)
        {
            String[] operators = { "$exists" };
            if (path.equals("_id"))
                operators = new String[]{ "$eq", "$ne", "$gt", "$in", "$nin", "$exists" };
            else if (!path.equals("$vector"))
                operators = new String[]{ "$eq", "$ne", "$gt", "$gte", "$lt", "$lte", "$in", "$nin", "$all", "$exists",
                                          "$size", "$elemMatch" };
            Node node = new Node(null, path, null);
            Set<String> names = new HashSet<>();
            for (int i = 1 + random.nextInt(3); i > 0; i--)
            {
                String operator = any(random, operators);
                if (names.add(operator))
                    node.members.add(new Node(operator, path, operand(random, operator, path.equals("_id"))));
            }
            return node;
        }

        private static String operand(Random random, String operator, boolean isId)
        {
            switch (operator)
            {
                case "$exists":
                    return Boolean.toString(random.nextBoolean());
                case "$elemMatch":
                    String range = "{\"" + any(random, new String[]{ "$gt", "$gte", "$lt", "$lte" }) + "\":" + any(random, SCALARS) + '}';
                    return random.nextInt(3) == 0 ? "{\"m\":" + range + '}' : range;
                case "$size":
                    return Integer.toString(random.nextInt(3));
                case "$in":
                case "$nin":
                case "$all":
                    return '[' + String.join(",", list(random, operator.equals("$all") ? 1 : 0, isId)) + ']';
                case "$eq":
                case "$ne":
                    return literal(random, isId);
                default:
                    return any(random, SCALARS);
            }
        }

        private static List<String> list(Random random, int minimum, boolean isId)
        {
            List<String> values = new ArrayList<>();
            for (int i = random.nextInt(4) + minimum; i > 0; i--)
                values.add(literal(random, isId));
            return values;
        }

        private boolean isOperator()
        {
            return path != null && operand != null;
        }

        /**
         * @return every operator with an operand, in the order in which they are written
         */
        private List<Node> conditions()
        {
            List<Node> conditions = new ArrayList<>();
            if (isOperator())
                conditions.add(this);
            for (Node member : members)
                conditions.addAll(member.conditions());
            return conditions;
        }

        /**
         * @return the text; of what is a member of an object, its name and value
         */
        private String text(Random random)
        {
            if (isOperator())
                return '"' + operator + "\" :" + operand;

            String space = random.nextInt(4) == 0 ? " \n" : "";
            boolean isImplicit = path != null && members.size() == 1 && "$eq".equals(members.get(0).operator)
                                 && random.nextBoolean();
            if (isImplicit)
                return FilterPrinter.string(path) + ':' + space + members.get(0).operand;

            List<String> texts = new ArrayList<>();
            for (Node member : members)
                texts.add(space + member.text(random) + space);
            String list = String.join(",", texts);
            if (operator == null)
                return (path == null ? "" : FilterPrinter.string(path) + ':') + '{' + list + space + '}';
            return '"' + operator + '"' + space + ':' + (operator.equals("$not") ? list : '[' + list + ']');
        }

        private Node pushDown(boolean isNegated)
        {
            if (isOperator())
                return new Node(isNegated ? negated(operator) : operator, path, operand);
            if ("$not".equals(operator))
                return members.get(0).pushDown(!isNegated);

            Node result = new Node("$or".equals(operator) == isNegated ? "$and" : "$or", null, null);
            for (Node member : members)
            {
                Node pushed = member.pushDown(isNegated);
                // the operators on a path are members of the filter object
                if (member.path != null && !member.isOperator())
                    result.members.addAll(pushed.members);
                else
                    result.members.add(pushed);
            }
            return result;
        }

        private static String negated(String operator)
        {
            switch (operator)
            {
                case "$eq":
                    return "$ne";
                case "$ne":
                    return "$eq";
                case "$in":
                    return "$nin";
                case "$nin":
                    return "$in";
                default:
                    return "not " + operator;
            }
        }

        /**
         * @return an operator, a group or a constant
         */
        private Node simplify()
        {
            if (isOperator())
            {
                boolean isNegated = operator.startsWith("not ");
                if (path.equals("_id") && operator.endsWith("$exists"))
                    return constant(operand.equals("true") != isNegated);
                if (operand.equals("[]") && (operator.equals("$in") || operator.equals("$nin")))
                    return constant(operator.equals("$nin"));
                return this;
            }

            String neutral = operator.equals("$and") ? EVERYTHING : NOTHING;
            Node result = new Node(operator, null, null);
            Node absorbing = null;
            for (Node member : members)
            {
                Node simplified = member.simplify();
                if (simplified.operator != null)
                    result.members.add(simplified);
                else if (!simplified.operand.equals(neutral))
                    absorbing = simplified;
            }
            if (absorbing != null)
                return absorbing;
            if (result.members.isEmpty())
                return constant(neutral.equals(EVERYTHING));
            return result.members.size() == 1 ? result.members.get(0) : result;
        }

        private static Node constant(boolean isEverything)
        {
            return new Node(null, null, isEverything ? EVERYTHING : NOTHING);
        }

        private String normalized()
        {
            if (operator == null)
                return operand;
            if (path == null)
            {
                List<String> texts = new ArrayList<>();
                for (Node member : members)
                    texts.add(member.normalized());
                return "{\"" + operator + "\":[" + String.join(",", texts) + "]}";
            }
            if (operator.equals("not $exists"))
                return new Node("$exists", path, Boolean.toString(operand.equals("false"))).normalized();
            if (operator.startsWith("not "))
                return "{\"$not\":" + new Node(operator.substring(4), path, operand).normalized() + '}';
            return '{' + FilterPrinter.string(path) + ":{\"" + operator + "\":" + operand + "}}";
        }
    }
}
