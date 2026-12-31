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

import javax.annotation.Nullable;

import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.ValuePath;
import org.apache.cassandra.index.json.pattern.StringPattern;

/**
 * Checks the operands of {@code $like}, {@code $fuzzy} and {@code $regexp}.
 */
final class PatternOperands
{
    private static final int MAX_PREFIX_LENGTH = 20;
    private static final int DEFAULT_PREFIX_LENGTH = 1;
    /** Whether a short word has as many edits as a long one, of which at least one character stays. */
    static final String EXACT_EDITS = "exactEdits";
    static final String MAX_EDITS = "maxEdits";
    /** A text that is compared as FUZZY of CQL does. */
    static final String NEAR = "near";

    private PatternOperands()
    {
    }

    /**
     * @param position of the operand in the expression
     * @param escape the operand of {@code $escape}, or {@code null} when there is none
     */
    static StringPattern like(JsonValue operand, ValuePath position, @Nullable JsonValue escape) throws InvalidExpressionException
    {
        String pattern = text(operand, position);
        if (escape != null && escape.kind() != Kind.STRING)
            throw InvalidExpressionException.at(position, "The escape is not a string");
        try
        {
            return StringPattern.like(pattern, escape == null ? null : ((TextValue) escape).text());
        }
        catch (IllegalArgumentException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
    }

    /**
     * @param position of the operand in the expression
     */
    static StringPattern regexp(JsonValue operand, ValuePath position) throws InvalidExpressionException
    {
        String expression = text(operand, position);
        try
        {
            return StringPattern.regex(expression);
        }
        catch (IllegalArgumentException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
    }

    /**
     * @param position of the operand in the expression
     */
    static StringPattern fuzzy(JsonValue operand, ValuePath position) throws InvalidExpressionException
    {
        if (operand.kind() != Kind.OBJECT)
            return fuzzy(operand, position, StringPattern.MAX_EDITS, DEFAULT_PREFIX_LENGTH, false);

        JsonValue value = null;
        long maxEdits = StringPattern.MAX_EDITS;
        long prefixLength = DEFAULT_PREFIX_LENGTH;
        boolean isExact = false;
        ObjectValue options = (ObjectValue) operand;
        if (options.get(NEAR) != null)
        {
            String text = text(options.get(NEAR), position.member(NEAR));
            try
            {
                return StringPattern.near(Operator.FUZZY, text, maxEditsOfNear(options, position), "");
            }
            catch (IllegalArgumentException e)
            {
                throw InvalidExpressionException.at(position, e.getMessage());
            }
        }
        for (int i = 0; i < options.size(); i++)
        {
            ValuePath optionPosition = position.member(options.name(i));
            switch (options.name(i))
            {
                case "value":
                    value = options.value(i);
                    break;
                case MAX_EDITS:
                    maxEdits = integer(options.value(i), 1, StringPattern.MAX_EDITS, optionPosition);
                    break;
                case "prefixLength":
                    prefixLength = integer(options.value(i), 0, MAX_PREFIX_LENGTH, optionPosition);
                    break;
                case EXACT_EDITS:
                    isExact = bool(options.value(i), optionPosition);
                    break;
                default:
                    throw InvalidExpressionException.at(optionPosition, "Unknown option");
            }
        }
        if (value == null)
            throw InvalidExpressionException.at(position, "No value");
        return fuzzy(value, position.member("value"), (int) maxEdits, (int) prefixLength, isExact);
    }

    /**
     * @param options with {@link #NEAR}, which only the number of edits can be beside
     */
    static int maxEditsOfNear(ObjectValue options, ValuePath position) throws InvalidExpressionException
    {
        for (int i = 0; i < options.size(); i++)
        {
            if (!options.name(i).equals(NEAR) && !options.name(i).equals(MAX_EDITS))
                throw InvalidExpressionException.at(position.member(options.name(i)), "Not beside " + NEAR);
        }
        JsonValue maxEdits = options.get(MAX_EDITS);
        return maxEdits == null ? StringPattern.MAX_EDITS : (int) integer(maxEdits, 0, StringPattern.MAX_EDITS, position.member(MAX_EDITS));
    }

    private static StringPattern fuzzy(JsonValue value, ValuePath position, int maxEdits, int prefixLength, boolean isExact) throws InvalidExpressionException
    {
        String text = text(value, position);
        try
        {
            return StringPattern.fuzzy(text, maxEdits, prefixLength, isExact, false, "");
        }
        catch (IllegalArgumentException e)
        {
            throw InvalidExpressionException.at(position, e.getMessage());
        }
    }

    private static String text(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        if (value.kind() != Kind.STRING)
            throw InvalidExpressionException.at(position, "Not a string");
        return ((TextValue) value).text();
    }

    static boolean bool(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        if (value.kind() != Kind.BOOLEAN)
            throw InvalidExpressionException.at(position, "Not a boolean");
        return ((BooleanValue) value).value();
    }

    private static long integer(JsonValue value, long min, long max, ValuePath position) throws InvalidExpressionException
    {
        Number number = value.kind() == Kind.NUMBER ? ((NumberValue) value).canonical() : null;
        if (!(number instanceof Long) || (Long) number < min || (Long) number > max)
            throw InvalidExpressionException.at(position, "Not an integer from " + min + " to " + max);
        return (Long) number;
    }
}
