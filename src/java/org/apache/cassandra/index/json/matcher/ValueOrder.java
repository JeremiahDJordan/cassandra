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

import java.util.Arrays;
import java.util.UUID;

import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.BooleanValue;
import org.apache.cassandra.index.json.model.JsonValue.ContainerValue;
import org.apache.cassandra.index.json.model.JsonValue.DateValue;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.JsonValue.UuidValue;
import org.apache.cassandra.index.json.model.Numbers;

/**
 * A total order of the values of documents and of literals. Two values are equal when their hashes in the index are:
 * members have an order, an {@code $objectId} is the string of its text, and an unrepresentable
 * number is equal to one with the same text only, so never to a literal.
 * <p>
 * Within strings, numbers, UUIDs, booleans and dates it is the order of the ranges. That of arrays and objects, by size first,
 * has no meaning for a query: it serves to search a value in a list.
 */
final class ValueOrder
{
    private static final int INITIAL_NESTING = 8;

    private ValueOrder()
    {
    }

    /**
     * Stops at the first difference. Not recursive: see {@link JsonValue}.
     */
    static int compare(JsonValue left, JsonValue right)
    {
        int order = compareAlone(left, right);
        if (order != 0 || !left.isContainer())
            return order;
        return compareContents((ContainerValue) left, (ContainerValue) right);
    }

    /**
     * @param left of the same kind and size as the other one
     */
    private static int compareContents(ContainerValue left, ContainerValue right)
    {
        // the containers around the current pair, with the position after the pair in each; most values need none
        ContainerValue[] outerLeft = null;
        ContainerValue[] outerRight = null;
        int[] outerNext = null;
        int depth = 0;
        int position = 0;
        while (true)
        {
            if (position == left.size())
            {
                if (depth == 0)
                    return 0;
                depth--;
                left = outerLeft[depth];
                right = outerRight[depth];
                position = outerNext[depth];
                continue;
            }

            if (left.kind() == JsonValue.Kind.OBJECT)
            {
                int order = compareStrings(((ObjectValue) left).name(position), ((ObjectValue) right).name(position));
                if (order != 0)
                    return order;
            }
            JsonValue leftValue = left.value(position);
            JsonValue rightValue = right.value(position);
            position++;
            int order = compareAlone(leftValue, rightValue);
            if (order != 0)
                return order;
            if (leftValue.size() == 0)
                continue;

            if (outerNext == null)
            {
                outerLeft = new ContainerValue[INITIAL_NESTING];
                outerRight = new ContainerValue[INITIAL_NESTING];
                outerNext = new int[INITIAL_NESTING];
            }
            else if (depth == outerNext.length)
            {
                outerLeft = Arrays.copyOf(outerLeft, 2 * depth);
                outerRight = Arrays.copyOf(outerRight, 2 * depth);
                outerNext = Arrays.copyOf(outerNext, 2 * depth);
            }
            outerLeft[depth] = left;
            outerRight[depth] = right;
            outerNext[depth] = position;
            depth++;
            left = (ContainerValue) leftValue;
            right = (ContainerValue) rightValue;
            position = 0;
        }
    }

    /**
     * Compares two scalars, or the kinds and the sizes of two containers.
     */
    private static int compareAlone(JsonValue left, JsonValue right)
    {
        int type = type(left);
        int order = Integer.compare(type, type(right));
        if (order != 0)
            return order;

        switch (left.kind())
        {
            case NULL:
                return 0;
            case BOOLEAN:
                return Boolean.compare(((BooleanValue) left).value(), ((BooleanValue) right).value());
            case NUMBER:
                return compareNumbers((NumberValue) left, (NumberValue) right);
            case DATE:
                return Long.compare(((DateValue) left).millis(), ((DateValue) right).millis());
            case UUID:
                return compareUuids(((UuidValue) left).uuid(), ((UuidValue) right).uuid());
            case STRING:
            case OBJECT_ID:
            case BINARY:
                return compareStrings(((TextValue) left).text(), ((TextValue) right).text());
            case ARRAY:
            case OBJECT:
                return Integer.compare(left.size(), right.size());
            default:
                throw new IllegalArgumentException("Unknown kind " + left.kind());
        }
    }

    /**
     * @return whether the values are both strings, both numbers, and so on
     */
    static boolean haveSameType(JsonValue left, JsonValue right)
    {
        return type(left) == type(right);
    }

    private static int type(JsonValue value)
    {
        JsonValue.Kind kind = value.kind();
        if (kind == JsonValue.Kind.OBJECT_ID)
            kind = JsonValue.Kind.STRING;
        return kind.ordinal();
    }

    /**
     * An unrepresentable number is after all the others.
     */
    private static int compareNumbers(NumberValue left, NumberValue right)
    {
        Number leftNumber = left.canonical();
        Number rightNumber = right.canonical();
        if (leftNumber != null && rightNumber != null)
            return Numbers.compare(leftNumber, rightNumber);
        if (leftNumber == null && rightNumber == null)
            return left.text().compareTo(right.text());
        return leftNumber == null ? 1 : -1;
    }

    /**
     * Compares the bytes of two UUIDs, which have the order of their texts. That of {@link UUID#compareTo} is another one.
     */
    private static int compareUuids(UUID left, UUID right)
    {
        int order = Long.compareUnsigned(left.getMostSignificantBits(), right.getMostSignificantBits());
        return order != 0 ? order : Long.compareUnsigned(left.getLeastSignificantBits(), right.getLeastSignificantBits());
    }

    /**
     * Compares two well-formed strings by their UTF-8 bytes.
     */
    private static int compareStrings(String left, String right)
    {
        int length = Math.min(left.length(), right.length());
        for (int i = 0; i < length; i++)
        {
            char leftChar = left.charAt(i);
            char rightChar = right.charAt(i);
            if (leftChar != rightChar)
            {
                // the characters written with a surrogate pair are after all those of one char
                boolean leftIsPair = Character.isSurrogate(leftChar);
                boolean rightIsPair = Character.isSurrogate(rightChar);
                return leftIsPair == rightIsPair ? leftChar - rightChar : leftIsPair ? 1 : -1;
            }
        }
        return left.length() - right.length();
    }
}
