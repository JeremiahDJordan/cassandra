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
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.marshal.AbstractGeometricType;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DateRangeType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.marshal.VectorType;

/**
 * Reads the CQL constant of a type that has no other form in JSON: a blob, as {@code 0xcafe}; a value in brackets, as
 * {@code (1, 'a')}; a value of a geometric or date range type, as {@code 'POINT(1 1)'} with its quotes.
 * <p>
 * The parser of CQL gives the value, but it reads more than constants, and stops after the first term. So the text is
 * first checked, along the type: it must be one constant, up to its end, and give the same value on every node.
 */
final class CqlConstants
{
    /** Limits how deeply the check and the parser of CQL recurse. */
    static final int MAX_NESTING = 32;

    private static final Pattern BLOB = Pattern.compile("0[xX][0-9a-fA-F]*");
    /** The other forms that CQL accepts depend on the clock, the time zone or the locale of the node. */
    private static final Pattern TIMESTAMP =
        Pattern.compile("-?[0-9]+|" +
                        "[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}(:[0-9]{2}(\\.[0-9]{1,9})?)?" +
                        " ?(Z|[+-][0-9]{2}(:?[0-9]{2})?)");

    private final String text;
    private int position;

    private CqlConstants(String text)
    {
        this.text = text;
    }

    /**
     * @return the serialized value
     * @throws RuntimeException if the text is not a constant of this type
     */
    static ByteBuffer parse(AbstractType<?> type, String text)
    {
        if (!isConstant(type, text))
            throw new IllegalArgumentException("Not a constant");
        return type.asCQL3Type().fromCQLLiteral(text);
    }

    /**
     * @return {@code false} for calls of functions, casts, arithmetic, bind markers, {@code null} and comments, for
     * strings that a node can read in another way than others, and for some texts that are not valid CQL; {@code true}
     * for others that are not, which the parser refuses
     */
    @VisibleForTesting
    static boolean isConstant(AbstractType<?> type, String text)
    {
        CqlConstants constant = new CqlConstants(text);
        if (!constant.isValue(type, 0))
            return false;
        constant.skipSpaces();
        return constant.position == text.length();
    }

    /**
     * Reads one value, if it is one.
     */
    private boolean isValue(AbstractType<?> type, int nesting)
    {
        skipSpaces();
        if (position == text.length())
            return false;

        char first = text.charAt(position);
        if (first == '\'')
        {
            String string = quoted();
            return string != null && isSameOnEveryNode(type, string);
        }
        if (first != '(' && first != '[' && first != '{')
            return isWordOf(type, word(), nesting);

        if (nesting == MAX_NESTING)
            return false;
        position++;
        switch (first)
        {
            case '(':
                return isTuple(type, nesting + 1);
            case '[':
                return isList(type, nesting + 1);
            default:
                return isInBraces(type, nesting + 1);
        }
    }

    /**
     * A tuple, or the fields of a user-defined type in their order. For any other type, the value itself.
     */
    private boolean isTuple(AbstractType<?> type, int nesting)
    {
        List<AbstractType<?>> components = type instanceof TupleType ? type.subTypes() : List.of(type);
        int i = 0;
        do
        {
            if (i == components.size() || !isValue(components.get(i++), nesting))
                return false;
        }
        while (skip(','));
        return skip(')');
    }

    private boolean isList(AbstractType<?> type, int nesting)
    {
        if (!(type instanceof ListType) && !(type instanceof VectorType))
            return false;
        if (skip(']'))
            return true;
        do
        {
            if (!isValue(type.subTypes().get(0), nesting))
                return false;
        }
        while (skip(','));
        return skip(']');
    }

    /**
     * A set, a map, or a user-defined type.
     */
    private boolean isInBraces(AbstractType<?> type, int nesting)
    {
        boolean isMap = type instanceof MapType;
        if (!isMap && !(type instanceof SetType) && !(type instanceof UserType))
            return false;
        if (skip('}'))
            return true;
        do
        {
            AbstractType<?> valueType = type.subTypes().get(isMap ? 1 : 0);
            if (type instanceof UserType)
                valueType = fieldType((UserType) type);
            else if (isMap && !isValue(type.subTypes().get(0), nesting))
                return false;
            if (valueType == null || (!(type instanceof SetType) && !skip(':')) || !isValue(valueType, nesting))
                return false;
        }
        while (skip(','));
        return skip('}');
    }

    /**
     * Reads the name of a field.
     *
     * @return {@code null} if there is no such field
     */
    @Nullable
    private AbstractType<?> fieldType(UserType type)
    {
        skipSpaces();
        boolean isQuoted = position < text.length() && text.charAt(position) == '"';
        String name = isQuoted ? quoted() : word().toLowerCase(Locale.US);
        for (int i = 0; i < type.size(); i++)
        {
            if (type.fieldNames().get(i).toString().equals(name))
                return type.fieldType(i);
        }
        return null;
    }

    /**
     * Outside brackets only a blob is accepted, as a word of another kind could be followed by one that ends the term.
     * Types that are not native only accept blobs here, not arbitrary words.
     */
    private static boolean isWordOf(AbstractType<?> type, String word, int nesting)
    {
        if (nesting == 0 || !isNative(type))
            return BLOB.matcher(word).matches();
        return !word.isEmpty() && !word.equalsIgnoreCase("null");
    }

    private static boolean isNative(AbstractType<?> type)
    {
        // CQL writes the class of the others in quotes
        return type.subTypes().isEmpty() && !type.asCQL3Type().toString().startsWith("'");
    }

    private static boolean isSameOnEveryNode(AbstractType<?> type, String string)
    {
        if (!isNative(type))
            return type instanceof AbstractGeometricType || type instanceof DateRangeType;
        switch (type.asCQL3Type().toString())
        {
            case "ascii":
            case "text":
            case "date":
            case "time":
                return true;
            case "timestamp":
                return TIMESTAMP.matcher(string).matches();
            case "inet":
                return Addresses.parse(string) != null;
            // no other type has quotes in CQL
            default:
                return false;
        }
    }

    private void skipSpaces()
    {
        while (position < text.length() && " \t\n\r".indexOf(text.charAt(position)) >= 0)
            position++;
    }

    /**
     * Skips the character if it is the next one, after spaces.
     */
    private boolean skip(char expected)
    {
        skipSpaces();
        if (position == text.length() || text.charAt(position) != expected)
            return false;
        position++;
        return true;
    }

    /**
     * @return the text between the quote at the position and the next one that is not doubled, or {@code null} if there
     * is none
     */
    @Nullable
    private String quoted()
    {
        char quote = text.charAt(position++);
        StringBuilder string = new StringBuilder();
        while (true)
        {
            int end = text.indexOf(quote, position);
            if (end < 0)
                return null;
            string.append(text, position, end);
            position = end + 1;
            if (position == text.length() || text.charAt(position) != quote)
                return string.toString();
            string.append(quote);
            position++;
        }
    }

    /**
     * @return the characters up to the first that is not in a word, maybe none
     */
    private String word()
    {
        int start = position;
        while (position < text.length() && isInWord(position))
            position++;
        return text.substring(start, position);
    }

    /**
     * @return whether the character can be in a number, a UUID, a keyword or the name of a field. The sign plus is only
     * in an exponent, and two signs minus start a comment
     */
    private boolean isInWord(int index)
    {
        char c = text.charAt(index);
        if (c == '+' || c == '-')
        {
            char previous = index == 0 ? ' ' : text.charAt(index - 1);
            return c == '+' ? previous == 'e' || previous == 'E' : previous != '-';
        }
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == '.';
    }
}
