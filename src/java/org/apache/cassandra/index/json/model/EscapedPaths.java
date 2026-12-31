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

package org.apache.cassandra.index.json.model;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * The text form of a path: its segments, joined by dots. In a segment a dot is written {@code &.} and an ampersand
 * {@code &&}. The empty path is the root.
 */
public final class EscapedPaths
{
    private static final char SEPARATOR = '.';
    private static final char ESCAPE = '&';
    private static final int MAX_QUOTED = 200;
    private static final String MAX_POSITION = String.valueOf(Integer.MAX_VALUE);
    /** Begins a segment that is only a position in an array, or any. A document has no lone surrogates, so it is in no name. */
    private static final char POSITION = '\uDC00';
    /** Begins a segment of digits that is only the name of a member. */
    private static final char NAME = '\uDC01';
    private static final char ESCAPED_NAME = '=';
    private static final Pattern MARKED = Pattern.compile("\\.&(=)?(\\*|\\d+)(?=\\.|$)");
    /** Any position in an array. */
    public static final String ANY = POSITION + "*";
    /** After the step to a value that is an object or an array: the object itself, or each object in the array. */
    public static final String EACH = POSITION + "+";

    private EscapedPaths()
    {
    }

    /**
     * @return the segment for a position in an array, which no member of an object has
     */
    public static String position(int position)
    {
        return POSITION + Integer.toString(position);
    }

    /**
     * @return the segment for a member of an object, which no position in an array has
     */
    public static String member(String name)
    {
        return arrayPosition(name) < 0 ? name : NAME + name;
    }

    /**
     * @return the name of the member that the segment addresses, or {@code null} if it is only a position
     */
    @Nullable
    public static String memberName(String segment)
    {
        if (segment.isEmpty() || segment.charAt(0) != POSITION && segment.charAt(0) != NAME)
            return segment;
        return segment.charAt(0) == NAME ? segment.substring(1) : null;
    }

    /**
     * @return the path without its {@link #ANY any} and other marked positions in arrays, and with names of digits as others
     */
    public static String withoutPositions(String path)
    {
        if (path.indexOf(ESCAPE) < 0)
            return path;
        List<String> names = new ArrayList<>();
        for (String segment : split(path))
        {
            String name = memberName(segment);
            if (name != null)
                names.add(name);
        }
        return join(names);
    }

    /**
     * @return the path with {@link #ANY any} in the place of each marked position in an array
     */
    public static String withAnyPositions(String path)
    {
        if (path.indexOf(ESCAPE) < 0)
            return path;
        List<String> segments = split(path);
        segments.replaceAll(segment -> memberName(segment) == null ? ANY : segment);
        return join(segments);
    }

    /**
     * @return whether the segment addresses the members of objects and also the positions in arrays, as one of digits does without a mark
     */
    public static boolean isEither(String segment)
    {
        return arrayPosition(segment) >= 0 && memberName(segment) != null;
    }

    public static String escape(String segment)
    {
        if (!segment.isEmpty() && segment.charAt(0) == POSITION)
            return ESCAPE + segment.substring(1);
        if (!segment.isEmpty() && segment.charAt(0) == NAME)
            return "" + ESCAPE + ESCAPED_NAME + segment.substring(1);
        if (segment.indexOf(SEPARATOR) < 0 && segment.indexOf(ESCAPE) < 0)
            return segment;

        StringBuilder escaped = new StringBuilder(segment.length() + 8);
        for (int i = 0; i < segment.length(); i++)
        {
            char c = segment.charAt(i);
            if (c == SEPARATOR || c == ESCAPE)
                escaped.append(ESCAPE);
            escaped.append(c);
        }
        return escaped.toString();
    }

    public static String join(List<String> segments)
    {
        StringBuilder path = new StringBuilder();
        for (int i = 0; i < segments.size(); i++)
        {
            if (i > 0)
                path.append(SEPARATOR);
            path.append(escape(segments.get(i)));
        }
        return path.toString();
    }

    /**
     * @return the segments without escapes, none for the root
     * @throws IllegalArgumentException if an ampersand is not followed by a dot or another ampersand, and doesn't begin a position or a name of digits
     */
    public static List<String> split(String path)
    {
        if (path.isEmpty())
            return Collections.emptyList();

        List<String> segments = new ArrayList<>();
        StringBuilder segment = new StringBuilder();
        for (int i = 0; i < path.length(); i++)
        {
            char c = path.charAt(i);
            if (c == SEPARATOR)
            {
                segments.add(segment.toString());
                segment.setLength(0);
                continue;
            }
            if (c == ESCAPE)
            {
                String marked = segment.length() > 0 ? null : marked(path, i + 1);
                if (marked != null)
                {
                    segment.append(marked);
                    i += marked.length() - (marked.charAt(0) == NAME ? 0 : 1);
                    continue;
                }
                i++;
                if (i == path.length() || (path.charAt(i) != SEPARATOR && path.charAt(i) != ESCAPE))
                    throw new IllegalArgumentException("An ampersand must be followed by a dot, an ampersand, a position in an array or = and the digits of a name: " +
                                                       quote(path));
                c = path.charAt(i);
            }
            segment.append(c);
        }
        segments.add(segment.toString());
        return segments;
    }

    /**
     * @return the segment that begins after an ampersand with a position or a name of digits, or {@code null} if none does
     */
    @Nullable
    private static String marked(String path, int from)
    {
        int end = path.indexOf(SEPARATOR, from);
        String text = path.substring(from, end < 0 ? path.length() : end);
        if (text.equals("*"))
            return ANY;
        if (text.equals("+"))
            return EACH;
        boolean isName = !text.isEmpty() && text.charAt(0) == ESCAPED_NAME;
        String digits = isName ? text.substring(1) : text;
        return arrayPosition(digits) < 0 ? null : (isName ? NAME : POSITION) + digits;
    }

    /**
     * @return the path for a message: between quotes, only its beginning when it is long, and with the characters that
     * control the output written as {@code \\uXXXX}
     */
    public static String quote(String path)
    {
        if (path.indexOf(ESCAPE) >= 0)
            path = MARKED.matcher(path.replace(".&+", "")).replaceAll(marked -> marked.group(1) == null ? '[' + marked.group(2) + ']' : "['" + marked.group(2) + "']");
        int length = path.length();
        if (length > MAX_QUOTED)
            length = Character.isHighSurrogate(path.charAt(MAX_QUOTED - 1)) ? MAX_QUOTED - 1 : MAX_QUOTED;

        StringBuilder quoted = new StringBuilder(length + 8).append('\'');
        for (int i = 0; i < length; i++)
        {
            char c = path.charAt(i);
            if (controlsOutput(c))
                quoted.append(String.format("\\u%04x", (int) c));
            else
                quoted.append(c);
        }
        return quoted.append(length < path.length() ? "...'" : "'").toString();
    }

    private static boolean controlsOutput(char c)
    {
        switch (Character.getType(c))
        {
            case Character.CONTROL:
            case Character.FORMAT: // the bidirectional controls are among them
            case Character.LINE_SEPARATOR:
            case Character.PARAGRAPH_SEPARATOR:
                return true;
            default:
                return false;
        }
    }

    /**
     * @return whether the segment is one or more ASCII digits: a path that has one is never dedicated
     */
    public static boolean isAllDigits(String segment)
    {
        for (int i = 0; i < segment.length(); i++)
        {
            char c = segment.charAt(i);
            if (c < '0' || c > '9')
                return false;
        }
        return !segment.isEmpty();
    }

    /**
     * @return the array position that the segment addresses, or -1 when it is not the canonical decimal form of one
     */
    public static int arrayPosition(String segment)
    {
        if (!segment.isEmpty() && segment.charAt(0) == POSITION)
            segment = segment.substring(1);
        if (!isAllDigits(segment) || (segment.length() > 1 && segment.charAt(0) == '0'))
            return -1;
        if (segment.length() > MAX_POSITION.length()
            || (segment.length() == MAX_POSITION.length() && segment.compareTo(MAX_POSITION) > 0))
            return -1;
        return Integer.parseInt(segment);
    }
}
