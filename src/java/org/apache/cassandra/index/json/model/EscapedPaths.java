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

    private EscapedPaths()
    {
    }

    public static String escape(String segment)
    {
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
     * @throws IllegalArgumentException if an ampersand is not followed by a dot or another ampersand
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
                i++;
                if (i == path.length() || (path.charAt(i) != SEPARATOR && path.charAt(i) != ESCAPE))
                    throw new IllegalArgumentException("An ampersand must be followed by a dot or an ampersand: " +
                                                       quote(path));
                c = path.charAt(i);
            }
            segment.append(c);
        }
        segments.add(segment.toString());
        return segments;
    }

    /**
     * @return the path for a message: between quotes, only its beginning when it is long, and with the characters that
     * control the output written as {@code \\uXXXX}
     */
    public static String quote(String path)
    {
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
        if (!isAllDigits(segment) || (segment.length() > 1 && segment.charAt(0) == '0'))
            return -1;
        if (segment.length() > MAX_POSITION.length()
            || (segment.length() == MAX_POSITION.length() && segment.compareTo(MAX_POSITION) > 0))
            return -1;
        return Integer.parseInt(segment);
    }
}
