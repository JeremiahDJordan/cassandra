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

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.text.TextQuery;

/**
 * The order of a sorted query by paths, the score of a text search or the similarity to a vector.
 * For paths or a text search, ties are broken by the token and the primary key.
 */
public final class SortOrder
{
    public static final int MAX_CANDIDATES = 1000;

    public static final int MAX_FIELDS = 8;

    public enum Missing { FIRST, LAST }

    public static final class Field
    {
        public final String path;
        public final boolean isDescending;
        @Nullable
        public final String keyColumn;
        @Nullable
        public final Missing missing;
        private final byte[] missingKey;

        Field(String path, boolean isDescending)
        {
            this(path, isDescending, null, null);
        }

        Field(String path, boolean isDescending, @Nullable String keyColumn, @Nullable Missing missing)
        {
            this.keyColumn = keyColumn;
            this.path = path;
            this.isDescending = isDescending;
            this.missing = missing;
            missingKey = missing == null ? null : new byte[]{ (missing == Missing.FIRST) == isDescending ? Encodings.SORT_MISSING_LAST : Encodings.SORT_MISSING };
        }

        /** With a missing option, only non-null scalars have their own place. */
        public byte[] value(byte[] value)
        {
            return missingKey != null && (value[0] == Encodings.SORT_MISSING || Encodings.hasNoOrder(value[0])) ? missingKey : value;
        }
    }

    private final List<Field> fields;
    @Nullable
    private final TextQuery search;
    /** Of the search, empty for another order. */
    private final Set<String> searchPaths;
    @Nullable
    private final float[] vector;
    private final int candidates;

    /**
     * @param path in the form of {@link EscapedPaths}
     */
    public SortOrder(String path, boolean isDescending)
    {
        this(List.of(new Field(path, isDescending)));
    }

    SortOrder(List<Field> fields)
    {
        this(List.copyOf(fields), null, Set.of(), null, 0);
    }

    /**
     * The order by the score of a search.
     */
    SortOrder(TextQuery search, Set<String> paths)
    {
        this(List.of(), search, paths, null, 0);
    }

    /**
     * The order by the similarity to a vector.
     *
     * @param candidates see {@link #candidates}
     */
    SortOrder(float[] vector, int candidates)
    {
        this(List.of(), null, Set.of(), vector, candidates);
    }

    private SortOrder(List<Field> fields, @Nullable TextQuery search, Set<String> searchPaths, @Nullable float[] vector, int candidates)
    {
        this.searchPaths = searchPaths;
        this.fields = fields;
        this.search = search;
        this.vector = vector;
        this.candidates = candidates;
    }

    /**
     * @return whether the order is that of a path, and not of a score
     */
    public boolean isByPath()
    {
        return !fields.isEmpty();
    }

    /**
     * @return the search whose score is the order, or {@code null} for another order
     */
    @Nullable
    public TextQuery search()
    {
        return search;
    }

    /**
     * @return the vector whose similarity is the order, or {@code null} for another order. Must not be changed
     */
    @Nullable
    public float[] vector()
    {
        return vector;
    }

    /**
     * The rerank_k option of the ANN search.
     *
     * @return 0 if the query leaves it to the node
     */
    public int candidates()
    {
        return candidates;
    }

    /**
     * @return the path in the form of {@link EscapedPaths}
     */
    public String path()
    {
        if (fields.isEmpty())
            throw new IllegalStateException("A search has no path to sort by");
        return fields.get(0).path;
    }

    /**
     * @return whether to compare the sort keys in descending order. Scores and keys with several fields or key columns compare in ascending order
     */
    public boolean isDescending()
    {
        return !fields.isEmpty() && !isCompound() && fields.get(0).isDescending;
    }

    public boolean isCompound()
    {
        return fields.size() > 1 || !fields.isEmpty() && (fields.get(0).keyColumn != null || fields.get(0).missing != null);
    }

    /**
     * @return the paths and the directions, without the words or the vector, which are user data
     */
    @Override
    public String toString()
    {
        if (search != null)
            return "score of " + EscapedPaths.quote(String.join(",", searchPaths));
        if (vector != null)
            return "similarity to a vector";
        StringBuilder order = new StringBuilder();
        for (Field field : fields)
        {
            order.append(order.length() == 0 ? "" : ", ").append(field.keyColumn == null ? EscapedPaths.quote(field.path) : field.keyColumn);
            if (field.isDescending)
                order.append(" DESC");
            if (field.missing != null)
                order.append(" NULLS ").append(field.missing);
        }
        return order.toString();
    }

    public SortOrder onlyFirst()
    {
        return new SortOrder(fields.subList(0, 1));
    }

    public SortOrder afterFirst()
    {
        return new SortOrder(fields.subList(1, fields.size()));
    }

    public List<Field> fields()
    {
        return fields;
    }

    /**
     * Ends each value with two zero bytes, escaping a zero in the value with a one. Complementing the end too
     * puts a longer string before its prefix in descending order.
     */
    public byte[] join(byte[][] values)
    {
        int length = 2 * values.length;
        for (byte[] value : values)
        {
            length += value.length;
            for (byte b : value)
                if (b == 0)
                    length++;
        }
        byte[] key = new byte[length];
        int at = 0;
        for (int i = 0; i < values.length; i++)
        {
            byte mask = (byte) (fields.get(i).isDescending ? -1 : 0);
            for (byte b : values[i])
            {
                key[at++] = (byte) (b ^ mask);
                if (b == 0)
                    key[at++] = (byte) (1 ^ mask);
            }
            key[at++] = mask;
            key[at++] = mask;
        }
        return key;
    }

    /** The values of a place in a sort by several paths. */
    public byte[][] split(byte[] key)
    {
        byte[][] values = new byte[fields.size()][];
        byte[] value = new byte[key.length];
        int at = 0;
        for (int i = 0; i < values.length; i++)
        {
            byte mask = (byte) (fields.get(i).isDescending ? -1 : 0);
            int size = 0;
            while (true)
            {
                if (at == key.length)
                    throw new IllegalArgumentException("Missing end of sort field");
                byte b = (byte) (key[at++] ^ mask);
                if (b == 0)
                {
                    if (at == key.length)
                        throw new IllegalArgumentException("Missing end of sort field");
                    byte next = (byte) (key[at++] ^ mask);
                    if (next == 0)
                        break;
                    if (next != 1)
                        throw new IllegalArgumentException("Invalid escape in sort field");
                }
                value[size++] = b;
            }
            if (size == 0)
                throw new IllegalArgumentException("Empty sort field");
            values[i] = Arrays.copyOf(value, size);
        }
        if (at != key.length)
            throw new IllegalArgumentException("Too many sort fields");
        return values;
    }
}
