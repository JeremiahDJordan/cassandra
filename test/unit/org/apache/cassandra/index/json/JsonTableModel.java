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

package org.apache.cassandra.index.json;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.model.DocumentLimits;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.Encodings;
import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.query.IdConditions;
import org.apache.cassandra.index.json.query.IdType;
import org.apache.cassandra.index.json.query.InvalidExpressionException;
import org.apache.cassandra.index.json.query.QueryExpression;
import org.apache.cassandra.index.json.query.QueryExpressionParser;
import org.apache.cassandra.index.json.query.SortOrder;
import org.apache.cassandra.index.json.text.Texts;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * A table with a JSON index, without the index: the rows that the writes given to it leave, and what a query on them
 * returns. The writes can be given in any order, each with a timestamp of its own.
 */
public final class JsonTableModel
{
    public static final String COLUMNS = "(id text PRIMARY KEY, doc text, note text)";

    /** The bytes of a string that a sort compares. */
    private static final int SORT_KEY_BYTES = 256;
    private static final int MAX_NUMBER_LENGTH = DocumentLimits.write().maxNumberLength;

    public static final class Row
    {
        public final String id;
        @Nullable
        public final String doc;
        @Nullable
        public final String note;

        public Row(String id, @Nullable String doc, @Nullable String note)
        {
            this.id = id;
            this.doc = doc;
            this.note = note;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof Row
                   && id.equals(((Row) other).id)
                   && Objects.equals(doc, ((Row) other).doc)
                   && Objects.equals(note, ((Row) other).note);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(id, doc, note);
        }

        @Override
        public String toString()
        {
            return '(' + id + ", " + doc + ", " + note + ')';
        }
    }

    /**
     * A write as a statement and its values, {@code %s} standing for the table.
     */
    public static final class Write
    {
        public final String id;
        public final String cql;
        public final Object[] values;
        private final long timestamp;
        private final boolean isDeletion;
        private final boolean setsDoc;
        private final boolean setsNote;
        @Nullable
        private final String doc;
        @Nullable
        private final String note;

        private Write(String id, long timestamp, boolean isDeletion, boolean setsDoc, @Nullable String doc,
                      boolean setsNote, @Nullable String note, String cql, Object... values)
        {
            this.id = id;
            this.timestamp = timestamp;
            this.isDeletion = isDeletion;
            this.setsDoc = setsDoc;
            this.doc = doc;
            this.setsNote = setsNote;
            this.note = note;
            this.cql = cql;
            this.values = values;
        }

        public static Write insert(String id, @Nullable String doc, @Nullable String note, long timestamp)
        {
            return new Write(id, timestamp, false, true, doc, true, note,
                             "INSERT INTO %s (id, doc, note) VALUES (?, ?, ?) USING TIMESTAMP " + timestamp, id, doc, note);
        }

        public static Write updateDoc(String id, String doc, long timestamp)
        {
            return new Write(id, timestamp, false, true, doc, false, null,
                             "UPDATE %s USING TIMESTAMP " + timestamp + " SET doc = ? WHERE id = ?", doc, id);
        }

        /** The model has the row as it is once the document has expired. */
        public static Write expiringDoc(String id, String doc, long timestamp, int ttl)
        {
            return new Write(id, timestamp, false, true, null, false, null,
                             "UPDATE %s USING TTL " + ttl + " AND TIMESTAMP " + timestamp + " SET doc = ? WHERE id = ?", doc, id);
        }

        public static Write updateNote(String id, String note, long timestamp)
        {
            return new Write(id, timestamp, false, false, null, true, note,
                             "UPDATE %s USING TIMESTAMP " + timestamp + " SET note = ? WHERE id = ?", note, id);
        }

        public static Write deleteDoc(String id, long timestamp)
        {
            return new Write(id, timestamp, false, true, null, false, null,
                             "DELETE doc FROM %s USING TIMESTAMP " + timestamp + " WHERE id = ?", id);
        }

        public static Write deleteRow(String id, long timestamp)
        {
            return new Write(id, timestamp, true, false, null, false, null,
                             "DELETE FROM %s USING TIMESTAMP " + timestamp + " WHERE id = ?", id);
        }

        /** @return the statement with its values in it, for a client that can't bind {@code null} */
        public String withLiterals(String table)
        {
            StringBuilder statement = new StringBuilder();
            int start = 0;
            for (Object value : values)
            {
                int marker = cql.indexOf('?', start);
                statement.append(cql, start, marker)
                         .append(value == null ? "null" : '\'' + ((String) value).replace("'", "''") + '\'');
                start = marker + 1;
            }
            return statement.append(cql.substring(start)).toString().replaceFirst("%s", table);
        }

        @Override
        public String toString()
        {
            return cql + ' ' + Arrays.toString(values);
        }
    }

    /**
     * What a query asks: a filter and an order in the language of the index, either of which can be missing.
     */
    public static final class Query
    {
        @Nullable
        public final String filter;
        @Nullable
        public final SortOrder sort;
        /** 0 for none. */
        public final int limit;

        public Query(@Nullable String filter, @Nullable SortOrder sort, int limit)
        {
            this.filter = filter;
            this.sort = sort;
            this.limit = limit;
        }

        public String expression()
        {
            List<String> members = new ArrayList<>();
            if (filter != null)
                members.add("\"filter\": " + filter);
            if (sort != null)
            {
                List<String> fields = new ArrayList<>();
                for (SortOrder.Field field : sort.fields())
                {
                    String direction = field.isDescending ? "-1" : "1";
                    if (field.missing != null)
                        direction = "{\"order\": \"" + (field.isDescending ? "desc" : "asc") + "\", \"missing\": \"" +
                                    (field.missing == SortOrder.Missing.FIRST ? "_first" : "_last") + "\"}";
                    fields.add("\"" + field.path + "\": " + direction);
                }
                members.add("\"sort\": {" + String.join(", ", fields) + '}');
            }
            return '{' + String.join(", ", members) + '}';
        }

        /** @return the statement for {@link String#format}, with the table as the argument */
        public String cql(String index)
        {
            return "SELECT id, doc, note FROM %s WHERE expr(" + index + ", '" + expression().replace("'", "''").replace("%", "%%") + "')" +
                   (limit == 0 ? "" : " LIMIT " + limit);
        }

        @Override
        public String toString()
        {
            return expression() + (limit == 0 ? "" : " LIMIT " + limit);
        }
    }

    private static final class State
    {
        private long deletedAt = Long.MIN_VALUE;
        private long docAt = Long.MIN_VALUE;
        private String doc;
        private long noteAt = Long.MIN_VALUE;
        private String note;
    }

    private final Map<String, State> states = new HashMap<>();

    public void apply(Write write)
    {
        State state = states.computeIfAbsent(write.id, id -> new State());
        if (write.isDeletion)
            state.deletedAt = Math.max(state.deletedAt, write.timestamp);
        if (write.setsDoc && write.timestamp > state.docAt)
        {
            state.docAt = write.timestamp;
            state.doc = write.doc;
        }
        if (write.setsNote && write.timestamp > state.noteAt)
        {
            state.noteAt = write.timestamp;
            state.note = write.note;
        }
    }

    /**
     * @return the rows with a document or a note, in no order
     */
    public List<Row> rows()
    {
        List<Row> rows = new ArrayList<>();
        states.forEach((id, state) -> {
            String doc = state.docAt > state.deletedAt ? state.doc : null;
            String note = state.noteAt > state.deletedAt ? state.note : null;
            if (doc != null || note != null)
                rows.add(new Row(id, doc, note));
        });
        return rows;
    }

    public List<Row> select(Query query)
    {
        return select(rows(), query);
    }

    /**
     * @return the order in which rows come back for this query
     */
    public static Comparator<Row> order(Query query)
    {
        return order(query, Comparator.<Row>comparingLong(row -> token(row.id)).thenComparing(row -> bytes(row.id), ByteBufferUtil::compareUnsigned));
    }

    private static Comparator<Row> order(Query query, Comparator<Row> tieBreak)
    {
        return order(query, tieBreak, column -> Comparator.comparing(row -> bytes(row.id), ByteBufferUtil::compareUnsigned));
    }

    private static Comparator<Row> order(Query query, Comparator<Row> tieBreak, Function<String, Comparator<Row>> byColumn)
    {
        if (query.sort == null)
            return tieBreak;
        Comparator<Row> order = tieBreak;
        for (int i = query.sort.fields().size() - 1; i >= 0; i--)
        {
            SortOrder.Field field = query.sort.fields().get(i);
            Comparator<Row> byValue;
            if (field.keyColumn != null)
                byValue = byColumn.apply(field.keyColumn);
            else if (field.path.equals("ref"))
                byValue = Comparator.comparingInt(row -> ReferenceExample.rank(row.doc));
            else
                byValue = (left, right) -> Arrays.compareUnsigned(sortKey(left, field.path), sortKey(right, field.path));
            if (field.isDescending)
                byValue = byValue.reversed();
            if (field.missing != null)
            {
                Comparator<Row> values = byValue;
                byValue = (left, right) -> {
                    boolean a = absent(left, field.path);
                    boolean b = absent(right, field.path);
                    if (a && b)
                        return 0;
                    if (a || b)
                        return a == (field.missing == SortOrder.Missing.FIRST) ? -1 : 1;
                    return values.compare(left, right);
                };
            }
            order = byValue.thenComparing(order);
        }
        return order;
    }

    /**
     * @return what the query returns when these are the rows of the table
     */
    public static List<Row> select(Collection<Row> rows, Query query)
    {
        return select(rows, query, Comparator.<Row>comparingLong(row -> token(row.id)).thenComparing(row -> bytes(row.id), ByteBufferUtil::compareUnsigned));
    }

    /**
     * @param order of the rows with equal values, and of all rows without a sort
     */
    public static List<Row> select(Collection<Row> rows, Query query, Comparator<Row> order)
    {
        return inOrder(rows, query, order(query, order));
    }

    static List<Row> select(Collection<Row> rows, Query query, Comparator<Row> tieBreak, Function<String, Comparator<Row>> byColumn)
    {
        return inOrder(rows, query, order(query, tieBreak, byColumn));
    }

    private static List<Row> inOrder(Collection<Row> rows, Query query, Comparator<Row> order)
    {
        Predicate<Row> matches = matcher(query);
        List<Row> result = rows.stream()
                               .filter(row -> row.doc != null && matches.test(row))
                               .sorted(order)
                               .collect(Collectors.toList());
        return query.limit == 0 || query.limit >= result.size() ? result : result.subList(0, query.limit);
    }

    private static Predicate<Row> matcher(Query query)
    {
        for (ReferenceExample example : ReferenceExample.CONDITIONS)
            if (example.filter("ref").equals(query.filter))
                return row -> example.matches(row.doc, "ref");

        try
        {
            QueryExpression expression = QueryExpressionParser.parseStatement(bytes(query.expression()), MAX_NUMBER_LENGTH, Texts.NO_PATHS);
            JsonMatcher matcher = new JsonMatcher(new IdConditions(expression, new IdType(UTF8Type.instance, MAX_NUMBER_LENGTH)), Texts.NO_PATHS);
            return row -> matcher.matches(bytes(row.id), bytes(row.doc));
        }
        catch (InvalidExpressionException e)
        {
            throw new AssertionError(query.toString(), e);
        }
    }

    public static SortOrder byFields(String fields)
    {
        try
        {
            return QueryExpressionParser.parseStatement(bytes("{\"sort\": {" + fields + "}}"), MAX_NUMBER_LENGTH, Texts.NO_PATHS).sort();
        }
        catch (InvalidExpressionException e)
        {
            throw new AssertionError(fields, e);
        }
    }

    private static boolean absent(Row row, String path)
    {
        JsonValue value = value(row, path);
        return value == null || value.kind() == JsonValue.Kind.NULL || value.isContainer() || value.kind() == JsonValue.Kind.BINARY;
    }

    static byte[] sortKey(Row row, SortOrder sort)
    {
        return sortKey(row, sort.path());
    }

    private static byte[] sortKey(Row row, String path)
    {
        return Encodings.sortKey(value(row, path), SORT_KEY_BYTES);
    }

    @Nullable
    private static JsonValue value(Row row, String path)
    {
        try
        {
            JsonValue value = DocumentParser.parse(bytes(row.doc), MAX_NUMBER_LENGTH, DocumentParser.UNLIMITED_VALUES).root();
            // without the lookup of the index, so that a mistake in it shows
            for (String segment : EscapedPaths.split(path))
            {
                // an order takes a step 0 for the first element
                if (segment.equals("0") || segment.equals(EscapedPaths.position(0)))
                    value = value instanceof JsonValue.ArrayValue && value.size() > 0 ? ((JsonValue.ArrayValue) value).element(0) : null;
                else
                    value = value instanceof JsonValue.ObjectValue ? ((JsonValue.ObjectValue) value).get(EscapedPaths.memberName(segment)) : null;
            }
            return value;
        }
        catch (InvalidJsonException e)
        {
            throw new AssertionError(row.doc, e);
        }
    }

    private static long token(String id)
    {
        return Murmur3Partitioner.instance.getToken(bytes(id)).getLongValue();
    }

    private static ByteBuffer bytes(String text)
    {
        return ByteBufferUtil.bytes(text);
    }

    /**
     * Tells the first difference, and leaves out the rest: the results can be long.
     */
    public static void assertSameRows(String message, List<Row> expected, List<Row> actual)
    {
        for (int i = 0; i < Math.max(expected.size(), actual.size()); i++)
        {
            Row left = i < expected.size() ? expected.get(i) : null;
            Row right = i < actual.size() ? actual.get(i) : null;
            if (!Objects.equals(left, right))
                throw new AssertionError(String.format("%s: row %d is %s instead of %s; %d rows instead of %d; missing %s, unexpected %s",
                                                       message, i, right, left, actual.size(), expected.size(),
                                                       ids(expected, actual), ids(actual, expected)));
        }
    }

    private static List<String> ids(List<Row> rows, List<Row> without)
    {
        List<Row> left = new ArrayList<>(rows);
        left.removeAll(without);
        return left.isEmpty() ? Collections.emptyList() : left.stream().limit(5).map(row -> row.id).collect(Collectors.toList());
    }
}
