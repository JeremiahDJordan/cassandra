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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.JsonTableModel.Row;

/**
 * Writes and queries for a table whose partitions have many rows, with the result that they should have. The key of a row of the model has all columns of its
 * primary key.
 */
public final class RandomTenantTable
{
    public static final String COLUMNS = "(tenant text, bucket int, doc text, chunk decimal, body text, note text, PRIMARY KEY ((tenant, bucket), doc, chunk))";
    public static final String SELECTED = "tenant, bucket, doc, chunk, body, note";

    private static final int TENANTS = 3;
    private static final int BUCKETS = 3;
    private static final int CHUNKS = 8;

    /**
     * The first clustering column, with its values in the order of the type.
     */
    public enum Docs
    {
        TEXTS("text", false, "d0", "d1", "d2", "d3"),
        TEXTS_DESCENDING("text", true, "", "a", "a b", "é"),
        TIMESTAMPS("timestamp", false, "1969-12-31T23:59:59.999Z", "1970-01-01T00:00:00.000Z", "2026-12-27T01:02:03.004Z", "2026-12-27T01:02:03.005Z"),
        UUIDS_DESCENDING("uuid", true, "ff000000-0000-1000-8000-000000000001", "00000000-0001-1000-8000-000000000001", "80000000-0000-4000-8000-000000000001", "ff000000-0000-4000-8000-000000000001"),
        TIMEUUIDS("timeuuid", false, "00000001-0000-1000-8000-000000000001", "00000000-0001-1000-8000-000000000001", "00000000-0000-1001-8000-000000000001", "00000005-0000-1001-8000-000000000001");

        private final String type;
        private final boolean isDescending;
        private final List<String> values;

        Docs(String type, boolean isDescending, String... values)
        {
            this.type = type;
            this.isDescending = isDescending;
            this.values = List.of(values);
        }

        /** @return what comes after the name of the table when it is created */
        public String columns()
        {
            return COLUMNS.replace("doc text", "doc " + type) + (isDescending ? " WITH CLUSTERING ORDER BY (doc DESC, chunk ASC)" : "");
        }

        /** @return as {@link #SELECTED}, with the column as a text */
        public String selected()
        {
            return type.equals("text") ? SELECTED : SELECTED.replace("doc", "CAST(doc AS text) AS doc");
        }

        private String literal(String doc)
        {
            return type.endsWith("uuid") ? doc : '\'' + doc + '\'';
        }
    }

    public static final class Query
    {
        private final Docs docs;
        public final JsonTableModel.Query query;
        private final Set<String> tenants;
        private final Set<Integer> buckets;

        private Query(Docs docs, JsonTableModel.Query query, Set<String> tenants, Set<Integer> buckets)
        {
            this.docs = docs;
            this.query = query;
            this.tenants = tenants;
            this.buckets = buckets;
        }

        /** @return the statement for {@link String#format}, with the table as the argument */
        public String cql(String index)
        {
            if (tenants.isEmpty())
                return query.cql(index).replace("id, doc, note", docs.selected());
            String restriction = (tenants.size() == 1 ? "tenant = " : "tenant IN (") + tenants.stream().map(tenant -> '\'' + tenant + '\'').collect(Collectors.joining(", ")) + (tenants.size() == 1 ? "" : ")")
                                 + (buckets.size() == 1 ? " AND bucket = " : " AND bucket IN (") + buckets.stream().map(String::valueOf).collect(Collectors.joining(", ")) + (buckets.size() == 1 ? "" : ")");
            return query.cql(index).replace("id, doc, note", docs.selected()).replaceFirst(" WHERE ", " WHERE " + restriction + " AND ");
        }

        @Override
        public String toString()
        {
            return (tenants.isEmpty() ? "all" : tenants + ", " + buckets) + ", " + query;
        }
    }

    private static final class State
    {
        @Nullable
        private String body;
        @Nullable
        private String note;
    }

    private final Random random;
    private final Docs docs;
    private final RandomJsonTable documents;
    private final Map<List<Comparable<?>>, State> rows = new TreeMap<>(this::compare);
    private long lastTimestamp = 1_000_000;

    public RandomTenantTable(Random random)
    {
        this(random, Docs.TEXTS);
    }

    /**
     * @param docs the table is created with its {@link Docs#columns}
     */
    public RandomTenantTable(Random random, Docs docs)
    {
        this.random = random;
        this.docs = docs;
        this.documents = new RandomJsonTable(random, 1);
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private int compare(List<Comparable<?>> left, List<Comparable<?>> right)
    {
        for (int i = 0; i < left.size(); i++)
        {
            int order = ((Comparable) left.get(i)).compareTo(right.get(i));
            if (i == 2)
                order = (docs.values.indexOf(left.get(i)) - docs.values.indexOf(right.get(i))) * (docs.isDescending ? -1 : 1);
            if (order != 0)
                return order;
        }
        return 0;
    }

    private String tenant()
    {
        return "t" + random.nextInt(TENANTS);
    }

    private static String quoted(@Nullable String text)
    {
        return text == null ? "null" : '\'' + text.replace("'", "''") + '\'';
    }

    /**
     * Applies the next write to the model.
     *
     * @return its statement for {@link String#format}, with the table as the argument
     */
    public String write()
    {
        lastTimestamp += 10;
        String tenant = tenant();
        int bucket = random.nextInt(BUCKETS);
        String doc = docs.values.get(random.nextInt(docs.values.size()));
        String docLiteral = docs.literal(doc);
        int chunk = random.nextInt(CHUNKS);
        // the same row in other bytes
        String literal = chunk + (random.nextInt(3) == 0 ? ".0" : random.nextInt(3) == 0 ? ".00" : "");
        String using = " USING TIMESTAMP " + lastTimestamp;
        String partition = " WHERE tenant = '" + tenant + "' AND bucket = " + bucket;
        List<Comparable<?>> key = List.of(tenant, bucket, doc, BigDecimal.valueOf(chunk));
        String cql;
        int kind = random.nextInt(100);
        if (kind < 65)
        {
            State state = rows.computeIfAbsent(key, k -> new State());
            state.body = random.nextInt(20) == 0 ? null : documents.document();
            state.note = random.nextInt(3) == 0 ? null : "n" + random.nextInt(5);
            cql = "INSERT INTO %s (tenant, bucket, doc, chunk, body, note) VALUES ('" + tenant + "', " + bucket + ", " + docLiteral + ", " + literal + ", " + quoted(state.body) + ", " + quoted(state.note) + ')' + using;
        }
        else if (kind < 75)
        {
            State state = rows.computeIfAbsent(key, k -> new State());
            state.note = "u" + random.nextInt(5);
            return "UPDATE %s" + using + " SET note = '" + state.note + '\'' + partition + " AND doc = " + docLiteral + " AND chunk = " + literal;
        }
        else if (kind < 85)
        {
            rows.remove(key);
            cql = "DELETE FROM %s" + using + partition + " AND doc = " + docLiteral + " AND chunk = " + literal;
        }
        else if (kind < 92)
        {
            rows.keySet().removeIf(other -> other.get(0).equals(tenant) && other.get(1).equals(bucket) && other.get(2).equals(doc) && ((BigDecimal) other.get(3)).intValue() >= chunk);
            cql = "DELETE FROM %s" + using + partition + " AND doc = " + docLiteral + " AND chunk >= " + literal;
        }
        else if (kind < 98)
        {
            rows.keySet().removeIf(other -> other.get(0).equals(tenant) && other.get(1).equals(bucket) && other.get(2).equals(doc));
            cql = "DELETE FROM %s" + using + partition + " AND doc = " + docLiteral;
        }
        else
        {
            rows.keySet().removeIf(other -> other.get(0).equals(tenant) && other.get(1).equals(bucket));
            cql = "DELETE FROM %s" + using + partition;
        }
        return cql.replaceAll("%(?!s\\b)", "%%");
    }

    /**
     * A tenant with some of its buckets, or several of them.
     */
    public Query query()
    {
        JsonTableModel.Query query;
        do
            query = documents.query();
        while (query.expression().contains("\"_id\""));
        Set<String> tenants = new TreeSet<>();
        for (int i = random.nextInt(4) == 0 ? 2 : 1; i > 0; i--)
            tenants.add(tenant());
        if (random.nextInt(3) == 0)
            return new Query(docs, byKey(query, false), Set.of(), Set.of());
        Set<Integer> buckets = new TreeSet<>();
        // one of them has no partition
        for (int i = 1 + random.nextInt(BUCKETS); i > 0; i--)
            buckets.add(random.nextInt(BUCKETS + 1));
        return new Query(docs, byKey(query, true), tenants, buckets);
    }

    private JsonTableModel.Query byKey(JsonTableModel.Query query, boolean named)
    {
        if (query.sort == null || random.nextInt(3) != 0)
            return query;
        String doc = (docs == Docs.UUIDS_DESCENDING ? "\"ref\": " : "\"price\": ") + (random.nextBoolean() ? 1 : -1);
        String key = "\"$key.doc\": " + (random.nextBoolean() ? 1 : -1);
        String fields = named && random.nextBoolean() ? key + ", " + doc : doc + ", " + key;
        return new JsonTableModel.Query(query.filter, JsonTableModel.byFields(fields + ", \"$key.bucket\": -1, \"$key.chunk\": 1"), query.limit);
    }

    private static String id(List<Comparable<?>> key)
    {
        return key.stream().map(Object::toString).collect(Collectors.joining("/"));
    }

    /**
     * @param columns those that are {@link #SELECTED}
     */
    public static Row row(Object... columns)
    {
        // the client gets the number as it was written
        BigDecimal chunk = new BigDecimal(((BigDecimal) columns[3]).toBigIntegerExact());
        return new Row(id(List.of((String) columns[0], (Integer) columns[1], (String) columns[2], chunk)), (String) columns[4], (String) columns[5]);
    }

    /**
     * @return the rows of the partitions with their columns in the model
     */
    private Collection<Row> rows(Query query)
    {
        List<Row> found = new ArrayList<>();
        rows.forEach((key, state) -> {
            if (query.tenants.isEmpty() || query.tenants.contains(key.get(0)) && query.buckets.contains(key.get(1)))
                found.add(new Row(id(key), state.body, state.note));
        });
        return found;
    }

    /**
     * @return what the query returns: without a sort the partitions in the order of their keys, and with one the rows of equal values by the tokens of these
     */
    public List<Row> select(Query query)
    {
        List<String> ids = rows.keySet().stream().map(RandomTenantTable::id).collect(Collectors.toList());
        Comparator<Row> inTable = Comparator.comparingInt(row -> ids.indexOf(row.id));
        Comparator<Row> order = query.query.sort == null && !query.tenants.isEmpty() ? inTable : Comparator.<Row>comparingLong(row -> token(row.id)).thenComparing(inTable);
        return JsonTableModel.select(rows(query), query.query, order, this::byColumn);
    }

    private Comparator<Row> byColumn(String column)
    {
        switch (column)
        {
            case "bucket":
                return Comparator.comparingInt(row -> Integer.parseInt(row.id.split("/")[1]));
            case "doc":
                return Comparator.comparingInt(row -> docs.values.indexOf(row.id.split("/")[2]));
            case "chunk":
                return Comparator.comparing(row -> new BigDecimal(row.id.split("/")[3]));
            default:
                throw new AssertionError(column);
        }
    }

    private static long token(String id)
    {
        String[] key = id.split("/");
        ByteBuffer partition = CompositeType.getInstance(UTF8Type.instance, Int32Type.instance).decompose(key[0], Integer.parseInt(key[1]));
        return Murmur3Partitioner.instance.getToken(partition).getLongValue();
    }
}
