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

package org.apache.cassandra.index.sai.json;

import java.math.BigDecimal;
import java.util.Date;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.Util;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.SimpleDateType;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A JSON index whose documents are the rows of a table.
 */
public class RowIndexTest extends JsonIndexTester
{
    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @Test
    public void testWholeRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, title text, body text, tags set<text>, created timestamp, votes int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body', 'pattern_paths': 'title'}");
        insertRow("a", "a \"quoted\"\nline", "red fox", 30, 3, "x", "y");
        insertRow("b", "back\\slash \u00e4\u0001", "red red dog", 20, 1, "x");
        execute("INSERT INTO %s (id, body, tags, created, votes) VALUES ('c', 'blue fox', {'y'}, 10, 2)");
        beforeAndAfterFlush(this::check);
        insertRow("a", "other", "green fox", 5, 9, "z");
        execute("DELETE FROM %s WHERE id = 'b'");
        checkChanged();
        flush();
        checkChanged();
        compact();
        checkChanged();
    }

    private void check() throws Throwable
    {
        assertRows(search("{\"filter\": {\"tags\": \"x\"}, \"sort\": {\"votes\": 1}}"), row("b"), row("a"));
        assertRows(search("{\"filter\": {\"tags\": \"y\", \"votes\": {\"$gt\": 2}}}"), row("a"));
        assertRows(search("{\"sort\": {\"created\": 1}}"), row("c"), row("b"), row("a"));
        assertRows(search("{\"filter\": {\"title\": \"a \\\"quoted\\\"\\nline\"}}"), row("a"));
        assertRows(search("{\"filter\": {\"title\": \"back\\\\slash \u00e4\\u0001\"}}"), row("b"));
        assertRows(search("{\"filter\": {\"title\": {\"$like\": \"%slash%\"}}}"), row("b"));
        assertRows(search("{\"filter\": {\"title\": {\"$exists\": false}}}"), row("c"));
        assertRows(search("{\"filter\": {\"body\": {\"$match\": \"fox\"}}, \"sort\": {\"votes\": -1}}"), row("a"), row("c"));
        assertRows(search("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"body\"}}}"), row("b"), row("a"));
    }

    private void checkChanged() throws Throwable
    {
        assertRows(search("{\"filter\": {\"tags\": \"x\"}}"));
        assertRows(search("{\"filter\": {\"tags\": \"z\"}}"), row("a"));
        assertRows(search("{\"sort\": {\"votes\": -1}}"), row("a"), row("c"));
        assertRows(search("{\"filter\": {\"body\": {\"$match\": \"green\"}}}"), row("a"));
        assertRows(search("{\"filter\": {\"body\": {\"$match\": \"red\"}}}"));
    }

    @Test
    public void testTypes() throws Throwable
    {
        String type = createType("CREATE TYPE %s (street text, number int)");
        createTable("CREATE TABLE %s (id text PRIMARY KEY, a ascii, t tinyint, s smallint, i int, b bigint, v varint, d decimal, f float, g double, o boolean, " +
                    "w timestamp, u uuid, n timeuuid, e inet, y date, m time, x blob, l list<int>, k set<uuid>, h map<text, float>, p tuple<int, text>, " +
                    "z " + type + ", q frozen<" + type + ">, r frozen<list<date>>, j list<timestamp>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a, t, s, i, b, v, d, f, g, o, w, u, n, e, y, m, x, l, k, h, p, z, q, r, j) VALUES ('1', 'text', -1, 2, -3, 9007199254740993, 12345678901234567890, 1.10, " +
                "0.1, 1e300, true, '2020-01-02T03:04:05Z', 123E4567-e89b-12d3-a456-426614174000, 50554d6e-29bb-11e5-b345-feff819cdc9f, '10.0.0.1', '2020-02-03', '10:11:12', 0xCAFE, " +
                "[7, 8], {123e4567-e89b-12d3-a456-426614174000}, {'a.b': 0.7}, (4, 'four'), {street: 'Main', number: 5}, {street: 'Side', number: 6}, ['2021-01-01'], ['2020-01-02T03:04:05Z'])");
        execute("INSERT INTO %s (id, g, f, i) VALUES ('2', NaN, Infinity, 5)");
        beforeAndAfterFlush(() -> {
            for (String filter : new String[]{ "'a': 'text'", "'t': -1", "'s': 2", "'i': {'$lt': 0}", "'b': 9007199254740993", "'v': 12345678901234567890", "'d': 1.1", "'f': 0.1", "'g': 1e300",
                                               "'o': true", "'w': '2020-01-02T03:04:05Z'", "'w': '2020-01-02 03:04:05'", "'w': '2020-01-02T04:04:05+01:00'", "'w': '1577934245000'", "'w': 1577934245000", "'w': {'$date': 1577934245000}", "'w': {'$gt': '2020-01-01'}",
                                               "'u': '123E4567-E89B-12d3-a456-426614174000'", "'u': {'$in': ['123e4567-e89b-12d3-a456-426614174000', '00000000-e89b-12d3-a456-426614174000']}", "'u': {'$uuid': '123e4567-e89b-12d3-a456-426614174000'}", "'u': {'$gt': '103e4567-e89b-12d3-a456-426614174000'}",
                                               "'n': '50554d6e-29bb-11e5-b345-feff819cdc9f'", "'e': '10.0.0.1'", "'y': '2020-02-03'", "'y': {'$gte': '2020-02-03'}",
                                               "'m': '10:11:12'", "'x': '0xCAFE'", "'l': 8", "'l': [7, 8]", "'l.0': 7", "'k': '123E4567-e89b-12d3-a456-426614174000'",
                                               "'k': ['123E4567-e89b-12d3-a456-426614174000']", "'h.a&.b': 0.7", "'p.1': 'four'", "'p': [4, 'four']",
                                               "'z.number': 5", "'q.street': 'Side'", "'r': '2021-01-01'", "'j': '2020-01-02T03:04:05Z'", "'j': {'$size': 1}" })
                assertRows(search("{\"filter\": {" + filter.replace('\'', '"') + "}}"), row("1"));
            assertRows(search("{\"filter\": {\"g\": {\"$exists\": true}, \"f\": {\"$exists\": true}, \"i\": 5}}"), row("2"));
            assertRows(search("{\"filter\": {\"$not\": {\"j\": {\"$elemMatch\": {\"$gte\": \"2021-01-01\", \"$lt\": 1700000000000}}}, \"i\": {\"$lt\": 0}}}"), row("1"));
        });
        for (String filter : new String[]{ "'u': 'no uuid'", "'e': 'example.com'", "'y': {'$lt': 'no date'}", "'w': 'now'", "'x': 'cafe'", "'x': '0x\u20ac0'", "'u': {'$in': ['123e4567-e89b-12d3-a456-426614174000', 'other']}", "'j': {'$elemMatch': {'$gt': 'no date'}}" })
            assertInvalidMessage("Not a value of the type", "SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": {" + filter.replace('\'', '"') + "}}");
    }

    @Test
    public void testKeyColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (day date, id int, votes int, PRIMARY KEY ((day, id)))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 10; id++)
            execute("INSERT INTO %s (day, id, votes) VALUES (?, ?, ?)", SimpleDateType.instance.fromString("2020-01-0" + (1 + id % 2)), id, 10 - id);
        // a row without a value
        execute("INSERT INTO %s (day, id) VALUES ('2020-01-03', 3)");
        beforeAndAfterFlush(() -> {
            assertRows(search("{\"filter\": {\"day\": \"2020-01-02\", \"votes\": {\"$lt\": 6}}, \"sort\": {\"votes\": -1}}"), row(5), row(7), row(9));
            assertRows(search("{\"filter\": {\"id\": {\"$gte\": 8}}, \"sort\": {\"id\": 1}}"), row(8), row(9));
            assertRows(search("{\"filter\": {\"votes\": {\"$exists\": false}}}"), row(3));
        });

        createTable("CREATE TABLE %s (id int PRIMARY KEY, votes int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 10; id++)
            execute("INSERT INTO %s (id, votes) VALUES (?, ?)", id, 10 - id);
        beforeAndAfterFlush(() -> {
            assertRows(search("{\"filter\": {\"id\": 4}}"), row(4));
            assertRows(search("{\"filter\": {\"id\": {\"$in\": [4, 6, 60]}, \"votes\": {\"$gt\": 4}}}"), row(4));
            assertRows(search("{\"filter\": {\"$or\": [{\"id\": 4}, {\"votes\": 1}]}, \"sort\": {\"votes\": 1}}"), row(9), row(4));
            assertRows(search("{\"filter\": {\"id\": {\"$ne\": 4}, \"votes\": 6}}"));
            assertRows(search("{\"filter\": {\"id\": {\"$gt\": 7}}, \"sort\": {\"id\": -1}}"), row(9), row(8));
            assertRows(search("{\"filter\": {\"id\": \"4\"}}"));
        });
    }

    @Test
    public void testBuildFromSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, title text)");
        disableCompaction();
        for (int id = 0; id < 10; id++)
        {
            execute("INSERT INTO %s (id, a, title) VALUES (?, ?, ?)", id, id % 3, id % 2 == 0 ? "red fox" : "dog");
            if (id == 4)
                flush();
        }
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        assertRows(search("{\"filter\": {\"a\": 1, \"title\": {\"$match\": \"red\"}}, \"sort\": {\"id\": 1}}"), row(4));
        assertRows(search("{\"filter\": {\"a\": 0}, \"sort\": {\"id\": -1}}"), row(9), row(6), row(3), row(0));
    }

    @Test
    public void testTimestampKey() throws Throwable
    {
        createTable("CREATE TABLE %s (id timestamp PRIMARY KEY, votes int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, votes) VALUES (1000, 1)");
        execute("INSERT INTO %s (id, votes) VALUES (2000, 2)");
        beforeAndAfterFlush(() -> {
            for (String key : new String[]{ "1000", "\"1970-01-01T00:00:01Z\"", "{\"$date\": 1000}" })
            {
                assertRows(search("{\"filter\": {\"id\": " + key + "}}"), row(new Date(1000)));
                assertRows(search("{\"filter\": {\"id\": {\"$ne\": " + key + "}}}"), row(new Date(2000)));
            }
        });
    }

    @Test
    public void testUuidKey() throws Throwable
    {
        createTable("CREATE TABLE %s (id uuid, day timeuuid, votes int, PRIMARY KEY ((id, day)))");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        UUID first = UUID.fromString("123e4567-e89b-12d3-a456-426614174000");
        UUID second = UUID.fromString("f23e4567-e89b-12d3-a456-426614174000");
        UUID day = UUID.fromString("50554d6e-29bb-11e5-b345-feff819cdc9f");
        execute("INSERT INTO %s (id, day, votes) VALUES (?, ?, 1)", first, day);
        execute("INSERT INTO %s (id, day, votes) VALUES (?, ?, 2)", second, day);
        beforeAndAfterFlush(() -> {
            assertRows(search("{\"filter\": {\"id\": \"F23E4567-e89b-12d3-a456-426614174000\", \"day\": \"" + day + "\"}}"), row(second));
            assertRows(search("{\"sort\": {\"id\": -1}}"), row(second), row(first));
        });
    }

    @Test
    public void testPartsInTheMemtable() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "trie", "trie_stage2", "trie_stage3" })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, m map<text, int>) WITH memtable = '" + memtable + '\'');
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            execute("INSERT INTO %s (id, a) VALUES (1, 1) USING TIMESTAMP 100");
            execute("UPDATE %s USING TIMESTAMP 50 SET b = 2, m['x'] = 3 WHERE id = 1");
            execute("UPDATE %s USING TIMESTAMP 60 SET m['y'] = 4 WHERE id = 1");
            assertRows(search("{\"filter\": {\"a\": 1, \"b\": 2, \"m.x\": 3, \"m.y\": 4}}"), row(1));
            execute("DELETE FROM %s USING TIMESTAMP 55 WHERE id = 1");
            execute("UPDATE %s USING TIMESTAMP 100 SET a = 1 WHERE id = 2");
            execute("DELETE FROM %s USING TIMESTAMP 70 WHERE id = 3");
            // the first of them is deleted already
            execute("BEGIN UNLOGGED BATCH UPDATE %1$s USING TIMESTAMP 65 SET b = 2 WHERE id = 3; UPDATE %1$s USING TIMESTAMP 75 SET a = 5 WHERE id = 3; APPLY BATCH");
            // has nothing to delete
            execute("DELETE m FROM %s USING TIMESTAMP 200 WHERE id = 2");
            beforeAndAfterFlush(() -> {
                assertRows(search("{\"filter\": {\"a\": 1, \"m.y\": 4}}"), row(1));
                assertRows(search("{\"filter\": {\"b\": 2}}"));
                assertRows(search("{\"filter\": {\"b\": {\"$exists\": false}, \"m\": {\"y\": 4}}}"), row(1));
                assertRows(search("{\"filter\": {\"m\": {\"$exists\": false}}, \"sort\": {\"a\": 1}}"), row(2), row(3));
                assertRows(search("{\"filter\": {\"a\": 5, \"b\": {\"$exists\": false}}}"), row(3));
            });
        }
    }

    /**
     * A write that deletes a row and has new columns of it never hides both versions, nor does it lose the deletion.
     */
    @Test
    public void testRowReplacedDuringSearches() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        String search = "{\"filter\": {\"a\": 1}}";
        execute("INSERT INTO %s (id, a, b) VALUES (0, 1, 5) USING TIMESTAMP 10");
        String batch = String.format("BEGIN BATCH DELETE FROM %1$s USING TIMESTAMP 20 WHERE id = 0; INSERT INTO %1$s (id, a) VALUES (0, 1) USING TIMESTAMP 30; APPLY BATCH", KEYSPACE + '.' + currentTable());
        // the memtable has the write then, and its index the first part of it
        Injections.Barrier barrier = Injections.newBarrier("hold_write_after_first_part", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(MemtableDocuments.class.getName() + "$Shard").onMethod("add").atExit())
                                               .build();
        Injections.inject(barrier);
        try
        {
            CompletableFuture<Void> write = CompletableFuture.runAsync(() -> executeFormattedQuery(batch));
            Util.spinAssertEquals(1L, barrier::getCount, 15);
            assertRows(search(search), row(0));
            barrier.countDown();
            write.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            Injections.deleteAll();
        }
        beforeAndAfterFlush(() -> {
            assertRows(search(search), row(0));
            assertRows(search("{\"filter\": {\"b\": {\"$exists\": false}}}"), row(0));
        });
    }

    /**
     * Equal values can have different bytes, and values that aren't equal are near each other.
     */
    @Test
    public void testNumbers() throws Throwable
    {
        createTable("CREATE TABLE %s (id decimal PRIMARY KEY, f float, v bigint, d decimal, t time, s text, m map<time, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, f, v) VALUES (1.10, 0.1, 9223372036854775806)");
        execute("INSERT INTO %s (id, f, v) VALUES (2, 0.2, 9223372036854775807)");
        // the types accept these, but they aren't a number, a time and characters
        execute("INSERT INTO %s (id, f, d, t, s, m) VALUES (3, 1.1884683E13, blobAsDecimal(0x00000000), blobAsTime(0x7fffffffffffffff), blobAsText(0xc080), {blobAsTime(0x7fffffffffffffff): 1, '10:00:00': 7})");
        beforeAndAfterFlush(() -> {
            assertRows(search("{\"filter\": {\"id\": 1.1}}"), row(new BigDecimal("1.10")));
            assertRows(search("{\"filter\": {\"id\": {\"$in\": [1.1, 7]}}}"), row(new BigDecimal("1.10")));
            assertRows(search("{\"filter\": {\"id\": {\"$ne\": 1.1}, \"v\": {\"$exists\": true}}}"), row(new BigDecimal("2")));
            assertRows(search("{\"filter\": {\"v\": 9223372036854775807}}"), row(new BigDecimal("2")));
            assertRows(search("{\"filter\": {\"f\": {\"$gt\": 0.1, \"$lt\": 1}}}"), row(new BigDecimal("2")));
            // its text is another one before Java 19
            assertRows(search("{\"filter\": {\"f\": 1.1884683E13}}"), row(new BigDecimal("3")));
            // the same float as a double
            assertRows(search("{\"filter\": {\"f\": 0.10000000149011612}}"), row(new BigDecimal("1.10")));
            assertRows(search("{\"filter\": {\"s\": {\"$exists\": true}, \"m.10:00:00&.000000000\": 7}}"), row(new BigDecimal("3")));
            assertRows(search("{\"filter\": {\"t\": {\"$exists\": false}, \"d\": {\"$exists\": true}}}"), row(new BigDecimal("3")));
        });
    }

    /**
     * The read of a row leaves out the values of a column that isn't in the index.
     */
    @Test
    public void testPages() throws Throwable
    {
        createTable("CREATE TABLE %s (\"_id\" int PRIMARY KEY, title text, votes int, v vector<float, 2>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int id = 0; id < 20; id++)
            execute("INSERT INTO %s (\"_id\", title, votes, v) VALUES (?, ?, ?, [1, 2])", id, id % 2 == 0 ? "red fox" : "blue fox", 20 - id);
        beforeAndAfterFlush(() -> {
            for (int pageSize : PAGE_SIZES)
            {
                String select = "SELECT \"_id\" FROM %s WHERE expr(" + index + ", '";
                assertThat(executeNetWithPaging(select + "{\"filter\": {\"title\": {\"$match\": \"red\"}}}')", pageSize).all()).hasSize(10);
                assertThat(executeNetWithPaging(select + "{\"sort\": {\"votes\": 1}}') LIMIT 20", pageSize).all()).extracting(row -> row.getInt(0)).startsWith(19, 18, 17).hasSize(20);
                assertThat(executeNetWithPaging(select + "{\"filter\": {\"_id\": {\"$nin\": [1, 2]}}}')", pageSize).all()).hasSize(18);
            }
            assertThat(execute("SELECT score() AS s FROM %s WHERE expr(" + index + ", '{\"sort\": {\"title\": \"red\"}}') LIMIT 1").one().getFloat("s")).isPositive();
        });
    }

    @Test
    public void testRefused() throws Throwable
    {
        String create = "CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'";
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, c vector<float, 2>)");
        index = createIndex(create);
        assertInvalidMessage("The index has no column other", "SELECT * FROM %s WHERE expr(" + index + ", '{\"filter\": {\"other.a\": 1}}')");
        assertInvalidMessage("The index has no column c", "SELECT * FROM %s WHERE expr(" + index + ", '{\"sort\": {\"c\": 1}}')");
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(false);
        try
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int)");
            assertInvalidMessage("A JSON index needs a column", create);
        }
        finally
        {
            CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
        }
        createTable("CREATE TABLE %s (id int PRIMARY KEY, title text, body text)");
        assertInvalidMessage("can't have the option sources.all", create + " WITH OPTIONS = {'text_paths': 'all', 'sources.all': 'title, body'}");
        createTable("CREATE TABLE %s (id int, c int, a int, PRIMARY KEY (id, c))");
        assertInvalidMessage("without clustering columns", create);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, m map<text, int>, f frozen<map<text, int>>, l map<text, duration>)");
        index = createIndex(create);
        String entry = "{'" + "x".repeat(1100) + "': 1";
        for (String map : new String[]{ "m", "f" })
            assertInvalidMessage("A key in column " + map + " has more than the 998 characters", "INSERT INTO %s (id, " + map + ") VALUES (1, " + entry + "})");
        // not in the index
        execute("INSERT INTO %s (id, l) VALUES (1, " + entry + "d})");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, \"_id\" int)");
        assertInvalidMessage("can't have the column _id", create);
    }

    private UntypedResultSet search(String expression) throws Throwable
    {
        return execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", expression);
    }

    private void insertRow(String id, String title, String body, long created, int votes, String... tags) throws Throwable
    {
        execute("INSERT INTO %s (id, title, body, tags, created, votes) VALUES (?, ?, ?, ?, ?, ?)", id, title, body, set((Object[]) tags), new Date(created), votes);
    }
}
