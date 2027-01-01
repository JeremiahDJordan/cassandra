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
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Random;
import java.util.SplittableRandom;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.google.common.net.InetAddresses;

import org.apache.cassandra.Util;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.search.ExpensiveSearch;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.json.text.SharedWalk;
import org.apache.cassandra.index.sai.disk.json.PatternMatches;
import org.apache.cassandra.index.sai.disk.json.RowSearch;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.NumberType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.StringType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.memtable.AbstractShardedMemtable;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.CollectionSerializer;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

    @After
    public void releaseHolds()
    {
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.BY_PRICE;
        RowSearch.rowsOfWindow = 1 << 20;
        Injections.Hold.releaseAll();
        Injections.deleteAll();
    }

    @Test
    public void testSortByTwoEntriesWithOneMissing() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, m map<text, int>, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s SET m['x'] = 1 WHERE id = 1");
        execute("UPDATE %s SET b = 1 WHERE id = 2");
        flush();
        execute("UPDATE %s SET b = 2 WHERE id = 2");
        flush();
        assertRows(search("{\"sort\": {\"m.x\": 1, \"m.y\": 1}}"), row(2), row(1));
    }

    @Test
    public void testVectorSearchAfterReplacingMapEntry() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, m map<text, frozen<list<int>>>, v vector<float, 2>, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (id, v, b) VALUES (1, [1.0, 1.0], 1)");
        flush();
        execute("UPDATE %s SET m['x'] = [1, 2] WHERE id = 1");
        flush();
        execute("DELETE b FROM %s WHERE id = 1");
        flush();
        execute("UPDATE %s SET m['x'] = [1] WHERE id = 1");
        flush();
        assertRows(search("{\"sort\": {\"$vector\": [1.0, 1.0]}}"), row(1));
        assertRows(search("{\"filter\": {\"m.x.1\": {\"$exists\": false}}, \"sort\": {\"$vector\": [1.0, 1.0]}}"), row(1));
    }

    @Test
    public void testRankWithMissingFieldAtEqualTimestamps() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, m frozen<map<text, int>>, title text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        execute("UPDATE %s USING TIMESTAMP 10 SET m = {'x': 1} WHERE id = 1");
        flush();
        execute("UPDATE %s USING TIMESTAMP 10 SET title = 'red fox' WHERE id = 1");
        flush();
        execute("UPDATE %s USING TIMESTAMP 10 SET m = {'y': 2} WHERE id = 1");
        flush();
        assertRows(execute("SELECT m FROM %s WHERE id = 1"), row(map("y", 2)));
        assertRows(search("{\"sort\": {\"$search\": {\"query\": \"fox\", \"path\": \"title\"}}}"), row(1));
        assertRows(search("{\"filter\": {\"$not\": {\"m.x\": {\"$exists\": true}}}, \"sort\": {\"$search\": {\"query\": \"fox\", \"path\": \"title\"}}}"), row(1));
    }

    @Test
    public void testMissingMemberAfterPrependingListElement() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, l list<frozen<map<text, int>>>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s SET l = l + [{'x': 1}] WHERE id = 1");
        flush();
        execute("UPDATE %s SET l = [{'y': 2}] + l WHERE id = 1");
        flush();
        assertRows(execute("SELECT l FROM %s WHERE id = 1"), row(list(map("y", 2), map("x", 1))));
        assertRows(search("{\"filter\": {\"$nor\": [{\"l.0.x\": {\"$exists\": true}}]}}"), row(1));
    }

    @Test
    public void testSortByMapEntriesWithDifferentWinningWrites() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, m map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s USING TIMESTAMP 10 SET m['x'] = 3, m['y'] = 1 WHERE id = 1");
        flush();
        execute("UPDATE %s USING TIMESTAMP 10 SET m['x'] = 1, m['y'] = 2 WHERE id = 1");
        flush();
        assertRows(execute("SELECT m FROM %s WHERE id = 1"), row(map("x", 3, "y", 2)));
        assertRows(search("{\"sort\": {\"m.x\": 1, \"m.y\": 1}}"), row(1));
    }

    @Test
    public void testSortByTwoFieldsAfterDeletingOne() throws Throwable
    {
        String type = createType("CREATE TYPE %s (x int, y int)");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, u " + type + ", b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s USING TIMESTAMP 10 SET u.x = 1, u.y = 2 WHERE id = 1");
        flush();
        execute("UPDATE %s USING TIMESTAMP 20 SET b = 1 WHERE id = 1");
        flush();
        execute("DELETE u.x FROM %s USING TIMESTAMP 10 WHERE id = 1");
        assertRows(execute("SELECT u.x, u.y FROM %s WHERE id = 1"), row(null, 2));
        assertRows(search("{\"sort\": {\"u.x\": 1, \"u.y\": 1}}"), row(1));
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
                    "z " + type + ", q frozen<" + type + ">, r frozen<list<date>>, j list<timestamp>, c tuple<date, inet, time, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a, t, s, i, b, v, d, f, g, o, w, u, n, e, y, m, x, l, k, h, p, z, q, r, j, c) VALUES ('1', 'text', -1, 2, -3, 9007199254740993, 12345678901234567890, 1.10, " +
                "0.1, 1e300, true, '2020-01-02T03:04:05Z', 123E4567-e89b-12d3-a456-426614174000, 50554d6e-29bb-11e5-b345-feff819cdc9f, '10.0.0.1', '2020-02-03', '10:11:12', 0xCAFE, " +
                "[7, 8], {123e4567-e89b-12d3-a456-426614174000}, {'a.b': 0.7}, (4, 'four'), {street: 'Main', number: 5}, {street: 'Side', number: 6}, ['2021-01-01'], ['2020-01-02T03:04:05Z'], ('2020-02-03', '10.0.0.1', '10:11:12', 7))");
        execute("INSERT INTO %s (id, g, f, i) VALUES ('2', NaN, Infinity, 5)");
        beforeAndAfterFlush(() -> {
            for (String filter : new String[]{ "'a': 'text'", "'t': -1", "'s': 2", "'i': {'$lt': 0}", "'b': 9007199254740993", "'v': 12345678901234567890", "'d': 1.1", "'f': 0.1", "'g': 1e300",
                                               "'o': true", "'w': '2020-01-02T03:04:05Z'", "'w': '2020-01-02 03:04:05'", "'w': '2020-01-02T04:04:05+01:00'", "'w': '1577934245000'", "'w': 1577934245000", "'w': {'$date': 1577934245000}", "'w': {'$gt': '2020-01-01'}",
                                               "'u': '123E4567-E89B-12d3-a456-426614174000'", "'u': {'$in': ['123e4567-e89b-12d3-a456-426614174000', '00000000-e89b-12d3-a456-426614174000']}", "'u': {'$uuid': '123e4567-e89b-12d3-a456-426614174000'}", "'u': {'$gt': '103e4567-e89b-12d3-a456-426614174000'}",
                                               "'n': '50554d6e-29bb-11e5-b345-feff819cdc9f'", "'n': {'$uuid': '50554d6e-29bb-11e5-b345-feff819cdc9f'}", "'e': '10.0.0.1'", "'y': '2020-02-03'", "'y': {'$gte': '2020-02-03'}",
                                               "'m': '10:11:12'", "'x': '0xCAFE'", "'l': 8", "'l': [7, 8]", "'l.0': 7", "'k': '123E4567-e89b-12d3-a456-426614174000'",
                                               "'k': ['123E4567-e89b-12d3-a456-426614174000']", "'h.a&.b': 0.7", "'p.1': 'four'", "'c': '2020-02-03'", "'c': '10.0.0.1'", "'c': {'$in': ['10:11:12']}", "'p': [4, 'four']",
                                               "'z.number': 5", "'q.street': 'Side'", "'r': '2021-01-01'", "'a': {'$regexp': 'te.t'}", "'j': '2020-01-02T03:04:05Z'", "'j': {'$size': 1}" })
                assertRows(search("{\"filter\": {" + filter.replace('\'', '"') + "}}"), row("1"));
            assertRows(search("{\"filter\": {\"g\": {\"$exists\": true}, \"f\": {\"$exists\": true}, \"i\": 5}}"), row("2"));
            assertRows(search("{\"filter\": {\"$not\": {\"j\": {\"$elemMatch\": {\"$gte\": \"2021-01-01\", \"$lt\": 1700000000000}}}, \"i\": {\"$lt\": 0}}}"), row("1"));
        });
        for (String filter : new String[]{ "'u': 'no uuid'", "'n': '123e4567-e89b-42d3-a456-426614174000'", "'n': {'$uuid': '123e4567-e89b-42d3-a456-426614174000'}", "'e': 'example.com'", "'y': {'$lt': 'no date'}", "'w': 'now'", "'x': 'cafe'", "'x': '0x\u20ac0'", "'u': {'$in': ['123e4567-e89b-12d3-a456-426614174000', 'other']}",
                                           "'y': 5", "'m': {'$gt': 5}", "'e': 1.5", "'u': 1", "'y': true", "'r': 5", "'y': '123e4567-e89b-12d3-a456-426614174000'" })
            assertInvalidMessage("Not a value of the type", "SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": {" + filter.replace('\'', '"') + "}}");
        assertInvalidMessage("Not a value of the type", "SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"query\":{\"range\":{\"j\":{\"gt\":\"no date\"}}}}");
    }

    /**
     * Sorts and ranges have the order of the CQL type.
     */
    @Test
    public void testOrderOfTypes() throws Throwable
    {
        Random random = new Random(7);
        Map<AbstractType<?>, Supplier<ByteBuffer>> values = new LinkedHashMap<>();
        values.put(UUIDType.instance, () -> UUIDType.instance.decompose(uuid(random, random.nextBoolean() ? 1 : 4)));
        values.put(TimeUUIDType.instance, () -> UUIDType.instance.decompose(uuid(random, 1)));
        values.put(ByteType.instance, () -> ByteType.instance.decompose((byte) random.nextInt()));
        values.put(ShortType.instance, () -> ShortType.instance.decompose((short) random.nextInt()));
        values.put(Int32Type.instance, () -> Int32Type.instance.decompose(random.nextInt()));
        values.put(LongType.instance, () -> LongType.instance.decompose(random.nextLong()));
        values.put(IntegerType.instance, () -> IntegerType.instance.decompose(BigInteger.valueOf(random.nextLong())));
        values.put(DecimalType.instance, () -> DecimalType.instance.decompose(BigDecimal.valueOf(random.nextInt(), 2)));
        values.put(FloatType.instance, () -> FloatType.instance.decompose((float) number(random)));
        values.put(DoubleType.instance, () -> DoubleType.instance.decompose(number(random)));
        values.put(BooleanType.instance, () -> BooleanType.instance.decompose(random.nextBoolean()));
        values.put(TimestampType.instance, () -> LongType.instance.decompose((long) random.nextInt() * 1000));
        // years with a sign, of four digits and of more
        values.put(SimpleDateType.instance, () -> SimpleDateType.instance.decompose(Integer.MIN_VALUE + random.nextInt() / 500));
        values.put(InetAddressType.instance, () -> ByteBuffer.wrap(address(random)));
        values.put(TimeType.instance, () -> TimeType.instance.decompose(random.nextInt() & Integer.MAX_VALUE | (long) random.nextInt(20_000) << 32));
        values.put(UTF8Type.instance, () -> UTF8Type.instance.decompose(text(random, "aB\u00e9\uffee\ud83d\ude00")));
        values.put(AsciiType.instance, () -> AsciiType.instance.decompose(text(random, "aBcD ~")));
        values.put(BytesType.instance, () -> ByteBuffer.wrap(UTF8Type.instance.decompose(text(random, "\u0000a\u00e9\uffee")).array()));

        for (Map.Entry<AbstractType<?>, Supplier<ByteBuffer>> entry : values.entrySet())
        {
            AbstractType<?> type = entry.getKey();
            createTable("CREATE TABLE %s (id int PRIMARY KEY, v " + type.asCQL3Type() + ')');
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            String select = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 100";
            List<ByteBuffer> written = new ArrayList<>();
            for (int id = 0; id < 60; id++)
            {
                written.add(type.allowsEmpty() && random.nextInt(20) == 0 ? ByteBufferUtil.EMPTY_BYTE_BUFFER : entry.getValue().get());
                execute("INSERT INTO %s (id, v) VALUES (?, ?)", id, written.get(id));
            }
            beforeAndAfterFlush(() -> {
                ByteBuffer previous = null;
                UntypedResultSet sorted = execute(select, "{\"sort\": {\"v\": 1}}");
                assertThat(sorted.stream().map(row -> row.getInt("id"))).hasSize(written.size()).doesNotHaveDuplicates();
                for (UntypedResultSet.Row row : sorted)
                {
                    ByteBuffer value = written.get(row.getInt("id"));
                    if (previous != null)
                        assertThat(type.compare(previous, value)).as("%s: %s, %s", type, type.getString(previous), type.getString(value)).isNotPositive();
                    previous = value;
                }
                for (ByteBuffer bound : written.subList(0, 10))
                {
                    if (!bound.hasRemaining() && !(type instanceof StringType || type instanceof BytesType))
                        continue;
                    for (boolean isGreater : new boolean[]{ true, false })
                    {
                        Set<Integer> expected = new HashSet<>();
                        for (int id = 0; id < written.size(); id++)
                        {
                            // an empty value is a missing one
                            boolean hasValue = written.get(id).hasRemaining() || type instanceof StringType || type instanceof BytesType;
                            int order = type.compare(written.get(id), bound);
                            if (hasValue && (isGreater ? order > 0 : order < 0))
                                expected.add(id);
                        }
                        Set<Integer> found = new HashSet<>();
                        for (UntypedResultSet.Row row : execute(select, "{\"filter\": {\"v\": {\"" + (isGreater ? "$gt" : "$lt") + "\": " + literal(type, bound) + "}}}"))
                            found.add(row.getInt("id"));
                        assertThat(found).as("%s, %s %s", type, isGreater ? "after" : "before", type.getString(bound)).isEqualTo(expected);
                    }
                }
            });
        }
    }

    @Test
    public void testAddressesOfBothVersions() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, e inet)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        String[] ordered = { "::1", "10.0.0.2", "10.0.0.10", "10.0.1.0", "2001:db8::1", "2001:db8::a", "192.168.0.1", "fe80::1" };
        for (int id = 0; id < ordered.length; id++)
            execute("INSERT INTO %s (id, e) VALUES (?, ?)", id, InetAddresses.forString(ordered[id]));
        beforeAndAfterFlush(() -> {
            assertRows(search("{\"sort\": {\"e\": 1}}"), row(0), row(1), row(2), row(3), row(4), row(5), row(6), row(7));
            assertRows(search("{\"filter\": {\"e\": {\"$gte\": \"10.0.0.0\", \"$lte\": \"10.0.0.255\"}}, \"sort\": {\"e\": -1}}"), row(2), row(1));
            assertRows(search("{\"filter\": {\"e\": {\"$gt\": \"10.0.0.10\", \"$lt\": \"192.168.0.1\"}}, \"sort\": {\"e\": 1}}"), row(3), row(4), row(5));
            assertRows(search("{\"filter\": {\"e\": \"2001:0DB8:0::a\"}}"), row(5));
        });
    }

    @Test
    public void testNumbersOutsideOfJson() throws Throwable
    {
        for (String type : new String[]{ "float", "double" })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, v " + type + ", l list<" + type + ">)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            String[] values = { "-Infinity", "-0.0", "0", "5", "Infinity", "NaN" };
            for (int id = 0; id < values.length; id++)
                execute("INSERT INTO %s (id, v, l) VALUES (" + id + ", " + values[id] + ", [" + values[id] + "])");
            beforeAndAfterFlush(() -> {
                assertRowsIgnoringOrder(search("{\"filter\": {\"v\": 0}}"), row(1), row(2));
                assertRowsIgnoringOrder(search("{\"filter\": {\"v\": -0.0}}"), row(1), row(2));
                assertRowsIgnoringOrder(search("{\"filter\": {\"v\": {\"$gt\": -0.0}}}"), row(3), row(4), row(5));
                assertRows(search("{\"filter\": {\"v\": {\"$lt\": 0}}}"), row(0));
                assertRows(search("{\"filter\": {\"v\": \"NaN\"}}"), row(5));
                assertRowsIgnoringOrder(search("{\"filter\": {\"v\": {\"$lt\": \"NaN\"}}}"), row(0), row(1), row(2), row(3), row(4));
                assertRowsIgnoringOrder(search("{\"filter\": {\"v\": {\"$gt\": \"-Infinity\"}}}"), row(1), row(2), row(3), row(4), row(5));
                assertRowsIgnoringOrder(search("{\"filter\": {\"v\": {\"$gte\": \"Infinity\"}}}"), row(4), row(5));
                assertRows(search("{\"filter\": {\"v\": {\"$gt\": \"NaN\"}}}"));
                assertRows(search("{\"filter\": {\"l\": \"-Infinity\"}}"), row(0));
                assertRows(search("{\"filter\": {\"l\": [\"NaN\"]}}"), row(5));
                assertRowsIgnoringOrder(search("{\"filter\": {\"v\": {\"$in\": [\"Infinity\", 5]}}}"), row(3), row(4));
            });
            // 2^60, whose shortest text as a double is another whole number
            execute("INSERT INTO %s (id, v) VALUES (6, 1152921504606846976)");
            for (String number : new String[]{ "1152921504606846976", "1.15292150460684698E18" })
                assertRows(search("{\"filter\": {\"v\": " + number + "}}"), row(6));
        }
    }

    @Test
    public void testPatternsNeedText() throws Throwable
    {
        String withText = createType("CREATE TYPE %s (number int, name text)");
        String withoutText = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, e inet, y date, m time, u uuid, i int, x blob, t text, l list<date>, k set<text>, w vector<float, 2>, f " + withText + ", g " + withoutText + ", n map<text, text>, " +
                    "p tuple<date, inet>, o tuple<int, text>, a map<text, date>, b list<frozen<list<text>>>)");
        String create = "CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'";
        for (String option : new String[]{ "text_paths", "pattern_paths" })
        {
            assertInvalidMessage("A path in " + option + " needs a text, unlike 'e' in a column of the type inet", create + " WITH OPTIONS = {'" + option + "': 't, e'}");
            assertInvalidMessage("The table has no column for the path 'other' in " + option, create + " WITH OPTIONS = {'" + option + "': 'other'}");
            assertInvalidMessage("unlike 'w' in a column of the type vector<float, 2>", create + " WITH OPTIONS = {'" + option + "': 'w'}");
            assertInvalidMessage("unlike 'f.none' in a column of the type", create + " WITH OPTIONS = {'" + option + "': 'f.none'}");
            assertInvalidMessage("A path in " + option + " needs a text, unlike 'l' in a column of the type list<date>", create + " WITH OPTIONS = {'" + option + "': 'l'}");
        }
        for (String path : new String[]{ "g.*", "a.*" })
            assertInvalidMessage("A path in text_paths needs a text, unlike '" + path + "' in a column of the type", create + " WITH OPTIONS = {'text_paths': '" + path + "'}");
        index = createIndex(create + " WITH OPTIONS = {'text_paths': 'f.*, n.*, k'}");
        for (String[] column : new String[][]{ { "e", "inet" }, { "y", "date" }, { "m", "time" }, { "u", "uuid" }, { "i", "int" }, { "l", "date" }, { "l.0", "date" },
                                               { "p", "tuple<date, inet>" }, { "p.1", "inet" }, { "a", "map<text, date>" }, { "a.x", "date" }, { "b", "frozen<list<text>>" } })
        {
            for (String operator : new String[]{ "\"wildcard\":{\"%s\":\"1*\"}", "\"fuzzy\":{\"%s\":\"1\"}", "\"regexp\":{\"%s\":\"1.*\"}" })
            {
                String condition = "{" + String.format(operator, column[0]) + "}";
                for (String group : List.of("filter", "must_not"))
                    assertInvalidMessage("The operator needs a text, not a value of the type " + column[1] + ". Use an equality or a range",
                                         "SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"query\":{\"bool\":{\"" + group + "\":" + condition + "}}}");
            }
        }
        execute("INSERT INTO %s (id, x, t, k, o) VALUES (1, 0xcafe, 'text', {'text'}, (5, 'text'))");
        for (String column : new String[]{ "x\": {\"$like\": \"0xca%\"}", "t\": {\"$like\": \"te%\"}", "k\": {\"$like\": \"te%\"}", "o\": {\"$like\": \"te%\"}",
                                             "x\": {\"$regexp\": \"0xca.*\"}", "t\": {\"$regexp\": \"te.t\"}", "k\": {\"$regexp\": \"te.*\"}", "o\": {\"$regexp\": \"te.*\"}" })
            assertRows(search("{\"filter\": {\"" + column + "}}"), row(1));
    }

    /**
     * The forms of {@code uuid} and {@code timeuuid} are different for the same UUID.
     */
    @Test
    public void testUuidsInContainers() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, t tuple<timeuuid, int>, l list<frozen<map<text, timeuuid>>>, e list<frozen<tuple<timeuuid, uuid>>>, m tuple<timeuuid, uuid>, n tuple<int, frozen<list<timestamp>>>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        String[] ids = { "00000000-0000-1000-8080-808080808080", "00000000-0000-1000-0000-000000000000" };
        for (int id = 0; id < ids.length; id++)
        {
            String uuid = ids[id];
            execute("INSERT INTO %s (id, t, l, e, m) VALUES (" + id + ", (" + uuid + ", 5), [{'x': " + uuid + "}], [(" + uuid + ", " + uuid + ")], (" + uuid + ", " + uuid + "))");
        }
        execute("INSERT INTO %s (id, n) VALUES (3, (5, [123]))");
        // the type doesn't look at the fields of a tuple in bytes
        execute("INSERT INTO %s (id, t) VALUES (2, 0x00000010000000000000400000000000000000000000000400000005)");
        beforeAndAfterFlush(() -> {
            for (int id = 0; id < ids.length; id++)
            {
                for (String uuid : new String[]{ "\"" + ids[id] + "\"", "{\"$uuid\": \"" + ids[id] + "\"}" })
                {
                    for (String filter : new String[]{ "\"t\": " + uuid, "\"t\": {\"$in\": [" + uuid + "]}", "\"t\": {\"$all\": [" + uuid + ", 5]}",
                                                       "\"t\": {\"$elemMatch\": {\"$gte\": " + uuid + ", \"$lte\": " + uuid + "}}", "\"t.0\": " + uuid, "\"t\": [" + uuid + ", 5]",
                                                       "\"l\": {\"$all\": [{\"x\": " + uuid + "}]}", "\"l\": [{\"x\": " + uuid + "}]",
                                                       "\"e\": {\"$all\": [[" + uuid + ", " + uuid + "]]}", "\"e\": [[" + uuid + ", " + uuid + "]]", "\"m.1\": " + uuid })
                        assertRows(search("{\"filter\": {" + filter + "}}"), row(id));
                }
            }
            assertRowsIgnoringOrder(search("{\"filter\": {\"t.1\": 5}}"), row(0), row(1), row(2));
            for (String filter : new String[]{ "{\"$all\": [[123]]}", "{\"$all\": [[\"1970-01-01T00:00:00.123Z\"], 5]}", "[5, [123]]" })
                assertRows(search("{\"filter\": {\"n\": " + filter + "}}"), row(3));
        });
        assertInvalidMessage("The value isn't the same in all fields", "SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": {\"m\": \"" + ids[0] + "\"}}");
    }

    /**
     * Some have the same time.
     */
    private static UUID uuid(Random random, int version)
    {
        return new UUID((long) random.nextInt(3) << 62 | (long) random.nextInt(3) << 16 | version << 12 | random.nextInt(3), random.nextLong());
    }

    private static double number(Random random)
    {
        switch (random.nextInt(8))
        {
            case 0:
                return Double.NaN;
            case 1:
                return Double.POSITIVE_INFINITY;
            case 2:
                return Double.NEGATIVE_INFINITY;
            case 3:
                return random.nextInt(5);
            default:
                return random.nextGaussian();
        }
    }

    /**
     * One of IPv4 or IPv6, with bytes that the form of the type escapes.
     */
    private static byte[] address(Random random)
    {
        byte[] address = new byte[random.nextBoolean() ? 4 : 16];
        for (int i = 0; i < address.length; i++)
            address[i] = (byte) (random.nextInt(3) == 0 ? random.nextInt() : random.nextInt(3) - 1);
        return address;
    }

    private static String text(Random random, String characters)
    {
        int[] codePoints = characters.codePoints().toArray();
        StringBuilder text = new StringBuilder();
        for (int length = random.nextInt(6); length > 0; length--)
            text.appendCodePoint(codePoints[random.nextInt(codePoints.length)]);
        return text.toString();
    }

    private static String literal(AbstractType<?> type, ByteBuffer value)
    {
        if (type instanceof TimestampType)
            return Long.toString(LongType.instance.compose(value));
        String text = type.getString(value);
        if ((type instanceof NumberType || type instanceof BooleanType) && !text.equals("NaN") && !text.endsWith("Infinity"))
            return text;
        return (type instanceof BytesType ? "\"0x" : "\"") + text + '"';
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
    public void testTypesOfTheKey() throws Throwable
    {
        for (String name : new String[]{ "id", "\"_id\"" })
        {
            String path = name.replace("\"", "");
            for (String[] type : new String[][]{ { "inet", "10.0.0.1", "10.0.0.2" }, { "date", "2020-01-02", "2020-01-03" }, { "time", "10:11:12", "10:11:13" } })
            {
                createTable("CREATE TABLE %s (" + name + ' ' + type[0] + " PRIMARY KEY, a int)");
                disableCompaction();
                index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
                execute("INSERT INTO %s (" + name + ", a) VALUES ('" + type[1] + "', 1)");
                execute("INSERT INTO %s (" + name + ", a) VALUES ('" + type[2] + "', 2)");
                String select = "SELECT a FROM %s WHERE expr(" + index + ", ?) LIMIT 10";
                beforeAndAfterFlush(() -> {
                    assertRows(execute(select, "{\"filter\": {\"" + path + "\": \"" + type[1] + "\"}}"), row(1));
                    assertRows(execute(select, "{\"filter\": {\"" + path + "\": {\"$in\": [\"" + type[1] + "\"]}}}"), row(1));
                    assertRows(execute(select, "{\"filter\": {\"" + path + "\": {\"$ne\": \"" + type[1] + "\"}}}"), row(2));
                });
            }
        }
        for (String type : new String[]{ "float", "double" })
        {
            createTable("CREATE TABLE %s (id " + type + " PRIMARY KEY, a int)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            execute("INSERT INTO %s (id, a) VALUES (Infinity, 1)");
            execute("INSERT INTO %s (id, a) VALUES (1.5, 2)");
            String select = "SELECT a FROM %s WHERE expr(" + index + ", ?) LIMIT 10";
            beforeAndAfterFlush(() -> {
                assertRows(execute(select, "{\"filter\": {\"id\": \"Infinity\"}}"), row(1));
                assertRows(execute(select, "{\"filter\": {\"id\": {\"$lt\": \"Infinity\"}}}"), row(2));
            });
        }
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
     * What a sort finds out about the rows in memory is used by the next ones, which can have begun before.
     */
    @Test
    public void testStoppedSearchLeavesNothingBehind() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        AbstractBounds<PartitionPosition> shard = table.localRangeSplits(AbstractShardedMemtable.getDefaultShardCount()).getBounds(0);
        List<Integer> ids = new ArrayList<>();
        for (int id = 0; ids.size() < 1700; id++)
        {
            if (shard.contains(table.decorateKey(ByteBufferUtil.bytes(id))))
                ids.add(id);
        }
        for (int id : ids)
            execute("INSERT INTO %s (id, a) VALUES (?, 1)", id);
        flush();
        for (int id : ids.subList(0, 500))
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);

        String sort = "SELECT id FROM %s WHERE expr(" + index + ", '{\"sort\": {\"a\": 1}}') LIMIT 5";
        JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        group.withoutPlace.get(new PartsWithoutPlace.Sort(List.of("a"), false)).want();
        group.findSkippedParts();
        Util.spinAssertEquals(true, () -> group.withoutPlace.get(new PartsWithoutPlace.Sort(List.of("a"), false)).lists() != null, 30);
        Injections.Barrier barrier = Injections.newBarrier("hold_first_sort", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(DividedRows.class.getName()).onMethod("skippedParts").atEntry())
                                               .build();
        Injections.inject(barrier);
        try
        {
            CompletableFuture<UntypedResultSet> first = CompletableFuture.supplyAsync(() -> executeFormattedQuery(formatQuery(sort)));
            Util.spinAssertEquals(1L, barrier::getCount, 15);
            barrier.disable();
            for (int id : ids.subList(500, ids.size()))
                execute("UPDATE %s SET b = 1 WHERE id = ?", id);

            lookUps.set(0);
            Injection stop = Injections.newCustom("stop_at_second_batch")
                                       .add(InvokePointBuilder.newInvokePoint().onClass(DividedRows.class.getName()).onMethod("matchingParts").atEntry())
                                       .add(ActionBuilder.newActionBuilder()
                                                         .conditions().when(Expression.expr(RowIndexTest.class.getName()).method("isSecondLookUp").args())
                                                         .actions().doThrow(RuntimeException.class, Expression.quote("stopped")))
                                       .build();
            Injections.inject(stop);
            assertThatThrownBy(() -> execute(sort)).isInstanceOf(ReadFailureException.class);
            stop.disable();
            assertThat(execute(sort)).hasSize(5);
            barrier.countDown();
            assertThat(first.get(1, TimeUnit.MINUTES)).hasSize(5);
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    private static final AtomicInteger lookUps = new AtomicInteger();

    /**
     * The rows in memory are looked up some at a time.
     */
    public static boolean isSecondLookUp()
    {
        return lookUps.incrementAndGet() == 2;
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
                assertThat(executeNetWithPaging(select + "{\"query\":{\"bool\":{\"filter\":{\"match\":{\"title\":\"red\"}}}}}')", pageSize).all()).hasSize(10);
                assertThat(executeNetWithPaging(select + "{\"sort\": {\"votes\": 1}}') LIMIT 20", pageSize).all()).extracting(row -> row.getInt(0)).startsWith(19, 18, 17).hasSize(20);
                assertThat(executeNetWithPaging(select + "{\"filter\": {\"_id\": {\"$nin\": [1, 2]}}}')", pageSize).all()).hasSize(18);
            }
            assertThat(execute("SELECT score() AS s FROM %s WHERE expr(" + index + ", '{\"query\":{\"match\":{\"title\":\"red\"}}}') LIMIT 1").one().getFloat("s")).isPositive();
        });
    }

    /**
     * No part of a row matches alone, or one matches that isn't the whole row.
     */
    @Test
    public void testRowsInSeveralSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, title text, body text, tags set<text>, list list<int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body, tags'}");
        execute("INSERT INTO %s (id, a, title, tags, list) VALUES (1, 1, 'red fox', {'one'}, [10, 20])");
        execute("INSERT INTO %s (id, a, b, title) VALUES (2, 1, 1, 'red dog')");
        flush();
        execute("UPDATE %s SET b = 2, body = 'blue', tags = tags + {'two'} WHERE id = 1");
        execute("UPDATE %s SET list = [5] + list WHERE id = 1");
        flush();
        execute("UPDATE %s SET b = 3 WHERE id = 2");
        beforeAndAfterFlush(this::checkRowsInParts);
        compact();
        checkRowsInParts();
    }

    private void checkRowsInParts() throws Throwable
    {
        assertRows(search("{\"filter\": {\"a\": 1, \"b\": 2}}"), row(1));
        assertRows(search("{\"filter\": {\"a\": 1, \"b\": 1}}"));
        assertRows(search("{\"filter\": {\"a\": 1, \"b\": {\"$ne\": 2}}}"), row(2));
        assertRows(search("{\"filter\": {\"b\": {\"$exists\": false}}}"));
        assertRows(search("{\"filter\": {\"title\": {\"$match\": \"fox\"}, \"body\": {\"$match\": \"blue\"}}}"), row(1));
        assertRows(search("{\"filter\": {\"tags\": {\"$match\": \"one two\"}}}"), row(1));
        assertRows(search("{\"filter\": {\"tags\": {\"$size\": 2}}}"), row(1));
        assertRows(search("{\"filter\": {\"tags\": [\"one\", \"two\"]}}"), row(1));
        assertRows(search("{\"filter\": {\"tags\": {\"$regexp\": \"t.o\"}, \"title\": {\"$regexp\": \".*fox\"}}}"), row(1));
        assertRows(search("{\"filter\": {\"list.1\": 10}}"), row(1));
        assertRows(search("{\"filter\": {\"list.0\": 10}}"));
        assertRows(search("{\"filter\": {\"a\": 1}, \"sort\": {\"b\": -1}}"), row(2), row(1));
        assertRows(search("{\"sort\": {\"$search\": {\"query\": \"blue red\", \"path\": [\"title\", \"body\"], \"matchCriteria\": \"all\"}}}"), row(1));
    }

    /**
     * A search takes few of them, without the memory for all.
     */
    @Test
    public void testAllRowsInSeveralSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, title text, body text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        int rows = 10_000;
        for (int id = 0; id < rows; id++)
            execute("INSERT INTO %s (id, a, b, title, body) VALUES (?, ?, ?, ?, 'fox')", id, id % 100, id, id == 77 ? "red" : "blue");
        flush();
        for (int id = 0; id < rows; id++)
            execute("UPDATE %s SET b = ? WHERE id = ?", rows - id, id);
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "8MiB"))
        {
            beforeAndAfterFlush(() -> {
                assertRows(search("{\"filter\": {\"b\": 100}}"), row(rows - 100));
                assertRows(search("{\"filter\": {\"b\": 100, \"a\": 1}}"));
                assertRows(search("{\"filter\": {\"a\": 7, \"b\": {\"$lt\": 200}}, \"sort\": {\"b\": 1}}"), row(9907), row(9807));
                assertThat(search("{\"filter\": {\"a\": 7}, \"sort\": {\"b\": -1}}").stream().map(row -> row.getInt("id"))).startsWith(7, 107);
                assertRows(search("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": [\"title\", \"body\"]}}}"), row(77));
            });
        }
    }

    /**
     * The part with the values has a place that the row no longer has, and the other part has no value.
     */
    @Test
    public void testSortByListWithDeletedElement() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, b int, list list<int>, tags set<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, list, tags) VALUES (1, [10, 30], {'a', 'c'})");
        execute("INSERT INTO %s (id, list, tags) VALUES (2, [20], {'b'})");
        execute("INSERT INTO %s (id, list, tags) VALUES (3, [40], {'d'})");
        flush();
        execute("DELETE list[0] FROM %s WHERE id = 1");
        execute("UPDATE %s SET tags = tags - {'a'} WHERE id = 1");
        // not in the order, though it is in several parts
        execute("UPDATE %s SET b = 1 WHERE id = 3");
        beforeAndAfterFlushAndCompaction(() -> {
            for (String path : new String[]{ "list.0", "tags.0" })
            {
                assertRows(search("{\"sort\": {\"" + path + "\": 1}}"), row(2), row(1), row(3));
                assertRows(search("{\"sort\": {\"" + path + "\": -1}}"), row(3), row(1), row(2));
            }
        });
    }

    /**
     * The compacted SSTable has a deletion that is older than the rest of its row.
     */
    @Test
    public void testSortAfterCompactionOfDeletion() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, b int, tags set<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s USING TIMESTAMP 10 SET tags = tags + {'a'} WHERE id = 1");
        execute("UPDATE %s USING TIMESTAMP 30 SET tags = tags + {'c'} WHERE id = 1");
        execute("UPDATE %s USING TIMESTAMP 30 SET tags = tags + {'b'} WHERE id = 2");
        flush();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Set<SSTableReader> values = Set.copyOf(table.getLiveSSTables());
        execute("DELETE tags FROM %s USING TIMESTAMP 20 WHERE id = 1");
        flush();
        execute("UPDATE %s USING TIMESTAMP 40 SET b = 1 WHERE id = 1");
        flush();
        List<Descriptor> others = new ArrayList<>();
        for (SSTableReader sstable : table.getLiveSSTables())
        {
            if (!values.contains(sstable))
                others.add(sstable.descriptor);
        }
        assertRows(search("{\"sort\": {\"tags.0\": 1}}"), row(2), row(1));
        FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(table, others, CompactionManager.NO_GC));
        assertThat(table.getLiveSSTables()).hasSize(2);
        assertRows(search("{\"sort\": {\"tags.0\": 1}}"), row(2), row(1));
    }

    @Test
    public void testRankedSearchWithDeletedText() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, title text, body text, tags set<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body, tags'}");
        execute("INSERT INTO %s (id, title, body, tags) VALUES (1, 'blue red fox dog', 'blue', {'blue', 'blue green'})");
        execute("INSERT INTO %s (id, title, body, tags) VALUES (2, 'red', 'red', {'red'})");
        // with a column of the same part that is newer than the deletion
        execute("UPDATE %s USING TIMESTAMP 10 SET body = 'lilac' WHERE id = 3");
        execute("UPDATE %s USING TIMESTAMP 30 SET title = 'a lilac in the garden' WHERE id = 3");
        execute("UPDATE %s USING TIMESTAMP 10 SET body = 'rose' WHERE id = 4");
        execute("UPDATE %s USING TIMESTAMP 30 SET title = 'a rose in the garden' WHERE id = 4");
        flush();
        execute("DELETE body FROM %s WHERE id = 1");
        execute("UPDATE %s SET tags = tags - {'blue'} WHERE id = 1");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 3");
        execute("INSERT INTO %s (id, tags) VALUES (3, {'other'})");
        // the same with the deletion at the end
        execute("INSERT INTO %s (id, tags) VALUES (4, {'more'})");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 4");
        beforeAndAfterFlushAndCompaction(() -> {
            assertRows(search("{\"sort\": {\"$search\": {\"query\": \"blue\", \"path\": [\"title\", \"body\"]}}}"), row(1));
            assertRows(search("{\"sort\": {\"$search\": {\"query\": \"blue\", \"path\": \"tags\"}}}"), row(1));
            assertRows(search("{\"sort\": {\"$search\": {\"query\": \"lilac\", \"path\": [\"title\", \"body\"]}}}"), row(3));
            assertRows(search("{\"filter\": {\"tags\": \"other\"}, \"sort\": {\"$search\": {\"query\": \"lilac\", \"path\": [\"title\", \"body\"]}}}"), row(3));
            assertRows(search("{\"sort\": {\"$search\": {\"query\": \"rose\", \"path\": [\"title\", \"body\"]}}}"), row(4));
            assertRows(search("{\"filter\": {\"tags\": \"more\"}, \"sort\": {\"$search\": {\"query\": \"rose\", \"path\": [\"title\", \"body\"]}}}"), row(4));
        });
    }

    private void beforeAndAfterFlushAndCompaction(CheckedFunction check) throws Throwable
    {
        beforeAndAfterFlush(check);
        compact();
        check.apply();
    }

    /**
     * With "best_fields" all words have to be in one of the columns, whose texts can come from different parts.
     */
    @Test
    public void testAllWordsInOneColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, title text, body text, a int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        execute("INSERT INTO %s (id, title) VALUES (1, 'red')");
        execute("INSERT INTO %s (id, title) VALUES (2, 'red fox')");
        execute("INSERT INTO %s (id, title) VALUES (3, 'blue')");
        execute("INSERT INTO %s (id, title) VALUES (4, 'red fox')");
        flush();
        execute("UPDATE %s SET body = 'fox' WHERE id = 1");
        execute("UPDATE %s SET a = 1 WHERE id = 2");
        execute("UPDATE %s SET body = 'fox red' WHERE id = 3");
        execute("UPDATE %s SET body = 'red fox' WHERE id = 4");
        beforeAndAfterFlushAndCompaction(() -> {
            for (String type : new String[]{ "best_fields", "most_fields" })
            {
                String search = "{\"sort\": {\"$search\": {\"query\": \"red fox\", \"path\": [\"title\", \"body\"], \"type\": \"" + type + "\", \"matchCriteria\": \"all\"}}}";
                assertRowsIgnoringOrder(search(search), row(2), row(3), row(4));
                assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", search), row(3L));
            }
            // with most_fields the row that has both words in both columns ranks first
            assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1",
                                          "{\"sort\": {\"$search\": {\"query\": \"red fox\", \"path\": [\"title\", \"body\"], \"type\": \"most_fields\", \"matchCriteria\": \"all\"}}}").one().getInt("id"))
            .isEqualTo(4);
        });
    }

    /**
     * A new value of a frozen collection takes the place of the old one without a deletion, and can lack what that one has.
     */
    @Test
    public void testPathsInReplacedValues() throws Throwable
    {
        String type = createType("CREATE TYPE %s (x int, y int)");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, m frozen<map<text, int>>, l frozen<list<int>>, t tuple<int, int>, u frozen<" + type + ">, n map<text, frozen<map<text, int>>>, a int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, m, l, t, u, n) VALUES (1, {'x': 1, 'y': 1}, [1, 2], (1, 2), {x: 1, y: 2}, {'k': {'x': 1, 'y': 1}})");
        execute("INSERT INTO %s (id, m, l, t, u, n) VALUES (2, {'x': 1, 'y': 1}, [1, 2], (1, 2), {x: 1, y: 2}, {'k': {'x': 1, 'y': 1}})");
        flush();
        execute("UPDATE %s SET m = {'x': 2}, l = [2], t = (2, null), u = {x: 2}, n['k'] = {'x': 2} WHERE id = 1");
        execute("UPDATE %s SET a = 1 WHERE id = 2");
        beforeAndAfterFlushAndCompaction(() -> {
            for (String column : new String[]{ "m", "l", "t", "u", "n.k" })
            {
                String first = column + (column.equals("l") || column.equals("t") ? ".0" : ".x");
                String second = column + (column.equals("l") || column.equals("t") ? ".1" : ".y");
                String isMissing = "{\"filter\": {\"" + second + "\": " + (column.equals("t") ? "null" : "{\"$exists\": false}") + "}";
                assertRows(search(isMissing + "}"), row(1));
                assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", isMissing + "}"), row(1L));
                // an order is only possible by the first element of an array
                if (second.endsWith(".1"))
                    continue;
                assertRows(search(isMissing + ", \"sort\": {\"" + second + "\": 1}}"), row(1));
                assertRows(search("{\"sort\": {\"" + second + "\": 1}}"), row(1), row(2));
                assertRows(search("{\"sort\": {\"" + second + "\": -1}}"), row(2), row(1));
                assertRows(search("{\"sort\": {\"" + second + "\": 1, \"" + first + "\": 1}}"), row(1), row(2));
                assertRows(search("{\"sort\": {\"" + first + "\": 1, \"" + second + "\": 1}}"), row(2), row(1));
            }
        });
    }

    /**
     * With "missing" a null has the place of a missing value, but it exists.
     */
    @Test
    public void testSortOfNullsWithMissing() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, b int, t tuple<int, int>, l frozen<list<int>>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, b, t, l) VALUES (1, 1, (null, 1), [1, 2])");
        execute("INSERT INTO %s (id, b, t, l) VALUES (2, 1, (null, 1), [1, 2])");
        execute("INSERT INTO %s (id, b, t, l) VALUES (3, 1, (3, 1), [3, 1])");
        flush();
        execute("UPDATE %s SET b = 2 WHERE id = 1");
        beforeAndAfterFlushAndCompaction(() -> {
            assertRowsIgnoringOrder(search("{\"filter\": {\"t.0\": {\"$exists\": true}}}"), row(1), row(2), row(3));
            assertRowsIgnoringOrder(search("{\"filter\": {\"t.0\": null}}"), row(1), row(2));
            assertRows(search("{\"filter\": {\"b\": 2}, \"sort\": {\"t.0\": {\"order\": \"desc\", \"missing\": \"_first\"}}}"), row(1));
            assertRows(search("{\"sort\": {\"t.0\": {\"order\": \"asc\", \"missing\": \"_last\"}, \"l.0\": 1}}"), row(3), row(1), row(2));
            assertRows(search("{\"sort\": {\"t.0\": {\"order\": \"asc\", \"missing\": \"_last\"}}}"), row(3), row(1), row(2));
        });
    }
    @Test
    public void testSortOfNullsInMapWithMissing() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, p tuple<int, int>, m map<text, frozen<tuple<int, int>>>, a int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 1; id <= 5; id++)
            execute("INSERT INTO %s (id, p, m) VALUES (" + id + ", (null, " + id + "), {'k': (null, " + id + ")})");
        execute("INSERT INTO %s (id, p, m) VALUES (10, (10, 10), {'k': (10, 10)})");
        flush();
        for (int id = 1; id <= 5; id++)
            execute("UPDATE %s SET a = 1 WHERE id = ?", id);
        beforeAndAfterFlushAndCompaction(() -> {
            for (String path : new String[]{ "p.0", "m.k.0" })
            {
                assertRowsIgnoringOrder(search("{\"sort\": {\"" + path + "\": {\"order\": \"asc\", \"missing\": \"_last\"}}}"), row(1), row(2), row(3), row(4), row(5), row(10));
                assertRowsIgnoringOrder(search("{\"sort\": {\"" + path + "\": {\"order\": \"asc\", \"missing\": \"_first\"}}}"), row(1), row(2), row(3), row(4), row(5), row(10));
                assertRowsIgnoringOrder(search("{\"sort\": {\"" + path + "\": {\"order\": \"desc\", \"missing\": \"_last\"}}}"), row(1), row(2), row(3), row(4), row(5), row(10));
                assertRowsIgnoringOrder(search("{\"sort\": {\"" + path + "\": {\"order\": \"desc\", \"missing\": \"_first\"}}}"), row(1), row(2), row(3), row(4), row(5), row(10));
                assertRowsIgnoringOrder(search("{\"filter\": {\"" + path + "\": null}, \"sort\": {\"" + path + "\": {\"order\": \"asc\", \"missing\": \"_last\"}}}"), row(1), row(2), row(3), row(4), row(5));
                assertRows(search("{\"sort\": {\"" + path + "\": {\"order\": \"asc\", \"missing\": \"_last\"}, \"id\": 1}}"), row(10), row(1), row(2), row(3), row(4), row(5));
            }
        });
    }

    /**
     * A type can have a value without bytes, which a document has as a missing one.
     */
    @Test
    public void testNewerValuesWithoutBytes() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b double, c timestamp, m map<text, int>, o int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 1; id <= 2; id++)
            execute("INSERT INTO %s (id, a, b, c, m) VALUES (?, 1, 1, 1, {'x': 1, 'y': 1})", id);
        flush();
        execute("UPDATE %s SET a = blobAsInt(0x), b = blobAsDouble(0x), c = blobAsTimestamp(0x), m['x'] = blobAsInt(0x) WHERE id = 1");
        execute("UPDATE %s SET o = 1 WHERE id = 2");
        beforeAndAfterFlushAndCompaction(() -> {
            for (String path : new String[]{ "a", "b", "c", "m.x" })
            {
                assertRows(search("{\"filter\": {\"" + path + "\": {\"$exists\": false}}}"), row(1));
                assertRows(search("{\"filter\": {\"" + path + "\": {\"$exists\": true}}}"), row(2));
                assertRows(search("{\"sort\": {\"" + path + "\": 1}}"), row(1), row(2));
                assertRows(search("{\"sort\": {\"" + path + "\": -1}}"), row(2), row(1));
                assertRows(search("{\"sort\": {\"" + path + "\": 1, \"o\": 1}}"), row(1), row(2));
            }
        });
    }

    /**
     * Values that the index has in another form than others of their type still take the place of an older one.
     */
    @Test
    public void testNewerValuesOfOtherForms() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a text, b double, c varint, l frozen<list<int>>, f frozen<map<text, int>>, o int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'a'}");
        execute("INSERT INTO %s (id, a, b, c, l, f) VALUES (1, 'red', 1, 1, [1], {'x': 1})");
        flush();
        BigInteger wide = BigInteger.TEN.pow(5000);
        String longText = "a".repeat(20000);
        execute("UPDATE %s SET a = '', b = ?, c = ?, l = [], f = {} WHERE id = 1", Double.NaN, wide);
        beforeAndAfterFlushAndCompaction(() -> {
            for (String column : new String[]{ "a", "b", "c", "l", "f" })
            {
                assertRows(search("{\"filter\": {\"" + column + "\": {\"$exists\": true}}}"), row(1));
                assertRows(search("{\"filter\": {\"" + column + "\": {\"$exists\": false}}}"));
                assertRows(search("{\"sort\": {\"" + column + "\": 1}}"), row(1));
                assertRows(search("{\"sort\": {\"" + column + "\": 1, \"o\": 1}}"), row(1));
            }
            assertRows(search("{\"filter\": {\"l.0\": {\"$exists\": false}, \"f.x\": {\"$exists\": false}}}"), row(1));
            assertRows(search("{\"filter\": {\"a\": {\"$match\": \"red\"}}}"));
            assertRows(search("{\"filter\": {\"$not\": {\"a\": {\"$match\": \"red\"}}}}"), row(1));
        });
        execute("UPDATE %s SET a = ? WHERE id = 1", longText);
        beforeAndAfterFlushAndCompaction(() -> {
            assertRows(search("{\"sort\": {\"a\": 1}}"), row(1));
            assertRows(search("{\"sort\": {\"a\": 1, \"o\": 1}}"), row(1));
            assertRows(search("{\"filter\": {\"a\": \"" + longText + "\"}}"), row(1));
        });
    }

    /**
     * The values that give a place can be in one column, and yet in different parts.
     */
    @Test
    public void testSortByEntriesOfOneMap() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, m map<text, int>, o int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s SET m['x'] = 1 WHERE id = 1");
        execute("UPDATE %s SET m['x'] = 1 WHERE id = 2");
        execute("UPDATE %s SET o = 1 WHERE id = 3");
        flush();
        execute("UPDATE %s SET m['y'] = 2 WHERE id = 1");
        execute("UPDATE %s SET o = 2 WHERE id = 3");
        beforeAndAfterFlushAndCompaction(() -> {
            assertRows(search("{\"sort\": {\"m.x\": 1, \"m.y\": 1}}"), row(3), row(2), row(1));
            assertRows(search("{\"sort\": {\"m.x\": -1, \"m.y\": -1}}"), row(1), row(2), row(3));
        });
    }

    /**
     * The words that a row needs can be in columns, or elements of a column, that come from different parts.
     */
    @Test
    public void testNumberOfWordsInParts() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, title text, body text, tags set<text>, a int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body, tags'}");
        execute("INSERT INTO %s (id, title) VALUES (1, 'red')");
        execute("INSERT INTO %s (id, title) VALUES (2, 'red fox')");
        execute("INSERT INTO %s (id, title) VALUES (3, 'blue')");
        execute("INSERT INTO %s (id, title) VALUES (4, 'red')");
        execute("INSERT INTO %s (id, title) VALUES (5, 'red fox blue')");
        execute("INSERT INTO %s (id, tags) VALUES (6, {'red'})");
        flush();
        execute("UPDATE %s SET body = 'fox' WHERE id = 1");
        execute("UPDATE %s SET a = 1 WHERE id = 2");
        execute("UPDATE %s SET body = 'fox red' WHERE id = 3");
        execute("UPDATE %s SET a = 1 WHERE id = 4");
        execute("UPDATE %s SET title = 'red' WHERE id = 5");
        execute("UPDATE %s SET tags = tags + {'fox'} WHERE id = 6");
        beforeAndAfterFlushAndCompaction(() -> {
            assertNumberOfWords("title, body", 1, 1, 2, 3, 4, 5);
            assertNumberOfWords("title, body", 2, 1, 2, 3);
            assertNumberOfWords("title, body", 3, 3);
            assertNumberOfWords("tags", 1, 6);
            assertNumberOfWords("tags", 2, 6);
            assertNumberOfWords("tags", 3);
            assertRowsIgnoringOrder(search("{\"filter\": {\"$not\": {\"title, body\": {\"$match\": {\"query\": \"red fox blue\", \"minimumShouldMatch\": 2}}}}}"), row(4), row(5), row(6));
            // one of the columns has to have both
            for (String type : new String[]{ "best_fields", "most_fields" })
            {
                String search = "{\"sort\": {\"$search\": {\"query\": \"red fox blue\", \"path\": [\"title\", \"body\"], \"type\": \"" + type + "\", \"minimumShouldMatch\": 2}}}";
                assertRowsIgnoringOrder(search(search), row(2), row(3));
                assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", search), row(2L));
            }
        });
    }

    /**
     * An SSTable can have an element with a phrase that a later write takes away, or a text that a later one replaces.
     */
    @Test
    public void testPhrasesInParts() throws Throwable
    {
        for (String option : new String[]{ "", ", 'phrase_paths': ''" })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, title text, tags set<text>, list list<text>, a int)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, tags, list'" + option + '}');
            execute("INSERT INTO %s (id, tags, list) VALUES (1, {'red shoes', 'blue'}, ['red shoes', 'blue'])");
            execute("INSERT INTO %s (id, tags, list) VALUES (2, {'red', 'shoes'}, ['red', 'shoes'])");
            execute("INSERT INTO %s (id, title) VALUES (3, 'red shoes')");
            execute("INSERT INTO %s (id, title) VALUES (4, 'shoes red')");
            execute("INSERT INTO %s (id, title, tags, list) VALUES (5, 'red shoes', {'red shoes'}, ['red shoes'])");
            flush();
            execute("UPDATE %s SET tags = tags - {'red shoes'}, list = list - ['red shoes'] WHERE id = 1");
            execute("UPDATE %s SET tags = tags + {'red shoes'}, list = list + ['red shoes'] WHERE id = 2");
            execute("UPDATE %s SET title = 'shoes red' WHERE id = 3");
            execute("UPDATE %s SET title = 'red shoes' WHERE id = 4");
            execute("UPDATE %s SET a = 1 WHERE id = 5");
            beforeAndAfterFlushAndCompaction(() -> {
                for (String path : new String[]{ "tags", "list" })
                    assertPhrase(path, new int[]{ 2, 5 }, new int[]{ 1, 3, 4 });
                assertPhrase("title", new int[]{ 4, 5 }, new int[]{ 1, 2, 3 });
                assertPhrase("title, tags", new int[]{ 2, 4, 5 }, new int[]{ 1, 3 });
                String ranked = "{\"sort\":{\"$search\":{\"phrase\":\"red shoes\",\"path\":[\"title\",\"tags\"]}}}";
                String query = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10";
                if (option.isEmpty())
                {
                    assertRowsIgnoringOrder(executeSearch(query, ranked), row(2), row(4), row(5));
                    String list = "{\"sort\":{\"$search\":{\"phrase\":\"red shoes\",\"path\":\"list\"}}}";
                    assertThat(searchRows(query, 1, list)).extracting(row -> row.getInt("id")).containsExactly(5, 2);
                }
                else
                    assertThatThrownBy(() -> executeSearch(query, ranked)).hasMessageContaining("phrase_paths");
            });
        }
    }

    private void assertPhrase(String paths, int[] ids, int[] others) throws Throwable
    {
        String phrase = "{\"" + paths + "\": {\"$phrase\": \"red shoes\"}}";
        for (boolean isNegated : new boolean[]{ false, true })
        {
            int[] expected = isNegated ? others : ids;
            Object[][] rows = new Object[expected.length][];
            for (int i = 0; i < expected.length; i++)
                rows[i] = row(expected[i]);
            String filter = "{\"filter\": " + (isNegated ? "{\"$not\": " + phrase + '}' : phrase) + '}';
            assertRowsIgnoringOrder(search(filter), rows);
            assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", filter), row((long) expected.length));
        }
    }

    private long countedFromLists()
    {
        return ((JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next()).queryMetrics.countedFromLists.getCount();
    }

    private void assertCount(long expected, boolean isFromLists, String filter) throws Throwable
    {
        long before = countedFromLists();
        assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}'), row(expected));
        assertThat(countedFromLists() - before).as(filter).isEqualTo(isFromLists ? 1 : 0);
    }

    /**
     * Rows in one source are counted without a read, and the others that may match are read.
     */
    @Test
    public void testCountFromLists() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 100; id++)
            execute("UPDATE %s SET a = ?, b = ? WHERE id = ?", id % 10, id % 2, id);
        assertCount(10, true, "{\"a\": 3}");
        flush();
        assertCount(10, true, "{\"a\": 3}");

        // 3, 13 and 23 lose the value, 4 gets it, 33 is deleted, 43 gets another column, 53 only loses b
        for (int id : new int[]{ 3, 13, 23 })
            execute("UPDATE %s SET a = 4 WHERE id = ?", id);
        execute("UPDATE %s SET a = 3 WHERE id = 4");
        execute("DELETE FROM %s WHERE id = 33");
        execute("UPDATE %s SET c['x'] = 1 WHERE id = 43");
        execute("UPDATE %s SET b = null WHERE id = 53");
        // a value that is replaced in the same memtable
        execute("UPDATE %s SET a = 3 WHERE id = 100");
        execute("UPDATE %s SET a = 4 WHERE id = 100");
        // a row that isn't there
        execute("UPDATE %s SET a = null WHERE id = 200");
        beforeAndAfterFlush(() -> {
            assertCount(7, true, "{\"a\": 3}");
            assertCount(6, true, "{\"a\": 3, \"b\": {\"$exists\": true}}");
            assertCount(1, true, "{\"a\": 3, \"c.x\": 1}");
            assertCount(17, true, "{\"$or\": [{\"a\": 3}, {\"a\": 5}]}");
            assertCount(6, true, "{\"a\": 3, \"c\": {\"$exists\": false}}");
            assertCount(0, true, "{\"a\": {\"$exists\": false}}");
            // the index has the key of the row that isn't there
            assertCount(0, true, "{\"id\": {\"$gt\": 150}}");
            assertCount(0, true, "{\"id\": {\"$gt\": 150}, \"a\": {\"$gte\": 0}}");
            assertCount(93, true, "{\"a\": {\"$ne\": 3}}");
        });
    }

    /**
     * What a count holds depends on how many rows have several parts, not on all rows.
     */
    @Test
    public void testCountOfManyRowsBesideFewWithSeveralParts() throws Throwable
    {
        createRowsInParts(20_000, 2);
        long read = rowsRead();
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "80KiB"))
        {
            assertThat(count("{\"a\": 1}")).isEqualTo(20_000);
            assertThat(rowsRead()).isEqualTo(read);
        }
    }

    private void createRowsInParts(int rows, int withTwoParts) throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < rows; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, 1, ?)", id, id);
        flush();
        for (int id = 0; id < withTwoParts; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, 1, ?)", id, id);
        flush();
    }

    /**
     * Only the rows are read of which something that the filter asks for can have expired.
     */
    @Test
    public void testCountOfRowsThatExpire() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 100; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, id % 10, id % 2);
        for (int id = 100; id < 110; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, 3, 1) USING TTL 10000", id);
        for (int id = 110; id < 120; id++)
        {
            execute("INSERT INTO %s (id, a, b) VALUES (?, 3, 1)", id);
            execute("UPDATE %s USING TTL 40000 SET a = 3 WHERE id = ?", id);
        }
        // a tombstone is older than all that expires
        execute("UPDATE %s SET c = null WHERE id = 0");
        long written = FBUtilities.nowInSeconds();
        beforeAndAfterFlush(() -> {
            assertCount(written, 30, 0, "{\"a\": 3}");
            assertCount(written, 120, 0, "{}");
            // the rows are gone
            assertCount(written + 20_000, 20, 0, "{\"a\": 3}");
            assertCount(written + 20_000, 60, 0, "{\"b\": 1}");
            assertCount(written + 20_000, 90, 0, "{\"a\": {\"$ne\": 3}}");
            assertCount(written + 20_000, 110, 0, "{}");
            // the values, too
            assertCount(written + 60_000, 10, 10, "{\"a\": 3}");
            assertCount(written + 60_000, 60, 0, "{\"b\": 1}");
            assertCount(written + 60_000, 100, 10, "{\"a\": {\"$ne\": 3}}");
            assertCount(written + 60_000, 10, 10, "{\"a\": {\"$exists\": false}}");
            assertCount(written + 60_000, 110, 0, "{}");
        });

        // the first parts of two rows are in the SSTable, and one of them is gone
        execute("UPDATE %s SET c = 1 WHERE id = 3");
        execute("UPDATE %s SET c = 1 WHERE id = 103");
        beforeAndAfterFlush(() -> {
            // the second parts say nothing about the column
            assertCount(written + 20_000, 20, 0, "{\"a\": 3}");
            assertCount(written + 20_000, 1, 1, "{\"b\": 1, \"c\": 1}");
            assertCount(written + 20_000, 111, 1, "{}");
        });
    }

    private void assertCount(long nowInSec, long expected, long reads, String filter)
    {
        QueryState state = new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, nowInSec);
        // the rows of a condition are kept from its second use
        for (int time = 0; time < 3; time++)
        {
            String as = filter + " at " + nowInSec;
            long before = countedFromLists();
            long read = rowsRead();
            assertThat(executeLocalSearch(state, "SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}').one().getLong("count")).as(as).isEqualTo(expected);
            assertThat(countedFromLists() - before).as(as).isOne();
            assertThat(rowsRead() - read).as(as).isEqualTo(reads);
        }
    }

    /**
     * A deletion during a count gives the memtable an older time, at which nothing of the view has expired.
     */
    @Test
    public void testCountDuringADeletion() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 20; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, 3) USING TTL 100000", id);
        long later = FBUtilities.nowInSeconds() + 1000;
        assertThat(countAt(later, "{\"a\": 3}")).isEqualTo(20);
        Injections.Hold count = Injections.newHold("count_has_its_conditions")
                                          .add(InvokePointBuilder.newInvokePoint().onClass(PatternMatches.class.getName()).onMethod("findInAll").atEntry())
                                          .build();
        Injections.inject(count);
        CompletableFuture<Long> counted = CompletableFuture.supplyAsync(() -> countAt(later, "{\"a\": 3}"));
        count.awaitHeld();
        execute("DELETE FROM %s WHERE id = 100");
        count.release();
        assertThat(counted.get(60, TimeUnit.SECONDS)).isEqualTo(20);
    }

    /**
     * The rows get three of these writes in all ways, each in an SSTable of its own. Many lose their last value by a deletion or as it expires.
     */
    @Test
    public void testRowsThatLoseTheirValues() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, c int, d int, s set<int>, v vector<float, 2>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        String ttl = " USING TTL 10000";
        String[] writes = { "UPDATE %s SET a = 1", "UPDATE %s" + ttl + " SET a = 1", "UPDATE %s SET a = null", "UPDATE %s" + ttl + " SET c = 1", "UPDATE %s SET d = 1",
                            "UPDATE %s SET s = s + {1}", "UPDATE %s" + ttl + " SET s = s + {1}", "UPDATE %s SET s = s - {1}", "UPDATE %s SET s = null", "UPDATE %s SET s = {2}",
                            "UPDATE %s SET v = [1, 2]", "UPDATE %s" + ttl + " SET v = [1, 2]", "UPDATE %s SET v = null", "INSERT INTO %s (id) VALUES (?)", "INSERT INTO %s (id) VALUES (?)" + ttl,
                            "INSERT INTO %s (id, a) VALUES (?, 1)" + ttl, "UPDATE %s SET a = null, c = 1", "UPDATE %s SET a = 1, c = null", "UPDATE %s SET a = null, c = null, s = null, v = null",
                            // the row is there by its marker first and by the vector then
                            "INSERT INTO %s (id) VALUES (?)" + ttl + "; UPDATE %s SET v = [1, 2]", "INSERT INTO %s (id, a) VALUES (?, 1)" + ttl + "; UPDATE %s SET v = [1, 2]", null };
        Map<String, Predicate<UntypedResultSet.Row>> filters = new LinkedHashMap<>();
        filters.put("{}", row -> true);
        filters.put("{\"id\": {\"$gte\": 0}}", row -> true);
        filters.put("{\"a\": 1}", row -> row.has("a"));
        filters.put("{\"a\": {\"$exists\": false}}", row -> !row.has("a"));
        filters.put("{\"a\": {\"$ne\": 1}, \"d\": {\"$ne\": 1}}", row -> !row.has("a") && !row.has("d"));
        filters.put("{\"d\": {\"$ne\": 1}}", row -> !row.has("d"));
        filters.put("{\"d\": {\"$exists\": false}}", row -> !row.has("d"));
        filters.put("{\"s\": {\"$exists\": false}}", row -> !row.has("s"));
        filters.put("{\"s\": {\"$nin\": [2]}}", row -> !row.has("s") || !row.getSet("s", Int32Type.instance).contains(2));
        filters.put("{\"s\": {\"$size\": 1}}", row -> row.has("s") && row.getSet("s", Int32Type.instance).size() == 1);
        int rows = writes.length * writes.length * writes.length;
        long later = FBUtilities.nowInSeconds() + 20_000;
        for (int part = 0, step = 1; part < 4; part++, step *= writes.length)
        {
            for (int id = 0; id < rows && part < 3; id++)
            {
                String writesOfPart = writes[id / step % writes.length];
                for (String write : writesOfPart == null ? new String[0] : writesOfPart.split("; "))
                    execute(write.startsWith("INSERT") ? write : write + " WHERE id = ?", id);
            }
            if (part == 3)
                compact();
            else if (part > 0)
                assertCounts(filters, writes, later);
            if (part < 3)
                flush();
            assertCounts(filters, writes, later);
        }
    }

    private void assertCounts(Map<String, Predicate<UntypedResultSet.Row>> filters, String[] writes, long later) throws Throwable
    {
        for (long time : new long[]{ FBUtilities.nowInSeconds(), later })
        {
            List<UntypedResultSet.Row> rows = new ArrayList<>();
            QueryProcessor.executeInternalWithNowInSec(formatQuery("SELECT * FROM %s"), time).forEach(rows::add);
            for (Map.Entry<String, Predicate<UntypedResultSet.Row>> filter : filters.entrySet())
            {
                Set<Integer> expected = new HashSet<>();
                for (UntypedResultSet.Row row : rows)
                {
                    if (filter.getValue().test(row))
                        expected.add(row.getInt("id"));
                }
                long before = countedFromLists();
                long count = countAt(time, filter.getKey());
                assertThat(countedFromLists() - before).as(filter.getKey()).isOne();
                if (count != expected.size())
                    assertThat(wrongCounts(filter.getKey(), expected, writes, time)).as(filter.getKey() + (time == later ? " later" : "")).isEmpty();
            }
        }
    }

    /**
     * @return the writes of some rows that are counted in vain or missing
     */
    private List<String> wrongCounts(String filter, Set<Integer> expected, String[] writes, long time)
    {
        List<String> wrong = new ArrayList<>();
        for (int id = 0; id < writes.length * writes.length * writes.length && wrong.size() < 10; id++)
        {
            String ofRow = "{\"$and\": [" + filter + ", {\"id\": {\"$gte\": " + id + ", \"$lt\": " + (id + 1) + "}}]}";
            if (countAt(time, ofRow) != (expected.contains(id) ? 1 : 0))
                wrong.add((expected.contains(id) ? "missing: " : "in vain: ") + writes[id % writes.length] + "; " + writes[id / writes.length % writes.length] + "; " + writes[id / writes.length / writes.length]);
        }
        return wrong.isEmpty() ? List.of("no single row, but the sum") : wrong;
    }

    /**
     * The index has no values of the vector, and a compaction can take over what the index has of the other part.
     */
    @Test
    public void testRowThatAVectorKeeps() throws Throwable
    {
        for (boolean isDropped : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, v vector<float, 2>)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            execute("UPDATE %s USING TTL 10000 AND TIMESTAMP 20 SET a = 1 WHERE id = 1");
            execute("UPDATE %s USING TIMESTAMP 10 SET a = 2 WHERE id = 2");
            flush();
            execute("UPDATE %s USING TIMESTAMP 10 SET v = [1, 2] WHERE id = 1");
            flush();
            if (isDropped)
                alterTable("ALTER TABLE %s DROP v");
            long later = FBUtilities.nowInSeconds() + 20_000;
            int left = isDropped ? 0 : 1;
            for (int time = 0; time < 2; time++)
            {
                assertThat(QueryProcessor.executeInternalWithNowInSec(formatQuery("SELECT id FROM %s"), later).size()).isEqualTo(1 + left);
                assertThat(countAt(later, "{}")).isEqualTo(1 + left);
                assertThat(countAt(later, "{\"id\": 1}")).isEqualTo(left);
                assertThat(countAt(later, "{\"a\": {\"$exists\": false}}")).isEqualTo(left);
                assertThat(countAt(later, "{\"a\": 1}")).isZero();
                assertThat(executeLocalSearch(new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, later), "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 5", "{\"sort\": {\"a\": 1}}").size()).isEqualTo(1 + left);
                compact();
            }
        }
    }

    private long countAt(long nowInSec, String filter)
    {
        QueryState state = new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, nowInSec);
        return executeLocalSearch(state, "SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}').one().getLong("count");
    }

    /**
     * Few rows are in several parts, have no value or are over a limit. All others are in one SSTable.
     */
    @Test
    public void testCountsBesideFewOtherRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, s text, t set<int>, m map<text, int>, v vector<float, 2>)");
        disableCompaction();
        // the index can't have such a long key, so that these rows aren't in it whole
        for (int id = 5000; id < 5060; id++)
            execute("INSERT INTO %s (id, a, b, s, t, m) VALUES (?, 3, 30, 'n1', {2, 11}, ?)", id, Map.of("p".repeat(1100), 1));
        flush();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        Map<String, Predicate<UntypedResultSet.Row>> filters = new LinkedHashMap<>();
        filters.put("{}", row -> true);
        filters.put("{\"a\": 3}", row -> isBetween(row, "a", 3, 3));
        filters.put("{\"a\": {\"$in\": [3, 5, 77]}}", row -> isBetween(row, "a", 3, 3) || isBetween(row, "a", 5, 5));
        filters.put("{\"b\": {\"$gte\": 20, \"$lt\": 70}}", row -> isBetween(row, "b", 20, 69));
        filters.put("{\"b\": {\"$gt\": 1000}}", row -> isBetween(row, "b", 1001, Integer.MAX_VALUE));
        filters.put("{\"b\": {\"$exists\": true}}", row -> row.has("b"));
        filters.put("{\"b\": {\"$exists\": false}}", row -> !row.has("b"));
        filters.put("{\"a\": {\"$ne\": 3}}", row -> !isBetween(row, "a", 3, 3));
        filters.put("{\"$not\": {\"b\": {\"$gte\": 20}}}", row -> !isBetween(row, "b", 20, Integer.MAX_VALUE));
        filters.put("{\"s\": {\"$like\": \"n1%\"}}", row -> row.has("s") && row.getString("s").startsWith("n1"));
        filters.put("{\"s\": {\"$like\": \"%1%\"}}", row -> row.has("s") && row.getString("s").contains("1"));
        filters.put("{\"s\": {\"$like\": \"n%7\"}, \"a\": 7}", row -> row.has("s") && row.getString("s").endsWith("7") && isBetween(row, "a", 7, 7));
        filters.put("{\"t\": 2}", row -> hasAny(row, 2));
        // a row can have both
        filters.put("{\"t\": {\"$in\": [2, 11]}}", row -> hasAny(row, 2, 11));
        filters.put("{\"t\": {\"$nin\": [2, 11]}}", row -> !hasAny(row, 2, 11));
        filters.put("{\"t\": {\"$exists\": true}}", row -> row.has("t"));
        filters.put("{\"t\": {\"$elemMatch\": {\"$gte\": 2, \"$lte\": 12}}}", row -> hasAny(row, 2, 3, 10, 11, 12));
        filters.put("{\"a\": 3, \"b\": {\"$lt\": 50}}", row -> isBetween(row, "a", 3, 3) && isBetween(row, "b", 0, 49));
        filters.put("{\"$or\": [{\"a\": 3}, {\"b\": {\"$lt\": 50}}]}", row -> isBetween(row, "a", 3, 3) || isBetween(row, "b", 0, 49));

        for (int id = 0; id < 3000; id++)
            execute("INSERT INTO %s (id, a, b, s, t) VALUES (?, ?, ?, ?, ?)", id, id % 10, id % 3 == 0 ? null : id % 100, "n" + id % 200, Set.of(id % 4, 10 + id % 5));
        // without a value that the index has, and only some of them are there
        for (int id = 8000; id < 8060; id++)
            execute(id % 3 == 0 ? "UPDATE %s SET a = null WHERE id = ?" : id % 3 == 1 ? "UPDATE %s SET v = [1, 1] WHERE id = ?" : "INSERT INTO %s (id) VALUES (?)", id);
        beforeAndAfterFlush(() -> assertCounts(filters));
        // the rows over a limit are in many windows
        RowSearch.rowsOfWindow = 7;
        for (int id = 6000; id < 6100; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, 3)", id);
        execute("UPDATE %s SET a = null WHERE id = 7001");
        execute("INSERT INTO %s (id) VALUES (7002)");
        beforeAndAfterFlush(() -> assertCounts(filters));

        Random random = new Random(7);
        String[] writes = { "UPDATE %s SET a = 3 WHERE id = ?", "UPDATE %s SET b = null WHERE id = ?", "UPDATE %s SET b = 30 WHERE id = ?", "DELETE FROM %s WHERE id = ?",
                            "UPDATE %s SET t = t + {2} WHERE id = ?", "UPDATE %s SET t = t - {2, 11} WHERE id = ?", "UPDATE %s SET s = 'n1' WHERE id = ?" };
        for (int round = 0; round < 3; round++)
        {
            for (int i = 0; i < 20; i++)
                execute(writes[random.nextInt(writes.length)], random.nextInt(3010));
            beforeAndAfterFlush(() -> assertCounts(filters));
        }
        compact();
        assertCounts(filters);
    }

    private void assertCounts(Map<String, Predicate<UntypedResultSet.Row>> filters) throws Throwable
    {
        for (Map.Entry<String, Predicate<UntypedResultSet.Row>> filter : filters.entrySet())
        {
            int expected = 0;
            for (UntypedResultSet.Row row : execute("SELECT * FROM %s"))
                expected += filter.getValue().test(row) ? 1 : 0;
            assertCount(expected, true, filter.getKey());
        }
    }

    private static boolean isBetween(UntypedResultSet.Row row, String column, int from, int to)
    {
        return row.has(column) && row.getInt(column) >= from && row.getInt(column) <= to;
    }

    private static boolean hasAny(UntypedResultSet.Row row, Integer... elements)
    {
        return row.has("t") && !Collections.disjoint(row.getSet("t", Int32Type.instance), List.of(elements));
    }

    /**
     * A key has the first 128 bytes of a string.
     */
    @Test
    public void testCountOfStringsWithAStart() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, s text, l list<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        String start = "é".repeat(63);
        execute("INSERT INTO %s (id, s) VALUES (1, ?)", start);
        execute("INSERT INTO %s (id, s) VALUES (2, ?)", start + "ab");
        execute("INSERT INTO %s (id, s) VALUES (3, ?)", start + "abc");
        execute("INSERT INTO %s (id, s) VALUES (4, ?)", start + "abd" + start);
        execute("INSERT INTO %s (id, s) VALUES (5, ?)", start + "b");
        execute("INSERT INTO %s (id, l) VALUES (6, ?)", List.of(start + "abc", start + "abd"));
        beforeAndAfterFlush(() -> {
            assertCount(5, true, "{\"s\": {\"$like\": \"é%\"}}");
            assertCount(3, true, "{\"s\": {\"$like\": \"" + start + "ab%\"}}");
            assertCount(1, true, "{\"s\": {\"$like\": \"" + start + "abc%\"}}");
            assertCount(1, true, "{\"l\": {\"$like\": \"" + start + "a%\"}}");
            assertCount(1, true, "{\"l\": {\"$like\": \"" + start + "abd%\"}}");
        });
    }

    /**
     * The number of rows is stored for starts of one to three characters with many words. It holds beside rows in several parts, in several SSTables and in memory.
     */
    @Test
    public void testCountsOfTypedWords() throws Throwable
    {
        long seed = System.nanoTime();
        logger.info("The seed is {}", seed);
        Random random = new Random(seed);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, t text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't', 'index_analyzer': 'whitespace'}");
        for (int id = 0; id < 6000; id++)
        {
            execute("INSERT INTO %s (id, a, t) VALUES (?, ?, ?)", id, id % 5, words(random));
            if (id == 3500)
                flush();
        }
        assertTypedWords(random);
        flush();
        assertTypedWords(random);
        String[] writes = { "UPDATE %s SET a = 7 WHERE id = ?", "UPDATE %s SET t = 'abca' WHERE id = ?", "UPDATE %s SET t = null WHERE id = ?", "DELETE FROM %s WHERE id = ?" };
        for (int round = 0; round < 3; round++)
        {
            for (int i = 0; i < 30; i++)
                execute(writes[random.nextInt(writes.length)], random.nextInt(6010));
            assertTypedWords(random);
            flush();
            assertTypedWords(random);
        }
        compact();
        assertTypedWords(random);
    }

    private static String words(Random random)
    {
        StringBuilder words = new StringBuilder();
        // enough for most starts of up to three characters to be stored
        for (int i = 5 + random.nextInt(25); i > 0; i--)
            words.append(randomString(random, 1 + random.nextInt(6))).append(' ');
        return words.toString();
    }

    private void assertTypedWords(Random random) throws Throwable
    {
        Map<String, Predicate<UntypedResultSet.Row>> filters = new LinkedHashMap<>();
        for (int letters = 1; letters <= 4; letters++)
        {
            String start = randomString(random, letters);
            String typed = "{\"t\": {\"$match\": {\"query\": \"" + start + "\", \"prefix\": true}}}";
            Predicate<UntypedResultSet.Row> matches = row -> row.has("t") && (' ' + row.getString("t")).contains(' ' + start);
            filters.put(typed, matches);
            filters.put("{\"$and\": [{\"a\": 1}, " + typed + "]}", row -> isBetween(row, "a", 1, 1) && matches.test(row));
        }
        assertCounts(filters);
    }

    /**
     * The index knows which elements there are, but not in which of the arrays if it looks up a row or if they are many.
     */
    @Test
    public void testCountOfElementsWithAStart() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, l list<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 3000; id++)
            execute("INSERT INTO %s (id, a, l) VALUES (?, ?, ?)", id, id, List.of(id == 5 ? "pear" : id % 3 == 0 ? "banana" : "apple" + id));
        flush();
        assertCount(0, true, "{\"a\": 7, \"l\": {\"$like\": \"p%\"}}");
        assertCount(1, true, "{\"a\": 5, \"l\": {\"$like\": \"p%\"}}");
        assertCount(1, true, "{\"l\": {\"$like\": \"p%\"}}");
        assertThat(count("{\"l\": {\"$like\": \"a%\"}}")).isEqualTo(1999);
    }

    /**
     * Only strings that are longer than their keys are read, unless these tell that any end matches.
     */
    @Test
    public void testCountsOfPatternsWithLongStrings() throws Throwable
    {
        checkPatternsWithLongStrings("{}");
        checkPatternsWithLongStrings("{'pattern_paths': 's, l'}");
    }

    private void checkPatternsWithLongStrings(String options) throws Throwable
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, s text, l list<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = " + options);
        RowSearch.rowsOfWindow = random.nextBoolean() ? 100 : 1 << 20;
        logger.info("The seed is {}", seed);
        int longStrings = 0;
        for (int id = 0; id < 1500; id++)
        {
            String string = randomString(random, random.nextInt(10) == 0 ? 120 + random.nextInt(20) : random.nextInt(9));
            List<String> list = id % 50 != 0 ? null : List.of(randomString(random, 3), randomString(random, 125 + random.nextInt(6)));
            longStrings += string.length() >= 128 || list != null ? 1 : 0;
            execute("INSERT INTO %s (id, a, s, l) VALUES (?, ?, ?, ?)", id, id % 3, string, list);
        }
        int mostReads = longStrings;
        flush();
        for (String pattern : List.of("%ab%", "%ccc", "a%b", "_b%", "%a_c%", "abc%", "%a%b%c"))
        {
            Pattern expression = Pattern.compile(pattern.replace("%", ".*").replace('_', '.'));
            for (boolean isOfStrings : new boolean[]{ true, false })
            {
                Predicate<UntypedResultSet.Row> matches = row -> isOfStrings ? expression.matcher(row.getString("s")).matches()
                                                                             : row.has("l") && row.getList("l", UTF8Type.instance).stream().anyMatch(text -> expression.matcher(text).matches());
                String condition = (isOfStrings ? "{\"s\"" : "{\"l\"") + ": {\"$like\": \"" + pattern + "\"}}";
                long read = rowsRead();
                assertCounts(Map.of(condition, matches));
                assertThat(rowsRead() - read).as(condition + ", seed " + seed).isLessThanOrEqualTo(mostReads);
                assertCounts(Map.of("{\"$and\": [{\"a\": 1}, " + condition + "]}", row -> row.getInt("a") == 1 && matches.test(row),
                                    "{\"$or\": [{\"a\": 1}, " + condition + "]}", row -> row.getInt("a") == 1 || matches.test(row)));
            }
        }
    }

    /**
     * The keys tell which rows have an element that matches, also if these are many.
     */
    @Test
    public void testCountsOfPatternsOnElements() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, t text, s set<text>, n set<int>, l list<frozen<tuple<int, int>>>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 3000; id++)
        {
            Set<String> tags = id % 7 == 0 ? null : id % 2 == 0 ? Set.of("java", "tag" + id % 40) : id % 3 == 0 ? Set.of("javascript", "java-8") : Set.of("tag" + id % 40);
            execute("INSERT INTO %s (id, a, t, s, n) VALUES (?, ?, ?, ?, ?)", id, id % 3, id % 9 == 0 ? null : "t" + id, tags, id % 5 == 0 ? null : Set.of(id % 4));
        }
        Map<String, Predicate<UntypedResultSet.Row>> filters = new LinkedHashMap<>();
        filters.put("{\"s\": {\"$like\": \"java%\"}}", row -> hasTag(row, tag -> tag.startsWith("java")));
        filters.put("{\"s\": {\"$like\": \"%java\"}}", row -> hasTag(row, "java"::equals));
        filters.put("{\"s\": {\"$like\": \"jav_%\"}}", row -> hasTag(row, tag -> tag.startsWith("jav")));
        filters.put("{\"s\": {\"$fuzzy\": {\"value\": \"jaba\", \"maxEdits\": 1}}}", row -> hasTag(row, "java"::equals));
        filters.put("{\"s\": {\"$regexp\": \"(java|tag3).*\"}}", row -> hasTag(row, tag -> tag.startsWith("java") || tag.startsWith("tag3")));
        filters.put("{\"a\": 1, \"s\": {\"$like\": \"java%\"}}", row -> row.getInt("a") == 1 && hasTag(row, tag -> tag.startsWith("java")));
        filters.put("{\"$or\": [{\"a\": 1}, {\"s\": {\"$like\": \"java%\"}}]}", row -> row.getInt("a") == 1 || hasTag(row, tag -> tag.startsWith("java")));
        filters.put("{\"s\": {\"$hasValue\": true}}", row -> row.has("s"));
        filters.put("{\"s\": {\"$hasValue\": false}}", row -> !row.has("s"));
        filters.put("{\"n\": {\"$hasValue\": true}}", row -> row.has("n"));
        filters.put("{\"t\": {\"$hasValue\": true}}", row -> row.has("t"));
        assertCounts(filters);
        flush();
        long read = rowsRead();
        assertCounts(filters);
        assertThat(rowsRead()).isEqualTo(read);
        for (Map.Entry<String, Predicate<UntypedResultSet.Row>> filter : filters.entrySet())
        {
            Set<Integer> expected = new HashSet<>();
            for (UntypedResultSet.Row row : execute("SELECT * FROM %s"))
            {
                if (filter.getValue().test(row))
                    expected.add(row.getInt("id"));
            }
            Set<Integer> found = new HashSet<>();
            for (UntypedResultSet.Row row : executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter.getKey() + '}'))
                found.add(row.getInt("id"));
            assertThat(found).as(filter.getKey()).isEqualTo(expected);
        }

        // only the row tells whether such an element has a value
        execute("UPDATE %s SET l = [(1, null)] WHERE id = 1");
        execute("UPDATE %s SET l = [(null, null)] WHERE id = 2");
        beforeAndAfterFlush(() -> {
            assertCount(1, false, "{\"l\": {\"$hasValue\": true}}");
            assertCount(2999, false, "{\"l\": {\"$hasValue\": false}}");
        });
    }

    /**
     * None of the rows of one SSTable are in the range.
     */
    @Test
    public void testCountOfValuesInRange() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, s set<text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a, s) VALUES (7, 1, {'x'})");
        flush();
        for (int id = 10; id < 60; id++)
            execute("INSERT INTO %s (id, a, s) VALUES (?, 1, {'x'})", id);
        flush();
        Range<PartitionPosition> range = Range.makeRowRange(getCurrentColumnFamilyStore().getPartitioner().getToken(Int32Type.instance.decompose(7)),
                                                            getCurrentColumnFamilyStore().getPartitioner().getMinimumToken());
        int expected = execute("SELECT id FROM %s WHERE token(id) > token(7)").size();
        assertThat(expected).isPositive();
        for (String column : List.of("a", "s"))
            assertThat(countIn(range, "{\"filter\": {\"" + column + "\": {\"$hasValue\": true}}}")).as(column).hasValue(expected);
    }

    private static boolean hasTag(UntypedResultSet.Row row, Predicate<String> isWanted)
    {
        return row.has("s") && row.getSet("s", UTF8Type.instance).stream().anyMatch(isWanted);
    }

    /**
     * The ranks of strings that few rows have aren't kept, so their keys are walked over in any case, here by several threads.
     */
    @Test
    public void testPatternsOnFewStringsInManySegments() throws Throwable
    {
        long nanosAlone = SharedWalk.nanosAlone;
        SharedWalk.nanosAlone = 0;
        try
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, s text, t text)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            for (int id = 0; id < 1200; id++)
            {
                execute("INSERT INTO %s (id, a, s, t) VALUES (?, ?, ?, ?)", id, id % 3, id % 100 == 7 ? "x" + id + "ab" : null, "y" + id % 11);
                if (id % 200 == 199)
                    flush();
            }
            for (String operator : List.of("\"$like\": \"%ab%\"", "\"$fuzzy\": {\"value\": \"x07ab\", \"maxEdits\": 2, \"prefixLength\": 0}"))
            {
                String expression = "{\"filter\": {\"s\": {" + operator.replace("%", "%%") + "}}}";
                int expected = operator.contains("like") ? 12 : idsInPages(expression, 1000).size();
                assertThat(expected).isPositive();
                assertThat(idsInPages(expression, 5)).hasSize(expected);
                assertCount(expected, true, "{\"s\": {" + operator + "}}");
            }
            assertCount(1200 / 11 + 1, true, "{\"t\": {\"$like\": \"%y0%\"}}");
        }
        finally
        {
            SharedWalk.nanosAlone = nanosAlone;
        }
    }

    private static String randomString(Random random, int length)
    {
        StringBuilder string = new StringBuilder();
        for (int i = 0; i < length; i++)
            string.append((char) ('a' + random.nextInt(3)));
        return string.toString();
    }

    /**
     * A value that has expired is missing, before and after a compaction.
     */
    @Test
    public void testFiltersForMissingValuesAfterExpiry() throws Throwable
    {
        for (boolean isDivided : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, s set<int>, t text)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't'}");
            execute("INSERT INTO %s (id, a, b, s, t) VALUES (1, 1, 1, {1}, 'red')");
            execute("INSERT INTO %s (id, b) VALUES (2, 1)");
            execute("INSERT INTO %s (id, a, b, s, t) VALUES (3, 2, 1, {2}, 'blue')");
            if (isDivided)
                flush();
            execute("UPDATE %s USING TTL 1 SET a = 1, s = {1}, t = 'red' WHERE id = 3");
            Thread.sleep(2500);
            Runnable check = () -> {
                for (String filter : new String[]{ "{\"a\": {\"$exists\": false}}", "{\"a\": {\"$ne\": 1}}", "{\"a\": {\"$nin\": [1, 2]}}", "{\"$nor\": [{\"a\": 1}]}", "{\"s\": {\"$exists\": false}}",
                                                   "{\"$nor\": [{\"t\": {\"$match\": \"red\"}}]}", "{\"b\": 1, \"a\": {\"$exists\": false}}", "{\"$or\": [{\"b\": 7}, {\"a\": {\"$ne\": 1}}]}" })
                {
                    assertRowsIgnoringOrder(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}'), row(2), row(3));
                    assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}'), row(2L));
                    assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", "{\"filter\": " + filter + ", \"sort\": {\"id\": 1}}"), row(2), row(3));
                }
                assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": {\"a\": 1}}"), row(1));
            };
            check.run();
            flush();
            check.run();
            compact();
            check.run();
        }
    }

    @Test
    public void testSizeAfterExpiryOfAnElement() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, s set<int>, l list<int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a, s, l) VALUES (1, 1, {2}, [2])");
        execute("UPDATE %s USING TTL 1 SET s = s + {1}, l = [1] + l WHERE id = 1");
        Thread.sleep(2500);
        beforeAndAfterFlush(() -> {
            for (String filter : new String[]{ "{\"s\": {\"$size\": 1}}", "{\"l\": {\"$size\": 1}}", "{\"l.0\": 2}" })
            {
                assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}'), row(1));
                assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}'), row(1L));
            }
        });
    }

    /**
     * In the memtable the deletion removes nothing, as the elements there are newer.
     */
    @Test
    public void testLateDeletionOfACollection() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "trie", "trie_stage2", "trie_stage3" })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, s set<int>, nums list<int>, m map<text, int>) WITH memtable = '" + memtable + '\'');
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            execute("UPDATE %s USING TIMESTAMP 4 SET s = {1, 2}, nums = [1, 2], m = {'x': 1} WHERE id = 1");
            flush();
            execute("UPDATE %s USING TIMESTAMP 9 SET s = s + {5}, nums = nums + [7], m['y'] = 5 WHERE id = 1");
            execute("DELETE s, nums, m FROM %s USING TIMESTAMP 6 WHERE id = 1");
            beforeAndAfterFlush(() -> {
                assertRows(execute("SELECT s, nums, m FROM %s"), row(set(5), list(7), map("y", 5)));
                for (String old : new String[]{ "{\"s\": 1}", "{\"nums\": 1}", "{\"nums.0\": 1}", "{\"m.x\": 1}" })
                    assertThat(count(old)).as(old).isZero();
                for (String left : new String[]{ "{\"s\": 5}", "{\"nums.0\": 7}", "{\"m.y\": 5}", "{\"m.x\": {\"$exists\": false}}" })
                    assertThat(count(left)).as(left).isEqualTo(1);
            });
        }
    }

    /**
     * The same write has elements that a deletion in the memtable hides, so that nothing is left of it but the deletion of the map.
     */
    @Test
    public void testLateDeletionOfACollectionBesideDeletedElements() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "trie", "trie_stage2", "trie_stage3" })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, nums list<int>, m map<text, int>) WITH memtable = '" + memtable + '\'');
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            execute("UPDATE %s USING TIMESTAMP 14 SET m = {'y': 1} WHERE id = 1");
            flush();
            execute("UPDATE %s USING TIMESTAMP 16 SET nums = [0] WHERE id = 1");
            execute("UPDATE %s USING TIMESTAMP 15 SET m = null, nums = nums + [3] WHERE id = 1");
            beforeAndAfterFlush(() -> {
                assertRows(execute("SELECT nums, m FROM %s"), row(list(0), null));
                assertThat(count("{\"m.y\": 1}")).isZero();
                assertThat(count("{\"m.y\": {\"$exists\": false}}")).isEqualTo(1);
            });
        }
    }

    @Test
    public void testSizeAfterDeletionOfSomeElements() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, s set<int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s USING TIMESTAMP 1 SET s = s + {1} WHERE id = 1");
        execute("UPDATE %s USING TIMESTAMP 3 SET s = s + {2} WHERE id = 1");
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 2 WHERE id = 1");
        beforeAndAfterFlush(() -> {
            assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": {\"s\": {\"$size\": 1}}}"), row(1L));
            assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": {\"s\": {\"$size\": 2}}}"), row(0L));
        });
    }

    /**
     * All rows are divided, but hardly any has something of the ranked columns in two parts.
     */
    @Test
    public void testRankedSearchWithFewChangesOfItsColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, title text, body text, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        for (int id = 0; id < 6000; id++)
            execute("INSERT INTO %s (id, title, body) VALUES (?, 'common', ?)", id, "common word" + id);
        flush();
        for (int id = 0; id < 6000; id++)
            execute("UPDATE %s SET c = 1 WHERE id = ?", id);
        for (int id = 0; id < 3; id++)
            execute("UPDATE %s SET body = 'rare' WHERE id = ?", id);
        flush();
        assertThat(count("{\"c\": 1}")).isEqualTo(6000);
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 150_000)
                                                          .set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "16MiB"))
        {
            assertThat(search("{\"sort\": {\"$search\": {\"query\": \"rare\", \"path\": [\"title\", \"body\"]}}}").size()).isEqualTo(3);
            assertThat(search("{\"sort\": {\"$search\": {\"query\": \"word5\", \"path\": [\"title\", \"body\"]}}}").size()).isEqualTo(1);
            assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 5", "{\"sort\": {\"$search\": {\"query\": \"common\", \"path\": [\"title\", \"body\"]}}}").size()).isEqualTo(5);
        }
        // the columns of all rows are in two parts, but hardly any has the word
        for (int id = 0; id < 6000; id++)
            execute("UPDATE %s SET body = ? WHERE id = ?", "other" + id, id);
        flush();
        assertThat(count("{\"c\": 1}")).isEqualTo(6000);
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_500_000))
        {
            assertThat(search("{\"sort\": {\"$search\": {\"query\": \"other5\", \"path\": [\"title\", \"body\"]}}}").size()).isEqualTo(1);
        }
    }

    /**
     * The rows have another place in the order than the value that has expired, and some are gone.
     */
    @Test
    public void testSortsByExpiredValues() throws Throwable
    {
        for (boolean isDivided : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, t text, u text)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't, u'}");
            execute("INSERT INTO %s (id, a, b, t) VALUES (1, 1, 1, 'red')");
            execute("INSERT INTO %s (id, a, b, t) VALUES (2, 3, 1, 'red')");
            execute("INSERT INTO %s (id, b, t) VALUES (3, 1, 'red red')");
            execute("INSERT INTO %s (id, b, t) VALUES (4, 2, 'red')");
            if (isDivided)
                flush();
            execute("UPDATE %s USING TTL 1 SET a = 2, u = 'red' WHERE id = 3");
            execute("UPDATE %s USING TTL 1 SET a = 0 WHERE id = 4");
            execute("INSERT INTO %s (id, a, b, t) VALUES (5, 2, 1, 'red') USING TTL 1");
            execute("INSERT INTO %s (id, a, b, t) VALUES (6, 2, 1, 'red') USING TTL 1");
            if (isDivided)
                flush();
            execute("UPDATE %s SET c = 1 WHERE id = 6");
            Thread.sleep(2500);
            beforeAndAfterFlush(() -> {
                assertSorted("{\"sort\": {\"a\": 1}}", Set.of(3, 4, 6), Set.of(1), Set.of(2));
                assertSorted("{\"sort\": {\"a\": -1}}", Set.of(2), Set.of(1), Set.of(3, 4, 6));
                assertSorted("{\"filter\": {\"b\": 1}, \"sort\": {\"a\": 1}}", Set.of(3), Set.of(1), Set.of(2));
                assertSorted("{\"filter\": {\"a\": {\"$exists\": false}}, \"sort\": {\"a\": 1}}", Set.of(3, 4, 6));
                assertSorted("{\"sort\": {\"b\": -1, \"a\": 1}}", Set.of(4), Set.of(3), Set.of(1), Set.of(2), Set.of(6));
                assertSorted("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": [\"t\", \"u\"]}}, \"filter\": {\"b\": 1, \"a\": {\"$exists\": false}}}", Set.of(3));
            });
        }
    }

    /**
     * In the second SSTable few rows are left by the first condition, and the search leaves the dear ones to the read of these rows.
     */
    @Test
    public void testFilterBehindRowsThatAreGone() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, t text, s set<int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't'}");
        for (int id = 0; id < 4000; id++)
            execute("INSERT INTO %s (id, a, b, t) VALUES (?, ?, 1, 'red') USING TTL 10000", id, id);
        for (int id = 4000; id < 5000; id++)
            execute("INSERT INTO %s (id, a, b, t) VALUES (?, ?, 1, 'red')", id, 100_000 + id);
        flush();
        for (int id = 10_000; id < 10_010; id++)
            execute("INSERT INTO %s (id, a, b, t, s) VALUES (?, ?, 1, 'blue', {1})", id, id);
        QueryState later = new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, FBUtilities.nowInSeconds() + 20_000);
        String search = "{\"filter\": {\"b\": 1, \"$or\": [{\"t\": {\"$match\": \"red\"}}, {\"s\": {\"$elemMatch\": {\"$gt\": 5}}}]}, \"sort\": {\"a\": 1}}";
        beforeAndAfterFlush(() -> assertRows(executeLocalSearch(later, "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3", search), row(4000), row(4001), row(4002)));
    }

    /**
     * No other part has the entry of a row at its place, among those without a value.
     */
    @Test
    public void testSortOfAValueThatAGonePartDeletes() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 100; id < 200; id++)
            execute("INSERT INTO %s (id, a, c) VALUES (?, 1, ?) USING TTL 10000", id, id);
        for (int id = 1; id < 5; id++)
            execute("INSERT INTO %s (id, a, c) VALUES (?, 1, ?)", id, id);
        flush();
        execute("UPDATE %s SET c = null WHERE id = 1");
        execute("UPDATE %s USING TTL 10000 SET b = 1 WHERE id = 1");
        execute("INSERT INTO %s (id, b, c) VALUES (2, 1, null) USING TTL 10000");
        long later = FBUtilities.nowInSeconds() + 20_000;
        beforeAndAfterFlush(() -> {
            assertSorted(later, "{\"sort\": {\"c\": -1}}", Set.of(4), Set.of(3), Set.of(1, 2));
            assertSorted(later, "{\"sort\": {\"c\": -1, \"a\": 1}}", Set.of(4), Set.of(3), Set.of(1, 2));
        });
    }

    /**
     * A value that has expired still hides the older one of a part that is left, and a part that is left doesn't match by the values of one that is gone.
     */
    @Test
    public void testSortsOfRowsWithAPartThatIsGone() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 1; id <= 4; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, 1)", id, id);
        flush();
        execute("UPDATE %s USING TTL 10000 SET a = 9 WHERE id = 1");
        execute("UPDATE %s USING TTL 10000 SET a = 0, c = 7 WHERE id = 2");
        execute("UPDATE %s USING TTL 10000 SET c = 7 WHERE id = 3");
        long later = FBUtilities.nowInSeconds() + 20_000;
        beforeAndAfterFlush(() -> {
            assertSorted(later, "{\"sort\": {\"a\": 1}}", Set.of(1, 2), Set.of(3), Set.of(4));
            assertSorted(later, "{\"sort\": {\"a\": -1}}", Set.of(4), Set.of(3), Set.of(1, 2));
            assertSorted(later, "{\"sort\": {\"b\": 1, \"a\": -1}}", Set.of(4), Set.of(3), Set.of(1, 2));
            assertSorted(later, "{\"filter\": {\"c\": 7}, \"sort\": {\"a\": 1}}");
            assertSorted(later, "{\"filter\": {\"c\": {\"$exists\": false}}, \"sort\": {\"a\": 1}}", Set.of(1, 2), Set.of(3), Set.of(4));
        });
    }

    /**
     * The oldest rows of a table with a default TTL are gone before a compaction leaves them out.
     */
    @Test
    public void testPageBehindRowsThatAreGone() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 3000; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?) USING TTL ?", id, id, id % 2, id < 2000 ? 10_000 : 40_000);
        QueryState state = new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, FBUtilities.nowInSeconds() + 20_000);
        beforeAndAfterFlush(() -> {
            for (String filter : new String[]{ "{}", "{\"b\": 1}" })
            {
                long read = rowsRead();
                UntypedResultSet rows = executeLocalSearch(state, "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 2", "{\"filter\": " + filter + ", \"sort\": {\"a\": 1}}");
                assertThat(rows.iterator().next().getInt("id")).as(filter).isEqualTo(filter.equals("{}") ? 2000 : 2001);
                assertThat(rowsRead() - read).as(filter).isLessThanOrEqualTo(300);
            }
        });
    }

    /**
     * @param groups the rows with each place, which are in no order among themselves
     */
    private void assertSorted(String search, Set<?>... groups) throws Throwable
    {
        long now = FBUtilities.nowInSeconds();
        assertSorted(now, search, groups);
        // some hours after the values have expired
        assertSorted(now + 20_000, search, groups);
    }

    private void assertSorted(long nowInSec, String search, Set<?>... groups) throws Throwable
    {
        for (int limit : new int[]{ 1, 3, 100 })
        {
            List<Integer> found = new ArrayList<>();
            for (UntypedResultSet.Row row : executeLocalSearch(new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, nowInSec), "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT " + limit, search))
                found.add(row.getInt("id"));
            int next = 0;
            for (Set<?> group : groups)
            {
                int end = Math.min(limit, next + group.size());
                assertThat(found.size()).as(search).isGreaterThanOrEqualTo(end);
                assertThat(group.containsAll(found.subList(next, end))).as("%s: %s", search, found).isTrue();
                next = end;
            }
            assertThat(found).as(search).hasSize(next).doesNotHaveDuplicates();
        }
    }

    @Test
    public void testSortsWithDefaultTtl() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int) WITH default_time_to_live = 3");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 500; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, ?)", id, id);
        flush();
        execute("UPDATE %s USING TTL 0 SET b = 1 WHERE id = 7");
        for (int id = 500; id < 520; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, ?) USING TTL 1000", id, id);
        Thread.sleep(4500);
        beforeAndAfterFlush(() -> {
            assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 2", "{\"sort\": {\"a\": 1}}"), row(7), row(500));
            assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 2", "{\"sort\": {\"a\": -1}}"), row(519), row(518));
            assertSorted(FBUtilities.nowInSeconds() + 20_000, "{\"sort\": {\"a\": 1}}", Set.of(7));
        });
    }

    /**
     * The others are found, and that one at most where it is.
     */
    @Test
    public void testExpiryBetweenTwoPages() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int direction : new int[]{ 1, -1 })
        {
            for (int id = 0; id < 20; id++)
                execute("INSERT INTO %s (id, a, b) VALUES (?, ?, 1)", id, id);
            execute("UPDATE %s USING TTL 5 SET a = 10 WHERE id = 10");
            List<Integer> found = new ArrayList<>();
            for (com.datastax.driver.core.Row row : executeNetWithPaging("SELECT id FROM %s WHERE expr(" + index + ", '{\"sort\": {\"a\": " + direction + "}}') LIMIT 100", 3))
            {
                if (found.size() == 3)
                    Thread.sleep(6500);
                found.add(row.getInt("id"));
            }
            List<Integer> expected = new ArrayList<>();
            for (int id = 0; id < 20; id++)
            {
                if (id != 10)
                    expected.add(direction > 0 ? expected.size() : 0, id);
            }
            // without a value it comes after the others in descending order, and before the first page in ascending order
            if (direction < 0)
                expected.add(10);
            assertThat(found).isEqualTo(expected);
        }
    }

    /**
     * The parts tell that the rows are gone, or that they are still there.
     */
    @Test
    public void testCountAfterDeletions() throws Throwable
    {
        for (String write : new String[]{ "INSERT INTO %s (a, b, s, id) VALUES (1, 1, {1, 2}, ?) USING TIMESTAMP 10", "UPDATE %s USING TIMESTAMP 10 SET a = 1, b = 1, s = {1, 2} WHERE id = ?" })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, s set<int>)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            for (int id = 0; id < 400; id++)
                execute(write, id);
            flush();
            for (int id = 0; id < 100; id++)
            {
                execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = ?", id);
                execute("UPDATE %s USING TIMESTAMP 20 SET s = s - {2} WHERE id = ?", 100 + id);
                execute("DELETE b FROM %s USING TIMESTAMP 20 WHERE id = ?", 200 + id);
            }
            // at the same time the deletion wins, and an older one changes nothing
            execute("DELETE FROM %s USING TIMESTAMP 10 WHERE id = 300");
            execute("DELETE FROM %s USING TIMESTAMP 9 WHERE id = 301");
            beforeAndAfterFlush(() -> {
                long read = rowsRead();
                assertThat(count("{}")).isEqualTo(299);
                assertThat(count("{\"a\": 1}")).isEqualTo(299);
                // that one has an older deletion beside it
                assertThat(rowsRead() - read).isLessThanOrEqualTo(2);
                assertThat(count("{\"b\": 1}")).isEqualTo(199);
                assertThat(count("{\"b\": {\"$exists\": false}}")).isEqualTo(100);
                // perhaps the deletion of the value is the older one
                assertThat(rowsRead() - read).isLessThanOrEqualTo(204);
            });
            // some are written again
            for (int id = 0; id < 10; id++)
                execute("UPDATE %s USING TIMESTAMP 30 SET b = 1 WHERE id = ?", id);
            beforeAndAfterFlush(() -> {
                assertThat(count("{}")).isEqualTo(309);
                assertThat(count("{\"a\": 1}")).isEqualTo(299);
                assertThat(count("{\"b\": 1}")).isEqualTo(209);
            });
            // rows whose values are all gone are there only with a row marker
            for (int id = 350; id < 400; id++)
                execute("UPDATE %s USING TIMESTAMP 30 SET a = null, b = null, s = null WHERE id = ?", id);
            long left = write.startsWith("INSERT") ? 309 : 259;
            beforeAndAfterFlush(() -> assertThat(count("{}")).isEqualTo(left));
        }
    }

    @Test
    public void testCountAfterManyDeletionsInMemtable() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 10_000; id++)
            execute("UPDATE %s USING TIMESTAMP 10 SET a = 1, b = 1 WHERE id = ?", id);
        flush();
        for (int id = 0; id < 10_000; id++)
            execute("DELETE b FROM %s USING TIMESTAMP 20 WHERE id = ?", id);
        // deleted and written again in one memtable
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 0");
        execute("UPDATE %s USING TIMESTAMP 30 SET b = 2 WHERE id = 0");
        long read = rowsRead();
        assertThat(count("{}")).isEqualTo(10_000);
        assertThat(rowsRead() - read).isLessThanOrEqualTo(1);
        compact();
        assertThat(count("{}")).isEqualTo(10_000);
        assertThat(count("{\"a\": 1}")).isEqualTo(9_999);
    }

    /**
     * The index has no values of that column, but it was the only one that the row had.
     */
    @Test
    public void testCountAfterDropOfAColumnWithoutIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, v vector<float, 2>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 1; id < 4; id++)
            execute("UPDATE %s SET v = [1, 2] WHERE id = ?", id);
        execute("UPDATE %s SET a = 1, v = [1, 2] WHERE id = 4");
        execute("UPDATE %s SET v = [1, 2] WHERE id = 5");
        execute("UPDATE %s USING TTL 10000 SET a = 1 WHERE id = 5");
        execute("INSERT INTO %s (id) VALUES (6) USING TTL 10000");
        execute("UPDATE %s SET v = [1, 2] WHERE id = 6");
        flush();
        // one of them has a second part
        execute("UPDATE %s SET v = [1, 3] WHERE id = 1");
        flush();
        assertThat(count("{}")).isEqualTo(6);
        execute("ALTER TABLE %s DROP v");
        assertThat(execute("SELECT id FROM %s").size()).isEqualTo(3);
        assertThat(count("{}")).isEqualTo(3);
        assertThat(count("{\"a\": {\"$exists\": false}}")).isOne();
        // the index still says that the row with an expired value has another one
        long later = FBUtilities.nowInSeconds() + 20_000;
        assertThat(countAt(later, "{}")).isOne();
        assertThat(countAt(later, "{\"id\": {\"$gte\": 0}}")).isOne();
        assertThat(countAt(later, "{\"a\": {\"$exists\": false}}")).isZero();
        assertThat(search("{\"filter\": {\"a\": {\"$exists\": false}}}").size()).isOne();
    }

    /**
     * A part without a value matches by its key.
     */
    @Test
    public void testCountOfKeyOrValueInDividedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, b) VALUES (40, 1)");
        execute("INSERT INTO %s (id, a) VALUES (41, 1)");
        flush();
        execute("UPDATE %s SET c = 2 WHERE id = 40");
        beforeAndAfterFlush(() -> {
            String search = "{\"filter\": {\"$or\": [{\"id\": {\"$gte\": 40}}, {\"a\": 1}]}";
            assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", search + '}'), row(2L));
            assertRowsIgnoringOrder(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?)", search + '}'), row(40), row(41));
            assertRows(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 5", search + ", \"sort\": {\"a\": 1}}"), row(40), row(41));
        });
    }

    /**
     * Filters that a row without any value matches, too.
     */
    @Test
    public void testCountOfRowsWithoutValues() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, s set<int>, v vector<float, 2>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a) VALUES (1, 3)");
        // only a row marker, and only a value that the index doesn't have
        execute("INSERT INTO %s (id) VALUES (2)");
        execute("UPDATE %s SET v = [1, 1] WHERE id = 3");
        // not there
        execute("UPDATE %s SET a = null WHERE id = 4");
        execute("UPDATE %s SET s = {} WHERE id = 5");
        execute("DELETE FROM %s WHERE id = 6");
        String[] all = { "{}", "{\"id\": {\"$gt\": 0}}" };
        String[] without = { "{\"a\": {\"$ne\": 3}}", "{\"a\": {\"$nin\": [3, 4]}}", "{\"a\": {\"$exists\": false}}", "{\"id\": {\"$gt\": 1}, \"s\": {\"$exists\": false}}", "{\"$nor\": [{\"a\": 3}]}" };
        beforeAndAfterFlush(() -> {
            for (String filter : all)
                assertCount(3, true, filter);
            for (String filter : without)
                assertCount(2, true, filter);
        });

        // 1 loses its value and keeps the marker, 3 is gone, 4 and 5 are there
        execute("UPDATE %s SET a = null WHERE id = 1");
        execute("UPDATE %s SET v = null WHERE id = 3");
        execute("UPDATE %s SET v = [1, 1] WHERE id = 4");
        execute("UPDATE %s SET s = s + {1} WHERE id = 5");
        beforeAndAfterFlush(() -> {
            for (String filter : all)
                assertCount(4, true, filter);
            assertCount(4, true, "{\"a\": {\"$ne\": 3}}");
            assertCount(3, true, "{\"s\": {\"$exists\": false}}");
        });
        compact();
        assertCount(4, true, "{}");
        assertCount(3, true, "{\"s\": {\"$exists\": false}}");
    }

    /**
     * Each row has a part in every SSTable. Those that no part can take away needn't be read.
     */
    @Test
    public void testCountOfUpdatedRowsWithoutReads() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, s set<int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 3000; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, 1)", id);
        flush();
        for (int id = 0; id < 3000; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        // these parts delete something and prove by themselves that the row is there
        for (int id = 0; id < 1000; id++)
            execute("INSERT INTO %s (id, a, b, s) VALUES (?, null, null, {1})", id);
        beforeAndAfterFlush(() -> {
            long before = rowsRead();
            assertCount(3000, true, "{}");
            assertThat(rowsRead() - before).isZero();
        });

        // the others have a value that no part deletes, or nothing that is newer than the deletion
        for (int id = 0; id < 10; id++)
            execute("DELETE FROM %s WHERE id = ?", id);
        for (int id = 10; id < 20; id++)
            execute("UPDATE %s SET a = null WHERE id = ?", id);
        beforeAndAfterFlush(() -> {
            long before = rowsRead();
            assertCount(2990, true, "{}");
            // one row is read for less than it takes to look at all columns, but no deleted one is
            assertThat(rowsRead() - before).isLessThanOrEqualTo(10);
        });
    }

    /**
     * An older value of another part doesn't prove that the row is there.
     */
    @Test
    public void testCountOfRowsWhoseValuesWereDeleted() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, m map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s USING TIMESTAMP 10 SET a = 1 WHERE id = 1");
        execute("UPDATE %s USING TIMESTAMP 10 SET a = 1 WHERE id = 2");
        execute("UPDATE %s USING TIMESTAMP 10 SET m['x'] = 1 WHERE id = 3");
        execute("UPDATE %s USING TIMESTAMP 10 SET a = 1 WHERE id = 4");
        execute("INSERT INTO %s (id) VALUES (5) USING TIMESTAMP 10");
        execute("UPDATE %s USING TIMESTAMP 30 SET a = 1 WHERE id = 6");
        flush();
        execute("UPDATE %s USING TIMESTAMP 20 SET a = null WHERE id = 1");
        execute("UPDATE %s USING TIMESTAMP 20 SET a = null, b = 1 WHERE id = 2");
        execute("DELETE m['x'] FROM %s USING TIMESTAMP 20 WHERE id = 3");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 4");
        execute("UPDATE %s USING TIMESTAMP 20 SET a = null WHERE id = 5");
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 6");
        beforeAndAfterFlush(() -> assertCount(3, true, "{}"));
        // takes away the only value that is left
        execute("UPDATE %s USING TIMESTAMP 40 SET b = null WHERE id = 2");
        beforeAndAfterFlush(() -> assertCount(2, true, "{}"));
        compact();
        assertCount(2, true, "{}");
    }

    @Test
    public void testRandomCountsOfAllRows() throws Throwable
    {
        for (int seed = 0; seed < 12; seed++)
        {
            Random random = new Random(new SplittableRandom(seed).nextLong());
            boolean hasTimeToLive = seed % 4 == 3;
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, s set<int>, v vector<float, 2>)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            String[] writes = { "INSERT INTO %s (id, a, b) VALUES (?, 1, null)", "INSERT INTO %s (id) VALUES (?)", "UPDATE %s SET a = 1 WHERE id = ?", "UPDATE %s SET b = 1, a = null WHERE id = ?",
                                "UPDATE %s SET a = null WHERE id = ?", "UPDATE %s SET b = null, v = null WHERE id = ?", "UPDATE %s SET s = {1, 2} WHERE id = ?", "UPDATE %s SET s = s + {3} WHERE id = ?",
                                "DELETE s FROM %s WHERE id = ?", "UPDATE %s SET v = [1, 1] WHERE id = ?", "DELETE FROM %s WHERE id = ?", "DELETE FROM %s USING TIMESTAMP 1 WHERE id = ?",
                                "UPDATE %s USING TTL 1 SET a = 2 WHERE id = ?", "INSERT INTO %s (id, b) VALUES (?, 2) USING TTL 1000" };
            for (int round = 0; round < 25; round++)
            {
                for (int i = random.nextInt(40); i > 0; i--)
                    execute(writes[random.nextInt(hasTimeToLive ? writes.length : writes.length - 2)], random.nextInt(60));
                int step = random.nextInt(8);
                if (step < 4)
                    flush();
                else if (step == 4)
                    compact();
                // a value can expire between the two
                String what = "seed " + seed + ", round " + round;
                if (hasTimeToLive)
                    Util.spinAssertEquals(what, true, () -> count("{}") == countByRead(), 5, TimeUnit.SECONDS);
                else
                    assertCount(countByRead(), true, "{}");
            }
        }
    }

    private long countByRead()
    {
        return execute("SELECT id FROM %s").size();
    }

    /**
     * What the index has of the row is the same in both parts, and also its newest write time.
     */
    @Test
    public void testCountAfterCompactionOfValueThatIsNotIndexed() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, v vector<float, 2>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a) VALUES (1, 3)");
        execute("UPDATE %s USING TIMESTAMP 10 SET v = [1, 1] WHERE id = 2");
        execute("UPDATE %s USING TIMESTAMP 20 SET a = null WHERE id = 2");
        flush();
        assertCount(2, true, "{}");
        execute("UPDATE %s USING TIMESTAMP 15 SET v = null WHERE id = 2");
        beforeAndAfterFlush(() -> assertCount(1, true, "{}"));
        compact();
        assertCount(1, true, "{}");
    }

    /**
     * The only value of a row goes with its column, which the index doesn't have.
     */
    @Test
    public void testCountAfterDropOfColumnThatIsNotIndexed() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, v vector<float, 2>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a) VALUES (1, 3)");
        execute("UPDATE %s SET v = [1, 1] WHERE id = 2");
        flush();
        assertCount(2, true, "{}");
        alterTable("ALTER TABLE %s DROP v");
        assertCount(1, true, "{}");
        execute("INSERT INTO %s (id, a) VALUES (3, 3)");
        beforeAndAfterFlush(() -> assertCount(2, true, "{}"));
        compact();
        assertCount(2, true, "{}");
    }

    /**
     * The last window has fewer rows than those before it.
     */
    @Test
    public void testCountOfNegationsInWindows() throws Throwable
    {
        RowSearch.rowsOfWindow = 100;
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 230; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, id % 10, id % 2);
        beforeAndAfterFlush(() -> {
            assertCount(207, true, "{\"a\": {\"$ne\": 3}}");
            assertCount(184, true, "{\"a\": {\"$nin\": [3, 4]}}");
            assertCount(92, true, "{\"a\": {\"$ne\": 3}, \"b\": 1}");
            assertCount(138, true, "{\"$or\": [{\"a\": 3}, {\"$nor\": [{\"b\": 1}]}]}");
        });
    }

    /**
     * As on a node that has more rows than those of the ranges that the coordinator asks it for.
     */
    @Test
    public void testCountInRanges() throws Throwable
    {
        RowSearch.rowsOfWindow = 7;
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, m map<text, int>)");
        disableCompaction();
        // the index can't have such a long key, so that these rows aren't in it whole
        for (int id = 100; id < 110; id++)
            execute("INSERT INTO %s (id, a, m) VALUES (?, 3, {'" + "x".repeat(1050) + "': 1})", id);
        flush();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 60; id++)
            execute("UPDATE %s SET a = 3 WHERE id = ?", id);
        flush();
        for (int id = 0; id < 40; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        beforeAndAfterFlush(() -> {
            assertCount(70, true, "{\"a\": 3}");
            // the last one is only known from the parts in the memtable at first
            for (String filter : new String[]{ "{\"a\": 3}", "{\"a\": 3, \"b\": 1}", "{\"b\": 1}" })
            {
                long all = 0;
                Token least = getCurrentColumnFamilyStore().getPartitioner().getMinimumToken();
                Token middle = getCurrentColumnFamilyStore().getPartitioner().getToken(Int32Type.instance.decompose(7));
                for (Range<PartitionPosition> range : List.of(Range.makeRowRange(least, middle), Range.makeRowRange(middle, least)))
                {
                    String expression = "{\"filter\": " + filter + '}';
                    int expected = executeLocalSearch("SELECT id FROM %s WHERE token(id) " + (range.right.isMinimum() ? ">" : "<=") + " token(7) AND expr(" + index + ", ?)", expression).size();
                    assertThat(expected).isPositive();
                    assertThat(countIn(range, expression)).as(filter + range).hasValue(expected);
                    all += expected;
                }
                assertThat(all).isEqualTo(filter.contains("b") ? 40 : 70);
            }
        });
    }

    private long count(String filter)
    {
        return executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": " + filter + '}').one().getLong("count");
    }

    private void createRowsToCount(boolean isInMemory)
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 50; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        if (!isInMemory)
            flush();
        for (int id = 0; id < 100; id++)
            execute("UPDATE %s SET a = 3 WHERE id = ?", id);
    }

    /**
     * The rows get the value that they have, one that is only in the memtable and one that has another part in an SSTable.
     */
    @Test
    public void testCountWhileRowsAreWrittenAgain() throws Throwable
    {
        // nothing is compared for a memtable alone
        for (boolean isInMemory : new boolean[]{ true, false })
        {
            createRowsToCount(isInMemory);
            assertCount(100, true, "{\"a\": 3}");
            writeRowsAgain();
        }
    }

    private void writeRowsAgain() throws Throwable
    {
        for (int id : new int[]{ 80, 20 })
        {
            // while the count takes its view
            Injections.Hold view = Injections.newHold("view_of_count_" + UUID.randomUUID())
                                             .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class.getName()).onMethod("addMemtables").atEntry())
                                             .build();
            Injections.inject(view);
            CompletableFuture<Long> count = CompletableFuture.supplyAsync(() -> count("{\"a\": 3}"));
            view.awaitHeld();
            execute("UPDATE %s SET a = 3 WHERE id = ?", id);
            view.release();
            assertThat(count.get(60, TimeUnit.SECONDS)).as("row %d, written during the view", id).isEqualTo(100);

            // the index has the new document and hasn't marked the old one yet
            Injections.Hold write = Injections.newHold("write_of_row_" + UUID.randomUUID())
                                              .add(InvokePointBuilder.newInvokePoint().onClass(MemtableDocuments.class.getName() + "$Shard").onMethod("markReplaced").atEntry())
                                              .build();
            Injections.inject(write);
            CompletableFuture<Void> written = CompletableFuture.runAsync(() -> execute("UPDATE %s SET a = 3 WHERE id = ?", id));
            write.awaitHeld();
            count = CompletableFuture.supplyAsync(() -> count("{\"a\": 3}"));
            Thread.sleep(500);
            write.release();
            written.get(60, TimeUnit.SECONDS);
            assertThat(count.get(60, TimeUnit.SECONDS)).as("row %d, view during the write", id).isEqualTo(100);
        }
    }

    /**
     * An older document that the index hasn't whole is read, and the newer one is in the lists.
     */
    @Test
    public void testCountWhileRowBecomesWhole() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, f frozen<map<text, int>>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        // a client can't write such a long key, but a replica takes it
        new RowUpdateBuilder(currentTableMetadata(), 1, 1).noRowMarker().add("a", 3).add("f", Map.of("x".repeat(1050), 1)).build().applyUnsafe();
        assertThat(count("{\"a\": 3}")).isOne();
        Injections.Hold view = Injections.newHold("view_of_count_" + UUID.randomUUID())
                                         .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class.getName()).onMethod("addMemtables").atEntry())
                                         .build();
        Injections.inject(view);
        CompletableFuture<Long> count = CompletableFuture.supplyAsync(() -> count("{\"a\": 3}"));
        view.awaitHeld();
        execute("UPDATE %s SET f = {'x': 1} WHERE id = 1");
        view.release();
        assertThat(count.get(60, TimeUnit.SECONDS)).isOne();
    }

    /**
     * An older document without a value is read, and the newer one is in the lists.
     */
    @Test
    public void testCountWhileRowGetsItsFirstValue() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s SET a = null WHERE id = 1");
        assertThat(count("{}")).isZero();
        Injections.Hold view = Injections.newHold("view_of_count_" + UUID.randomUUID())
                                         .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class.getName()).onMethod("addMemtables").atEntry())
                                         .build();
        Injections.inject(view);
        long before = countedFromLists();
        CompletableFuture<Long> count = CompletableFuture.supplyAsync(() -> count("{}"));
        view.awaitHeld();
        execute("UPDATE %s SET a = 3 WHERE id = 1");
        view.release();
        assertThat(count.get(60, TimeUnit.SECONDS)).isOne();
        assertThat(countedFromLists() - before).isOne();
    }

    /**
     * A row that the index hasn't whole comes after the end of the rows of the view and before the list of such rows.
     */
    @Test
    public void testCountWhileRowThatIsNotWholeIsWritten() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, m map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        // the view has the end of the first shard when it is held, but not those of the others
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        AbstractBounds<PartitionPosition> first = table.localRangeSplits(AbstractShardedMemtable.getDefaultShardCount()).getBounds(0);
        int id = 0;
        while (!first.contains(table.decorateKey(Int32Type.instance.decompose(id))))
            id++;
        execute("INSERT INTO %s (id, a) VALUES (?, 3)", id);
        flush();
        for (int other = 1; other < 200; other++)
            execute("INSERT INTO %s (id, a) VALUES (?, 4)", id + other);
        assertThat(count("{\"a\": 3}")).isOne();
        Injections.Hold view = Injections.newHold("rows_that_are_not_whole")
                                         .add(InvokePointBuilder.newInvokePoint().onClass(MemtableDocuments.class.getName() + "$Shard").onMethod("notWhole").atEntry())
                                         .build();
        Injections.inject(view);
        long before = countedFromLists();
        CompletableFuture<Long> count = CompletableFuture.supplyAsync(() -> count("{\"a\": 3}"));
        view.awaitHeld();
        new RowUpdateBuilder(currentTableMetadata(), 1, id).noRowMarker().add("m", Map.of("x".repeat(1050), 1)).build().applyUnsafe();
        view.release();
        assertThat(count.get(60, TimeUnit.SECONDS)).isOne();
        assertThat(countedFromLists() - before).isOne();
    }

    @Test
    public void testRowsReadForTwoConditions() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 2000; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, id % 50, id / 50);
        flush();
        for (int id = 0; id < 2000; id++)
            execute("UPDATE %s SET c = 1 WHERE id = ?", id);
        Injections.Counter reads = Injections.newCounter("rows_read")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(JsonExpression.class).onMethod("isSatisfiedBy").atEntry())
                                             .build();
        Injections.inject(reads);
        beforeAndAfterFlush(() -> {
            // 40 and 50 rows match one of the conditions
            long before = reads.get();
            assertRows(search("{\"filter\": {\"a\": 5, \"b\": 7}}"), row(355));
            assertThat(reads.get() - before).isBetween(1L, 5L);
            before = reads.get();
            assertThat(count("{\"a\": 5, \"b\": 7}")).isOne();
            assertThat(reads.get() - before).isZero();
        });
    }

    private long rowsRead()
    {
        return ((JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next()).queryMetrics.totalRowsFetched.getCount();
    }

    private void assertFoundInPages(Set<Integer> expected, String filter) throws Throwable
    {
        for (int pageSize : new int[]{ 1, 3, 100 })
        {
            List<Integer> found = new ArrayList<>();
            for (com.datastax.driver.core.Row row : executeNetWithPaging("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": " + filter + "}') LIMIT 1000", pageSize))
                found.add(row.getInt("id"));
            // each once
            assertThat(found).as("%s in pages of %d", filter, pageSize).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    /**
     * A search in no order finds rows with parts in several places by one condition, when it gets to them.
     */
    @Test
    public void testDividedRowsThatAreReached() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, s set<int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 300; id++)
            execute("UPDATE %s SET a = 5, b = 1, s = {1} WHERE id = ?", id);
        // these only have b, which is gone later in the last two
        for (int id = 1000; id < 1010; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        execute("UPDATE %s USING TTL 1 SET b = 1 WHERE id = 1010");
        flush();
        for (int id = 0; id < 300; id++)
            execute("UPDATE %s SET c = 1, s = s + {2} WHERE id = ?", id);
        // the value that matches is only in the older part, and was overwritten or deleted
        for (int id = 0; id < 50; id++)
            execute("UPDATE %s SET a = 6 WHERE id = ?", id);
        execute("UPDATE %s SET a = null WHERE id = 50");
        execute("DELETE FROM %s WHERE id = 51");
        // only the newer part has it, and the older one the other value
        for (int id = 1000; id < 1008; id++)
            execute("UPDATE %s SET a = 5 WHERE id = ?", id);
        for (int id : new int[]{ 1008, 1009 })
        {
            execute("DELETE FROM %s WHERE id = ?", id);
            execute("UPDATE %s SET a = 5 WHERE id = ?", id);
        }
        execute("UPDATE %s SET a = 5 WHERE id = 1010");
        Thread.sleep(2000);
        Set<Integer> both = new HashSet<>();
        for (int id = 52; id < 300; id++)
            both.add(id);
        Set<Integer> withSet = new HashSet<>(both);
        for (int id = 1000; id < 1008; id++)
            both.add(id);
        Set<Integer> all = new HashSet<>(both);
        all.addAll(List.of(1008, 1009, 1010));
        Set<Integer> bothOrSix = new HashSet<>(both);
        for (int id = 0; id < 50; id++)
            bothOrSix.add(id);
        beforeAndAfterFlush(() -> {
            assertFoundInPages(all, "{\"a\": 5}");
            assertFoundInPages(both, "{\"a\": 5, \"b\": 1}");
            assertFoundInPages(both, "{\"a\": {\"$gt\": 4, \"$lt\": 6}, \"b\": {\"$ne\": 2, \"$exists\": true}}");
            assertFoundInPages(Set.of(1008, 1009), "{\"a\": 5, \"id\": {\"$lt\": 1010}, \"b\": {\"$exists\": false}}");
            // each member of the $and can be in another part
            assertFoundInPages(bothOrSix, "{\"$or\": [{\"a\": 5, \"b\": 1}, {\"a\": 6, \"c\": 1}]}");
            // no part has the whole set
            assertFoundInPages(withSet, "{\"a\": 5, \"s\": {\"$size\": 2}}");
            assertFoundInPages(withSet, "{\"a\": 5, \"$or\": [{\"s\": {\"$size\": 2}}, {\"b\": 9}]}");
        });
    }

    /**
     * Each of them has the frequent value and only ten have the rare one. To read those with the frequent value would be more than a hundred times as many.
     */
    @Test
    public void testRareAndFrequentValueOfDividedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, tag int, title text, name text, n int, m int, s set<int>, p map<text, double>, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title', 'pattern_paths': 'name'}");
        for (int id = 0; id < 3000; id++)
        {
            boolean isRare = id < 10;
            double degrees = isRare ? 5 : 50;
            execute("INSERT INTO %s (id, tag, title, name, n, m, s, p) VALUES (?, 1, ?, ?, ?, ?, ?, ?)", id, isRare ? "rare red" : "red blue", isRare ? "xrarex" : "xredx", id, id,
                    set(isRare ? 5 : 100 + id % 7), map("lat", degrees, "lon", degrees));
        }
        flush();
        for (int id = 0; id < 3000; id++)
            execute("UPDATE %s SET c = 1 WHERE id = ?", id);
        String[] rare = { "\"n\": {\"$lt\": 10}",
                          "\"title\": {\"$match\": \"rare\"}",
                          "\"title\": {\"$phrase\": \"rare red\"}",
                          "\"name\": {\"$like\": \"%rare%\"}",
                          "\"name\": {\"$like\": \"xra%\"}",
                          "\"s\": {\"$elemMatch\": {\"$gt\": 3, \"$lt\": 8}}",
                          "\"s\": 5",
                          "\"$or\": [{\"n\": {\"$lt\": 5}}, {\"m\": {\"$lt\": 10}}]",
                          "\"$or\": [{\"n\": 1}, {\"m\": {\"$lt\": 10}}]",
                          "\"$or\": [{\"tag\": 1, \"m\": {\"$lt\": 10}}, {\"n\": 1}]",
                          "\"p\": {\"$geoWithin\": {\"box\": {\"southwest\": {\"lat\": 0, \"lon\": 0}, \"northeast\": {\"lat\": 10, \"lon\": 10}}}}" };
        beforeAndAfterFlush(() -> {
            for (String filter : rare)
            {
                for (String frequent : new String[]{ "\"tag\": 1", "\"c\": 1", "\"id\": {\"$gte\": 0}", "\"title\": {\"$match\": \"red\"}" })
                {
                    // a filter has each path once
                    if (filter.contains("title") && frequent.contains("title"))
                        continue;
                    long read = rowsRead();
                    String both = '{' + frequent + ", " + filter + '}';
                    assertThat(executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 100", "{\"filter\": " + both + '}').size()).as(both).isEqualTo(10);
                    // some in vain if the index doesn't know how many match
                    assertThat(rowsRead() - read).as(both).isLessThanOrEqualTo(200);
                }
            }
        });
    }

    /**
     * A search that reads the rows with one of the values finds hardly any with the other, so it looks up which have both.
     */
    @Test
    public void testFrequentValuesThatAreRarelyTogetherInDividedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        Set<Integer> both = new HashSet<>();
        for (int id = 0; id < 3000; id++)
        {
            if (id % 300 == 0)
                both.add(id);
            // some of them have the second value in another part only
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, id % 300 == 0 || id % 2 == 0 ? 1 : 2, id % 600 == 300 || id % 2 == 1 ? 1 : 2);
        }
        flush();
        for (int id = 0; id < 3000; id++)
            execute("UPDATE %s SET c = 1" + (id % 600 == 0 ? ", b = 1" : "") + " WHERE id = ?", id);
        beforeAndAfterFlush(() -> {
            long read = rowsRead();
            assertFoundInPages(both, "{\"a\": 1, \"b\": 1}");
            // each of the many small pages reads some in vain, instead of thousands
            assertThat(rowsRead() - read).isLessThan(1000);
            // the look-ups can need more memory than there is, and the search reads on
            for (int mebibytes : new int[]{ 2, 4, 6, 8, 12, 16, 24, 32 })
            {
                try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, mebibytes + "MiB"))
                {
                    read = rowsRead();
                    assertThat(search("{\"filter\": {\"a\": 1, \"b\": 1}}").size()).as("%d MiB", mebibytes).isEqualTo(10);
                    if (mebibytes >= 24)
                        assertThat(rowsRead() - read).as("%d MiB", mebibytes).isLessThan(100);
                }
            }
        });
        // those that match the first condition are gone, except the ones that match both
        for (int id = 0; id < 3000; id += 2)
        {
            if (id % 300 != 0)
                execute("DELETE FROM %s WHERE id = ?", id);
        }
        beforeAndAfterFlush(() -> {
            long read = rowsRead();
            assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": 1, \"b\": 1}}') LIMIT 100").size()).isEqualTo(10);
            assertThat(rowsRead() - read).isLessThan(100);
        });
    }

    private List<Integer> idsInPages(String expression, int pageSize) throws Throwable
    {
        List<Integer> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : searchRows("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT 5000", pageSize))
            ids.add(row.getInt("id"));
        return ids;
    }

    /**
     * The first value has a new place in many rows, and the others are in another part. The order is that of the rows in one part.
     */
    @Test
    public void testSortByColumnsInSeveralParts() throws Throwable
    {
        Random random = new Random(1);
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, d int, e int, f int, g int, t text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 400; id++)
        {
            execute("INSERT INTO %s (id, a, b, c, d, e, f, g, t) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", id, random.nextInt(5) == 0 ? null : random.nextInt(6), random.nextInt(200),
                    random.nextInt(3), random.nextInt(2), random.nextInt(2), random.nextInt(2), random.nextInt(2), "x".repeat(random.nextInt(2) * 1100) + random.nextInt(5));
            if (id % 150 == 149)
                flush();
        }
        flush();
        for (int id = 0; id < 400; id++)
        {
            int kind = random.nextInt(8);
            if (kind == 0)
                execute("UPDATE %s SET a = ? WHERE id = ?", random.nextInt(6), id);
            else if (kind == 1)
                execute("UPDATE %s SET a = null WHERE id = ?", id);
            else if (kind == 2)
                execute("UPDATE %s SET b = ? WHERE id = ?", random.nextInt(200), id);
            else if (kind == 3)
                execute("UPDATE %s SET a = ?, b = ? WHERE id = ?", random.nextInt(6), random.nextInt(200), id);
            else if (kind == 4)
                execute("UPDATE %s SET t = ?, c = ? WHERE id = ?", "x".repeat(1100) + random.nextInt(5), random.nextInt(4), id);
            else if (kind == 5)
                execute("DELETE FROM %s WHERE id = ?", id);
            if (kind == 5 && random.nextBoolean())
                execute("UPDATE %s SET a = ? WHERE id = ?", random.nextInt(6), id);
            if (id == 200)
                flush();
        }
        List<String> expressions = new ArrayList<>();
        for (String filter : new String[]{ "", "\"filter\": {\"c\": 1}, ", "\"filter\": {\"c\": {\"$ne\": 1}, \"b\": {\"$lt\": 150}}, " })
        {
            for (String sort : new String[]{ "\"a\": 1, \"b\": -1", "\"a\": -1, \"b\": 1", "\"b\": 1, \"a\": 1", "\"t\": 1, \"a\": 1", "\"t\": -1, \"b\": 1", "\"a\": 1, \"id\": -1", "\"id\": -1, \"a\": 1",
                                             "\"a\": {\"order\": \"asc\", \"missing\": \"_last\"}, \"b\": 1", "\"a\": {\"order\": \"desc\", \"missing\": \"_first\"}, \"b\": 1",
                                             "\"g\": 1, \"f\": -1, \"e\": 1, \"d\": -1, \"c\": 1, \"a\": -1, \"b\": 1, \"id\": 1" })
                expressions.add('{' + filter + "\"sort\": {" + sort + "}}");
        }
        assertSameInOnePart(expressions);
    }

    /**
     * The first value can be missing within a column, be one of a collection, or be part of the key.
     */
    @Test
    public void testSortByPathsInSeveralParts() throws Throwable
    {
        Random random = new Random(2);
        String type = createType("CREATE TYPE %s (x int, y int)");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, u frozen<" + type + ">, w " + type + ", m map<text, int>, f frozen<map<text, int>>, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        String[] updates = { "u = {x: null, y: 1}", "u = {x: 2, y: 1}", "u = null", "w = {x: 1, y: null}", "w.x = null", "w.x = 3", "w.y = 2", "w = null",
                             "m = {'x': 1}", "m['x'] = 2", "m['y'] = 1", "m = null", "f = {'x': 3}", "f = {'y': 1}", "f = null", "b = 5", "b = null" };
        for (int part = 0; part < 3; part++)
        {
            for (int id = 0; id < 300; id++)
            {
                if (part == 0)
                    execute("INSERT INTO %s (id, u, w, m, f, b) VALUES (?, {x: 1, y: 2}, {x: 2, y: 2}, {'x': 3}, {'x': 1, 'y': 2}, ?)", id, random.nextInt(10));
                else if (random.nextInt(3) > 0)
                    execute("UPDATE %s SET " + updates[random.nextInt(updates.length)] + " WHERE id = ?", id);
                else if (random.nextInt(10) == 0)
                    execute("DELETE FROM %s WHERE id = ?", id);
            }
            if (part < 2)
                flush();
        }
        List<String> expressions = new ArrayList<>();
        for (String path : new String[]{ "u.x", "w.x", "m.x", "f.x", "f", "b", "id" })
        {
            for (String first : new String[]{ "1", "-1", "{\"order\": \"asc\", \"missing\": \"_last\"}", "{\"order\": \"desc\", \"missing\": \"_first\"}" })
            {
                for (String second : new String[]{ "b", "w.y", "f.x", "f.y", "id" })
                {
                    if (!second.equals(path))
                        expressions.add("{\"sort\": {\"" + path + "\": " + first + ", \"" + second + "\": 1}}");
                }
            }
        }
        assertSameInOnePart(expressions);
    }

    /**
     * @param expressions whose results are the same with the rows in several parts, in pages and after a compaction
     */
    private void assertSameInOnePart(List<String> expressions) throws Throwable
    {
        Map<String, List<Integer>> found = new HashMap<>();
        beforeAndAfterFlush(() -> {
            for (String expression : expressions)
            {
                List<Integer> ids = idsInPages(expression, 1000);
                assertThat(found.computeIfAbsent(expression, key -> ids)).as(expression).isEqualTo(ids);
                assertThat(idsInPages(expression, 7)).as("in pages: %s", expression).isEqualTo(ids);
            }
        });
        compact();
        for (String expression : expressions)
            assertThat(found.get(expression)).as(expression).isEqualTo(idsInPages(expression, 1000));
    }

    /**
     * Only the rows with the first values of the page are read. All of them don't fit the memory of a query, and neither do those with one value that all have.
     */
    @Test
    public void testSortByUpdatedColumnAndAnother() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, votes int, created int, same int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 3000; id++)
            execute("INSERT INTO %s (id, votes, created, same) VALUES (?, ?, ?, 1)", id, id, 10000 - id);
        flush();
        for (int id = 0; id < 3000; id++)
            execute("UPDATE %s SET votes = ?, c = ? WHERE id = ?", 3000 + (3000 - id) / 2, id % 2, id);
        // compares the rows of the memtable
        assertThat(count("{\"same\": 1}")).isEqualTo(3000);
        beforeAndAfterFlush(() -> {
            try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "24MiB"))
            {
                long read = rowsRead();
                assertThat(search("{\"sort\": {\"votes\": -1, \"created\": 1}}")).hasSize(10);
                assertThat(rowsRead() - read).isLessThan(50);
                assertThat(idsInPages("{\"sort\": {\"votes\": -1, \"created\": 1}}", 5000).subList(0, 4)).containsExactly(0, 2, 1, 4);
                assertThat(rowsRead() - read).isLessThan(9100);
                read = rowsRead();
                assertThatThrownBy(() -> search("{\"sort\": {\"same\": 1, \"votes\": -1}}")).isInstanceOf(ExpensiveSearch.class)
                    .hasMessageContaining("those with the same 'same' may be too many for an order by several columns");
                // it is refused before it has read them, and only a few parts without the value were read
                assertThat(rowsRead() - read).isLessThan(50);
            }
        });
    }

    /**
     * The index has only the first bytes of the first value, which many rows have in common. In some searches the conditions are looked up after some of these rows were read.
     */
    @Test
    public void testSortByLongStringsAndAnotherColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, t text, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        Random random = new Random(1);
        for (int id = 0; id < 300; id++)
        {
            String text = "x".repeat(random.nextInt(3) * 130) + random.nextInt(4) + "y".repeat(random.nextInt(2) * 130) + random.nextInt(3);
            execute("INSERT INTO %s (id, t, b, c) VALUES (?, ?, ?, ?)", id, text, id, id % 5);
        }
        flush();
        for (int id = 0; id < 300; id += 2)
            execute("UPDATE %s SET b = ? WHERE id = ?", random.nextInt(50), id);
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
        List<String> expressions = new ArrayList<>();
        for (String filter : new String[]{ "", "\"filter\": {\"c\": 1}, " })
            for (String order : new String[]{ "1", "-1" })
                expressions.add('{' + filter + "\"sort\": {\"t\": " + order + ", \"b\": 1}}");
        assertSameInOnePart(expressions);
    }

    /**
     * One condition leaves few rows to read, and the other one, which was left out, rules out nearly all of these.
     */
    @Test
    public void testSortWithCandidatesAndWideCondition() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, s int, a int, b int, d int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 20_000; id++)
        {
            execute("INSERT INTO %s (id, s, a, b) VALUES (?, ?, ?, ?)", id, id, id < 50 ? 1 : 0, id >= 47 ? 1 : 0);
            if (id % 5000 == 4999)
                flush();
        }
        for (int id = 0; id < 1000; id++)
            execute("UPDATE %s SET d = 1 WHERE id = ?", id);
        assertThat(count("{\"d\": 1}")).isEqualTo(1000);
        beforeAndAfterFlush(() -> {
            long read = rowsRead();
            assertRows(searchFew("{\"filter\": {\"a\": 1, \"b\": 1}, \"sort\": {\"s\": 1}}"), row(47), row(48), row(49));
            assertThat(rowsRead() - read).isLessThan(20);
        });
    }

    /**
     * Each first value has one row, and those that match come last. After the look-ups both walks leave out the others.
     */
    @Test
    public void testSortByColumnsWithLateMatches() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, votes int, created int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 6000; id++)
            execute("INSERT INTO %s (id, votes, created, c) VALUES (?, ?, ?, ?)", id, id, id, id < 5800 ? 0 : 1);
        flush();
        for (int id = 0; id < 6000; id++)
            execute("UPDATE %s SET created = ? WHERE id = ?", -id, id);
        assertThat(count("{\"c\": 1}")).isEqualTo(200);
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
        beforeAndAfterFlush(() -> {
            long read = rowsRead();
            assertRows(searchFew("{\"filter\": {\"c\": 1}, \"sort\": {\"votes\": 1, \"created\": 1}}"), row(5800), row(5801), row(5802));
            assertThat(rowsRead() - read).isLessThan(100);
        });
    }

    /**
     * Each of the conditions matches half of the rows, and both together the last three. To find that out costs less than to look up all that match one of them.
     */
    @Test
    public void testSortWithConditionsThatExcludeEachOther() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, votes int, created int, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 6000; id++)
        {
            execute("INSERT INTO %s (id, votes, created, a, b) VALUES (?, ?, ?, ?, ?)", id, id, id, id % 2, id < 5994 ? 1 - id % 2 : 1);
            if (id % 1000 == 999)
                flush();
        }
        for (int id = 0; id < 6000; id++)
            execute("UPDATE %s SET created = ? WHERE id = ?", -id, id);
        assertThat(count("{\"a\": 1, \"b\": 1}")).isEqualTo(3);
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
        beforeAndAfterFlush(() -> {
            for (String sort : new String[]{ "{\"votes\": 1}", "{\"votes\": 1, \"created\": 1}" })
            {
                long read = rowsRead();
                assertRows(searchFew("{\"filter\": {\"a\": 1, \"b\": 1}, \"sort\": " + sort + '}'), row(5995), row(5997), row(5999));
                assertThat(rowsRead() - read).as(sort).isLessThan(150);
            }
        });
    }

    /**
     * The sort columns are in several parts, of which one or two aren't indexed whole.
     */
    @Test
    public void testSortByColumnsOfRowsThatAreNotWhole() throws Throwable
    {
        for (boolean isAnotherInSeveralParts : new boolean[]{ false, true })
            checkSortByColumnsOfRowsThatAreNotWhole(isAnotherInSeveralParts);
    }

    private void checkSortByColumnsOfRowsThatAreNotWhole(boolean isAnotherInSeveralParts) throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, f frozen<map<text, int>>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 9; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?) USING TIMESTAMP 1", id, id % 3, id);
        flush();
        // a client can't write such a long key, but a replica takes it
        Map<String, Integer> tooLong = Map.of("x".repeat(1050), 1);
        new RowUpdateBuilder(currentTableMetadata(), 2, 0).noRowMarker().add("b", 10).add("f", tooLong).build().applyUnsafe();
        new RowUpdateBuilder(currentTableMetadata(), 2, 5).noRowMarker().add("a", 0).add("f", tooLong).build().applyUnsafe();
        flush();
        new RowUpdateBuilder(currentTableMetadata(), 3, 5).noRowMarker().add("b", 1).add("f", tooLong).build().applyUnsafe();
        if (isAnotherInSeveralParts)
            execute("UPDATE %s USING TIMESTAMP 3 SET b = 20 WHERE id = 1");
        beforeAndAfterFlushAndCompaction(() -> {
            assertThat(idsInPages("{\"sort\": {\"a\": 1, \"b\": 1}}", 100)).containsExactly(isAnotherInSeveralParts ? new Integer[]{ 5, 3, 6, 0, 4, 7, 1, 2, 8 } : new Integer[]{ 5, 3, 6, 0, 1, 4, 7, 2, 8 });
            assertThat(idsInPages("{\"sort\": {\"a\": -1, \"b\": 1}}", 2)).containsExactly(isAnotherInSeveralParts ? new Integer[]{ 2, 8, 4, 7, 1, 5, 3, 6, 0 } : new Integer[]{ 2, 8, 1, 4, 7, 5, 3, 6, 0 });
        });
    }

    /**
     * The conditions are looked up in the middle of the rows with the same first value, when the search has come to those with later ones already.
     */
    @Test
    public void testSortByColumnsWithLookUpsInAGroup() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 900; id++)
            execute("INSERT INTO %s (id, a, b, c) VALUES (?, ?, ?, ?)", id, id / 90, id, id % 30);
        flush();
        for (int id = 0; id < 900; id++)
            execute("UPDATE %s SET b = ? WHERE id = ?", -id, id);
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
        beforeAndAfterFlush(() -> {
            for (int matches = 1; matches <= 10; matches++)
            {
                int end = matches;
                for (int order : new int[]{ 1, -1 })
                {
                    Integer[] expected = IntStream.range(0, 900).boxed().filter(id -> id % 30 < end)
                                                  .sorted(Comparator.<Integer>comparingInt(id -> order * (id / 90)).thenComparing(Comparator.reverseOrder())).toArray(Integer[]::new);
                    assertThat(idsInPages("{\"filter\": {\"c\": {\"$lt\": " + end + "}}, \"sort\": {\"a\": " + order + ", \"b\": 1}}", 7)).as("c < %d, order %d", end, order).containsExactly(expected);
                }
            }
        });
    }

    /**
     * Few of the rows with the same first value match, and to read all of them takes more memory than a search has.
     */
    @Test
    public void testSortByColumnsWithFewMatchesInAGroup() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, same int, votes int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 3000; id++)
            execute("INSERT INTO %s (id, same, votes, c) VALUES (?, 1, ?, ?)", id, id, id % 20 == 0 ? 1 : id % 2 + 2);
        flush();
        for (int id = 0; id < 3000; id++)
            execute("UPDATE %s SET votes = ? WHERE id = ?", 3000 - id, id);
        // so many match that they aren't looked up at first
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
        assertThat(count("{\"same\": 1}")).isEqualTo(3000);
        beforeAndAfterFlush(() -> {
            try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "24MiB"))
            {
                long read = rowsRead();
                assertThat(idsInPages("{\"filter\": {\"c\": 1}, \"sort\": {\"same\": 1, \"votes\": 1}}", 5000)).isEqualTo(IntStream.range(1, 151).map(i -> 3000 - 20 * i).boxed().collect(Collectors.toList()));
                assertThat(rowsRead() - read).isLessThan(600);
            }
        });
    }

    private void createRowsWithAnotherColumnUpdated() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, kind int, votes int, created int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 6000; id++)
        {
            execute("INSERT INTO %s (id, kind, votes, created) VALUES (?, ?, ?, ?)", id, id % 5, id, -id);
            if (id == 2999)
                flush();
        }
        flush();
        for (int id = 0; id < 6000; id++)
            execute("UPDATE %s SET c = 1 WHERE id = ?", id);
        flush();
    }

    /**
     * No row has sort columns in several parts, or only one that comes late in the order. The search doesn't go through the others to find out.
     */
    @Test
    public void testSortByColumnsOfOnePart() throws Throwable
    {
        createRowsWithAnotherColumnUpdated();
        checkFewSteps("{\"sort\": {\"votes\": 1, \"created\": 1}}", row(0), row(1), row(2));
        checkFewSteps("{\"sort\": {\"kind\": 1, \"created\": 1}}", row(5995), row(5990), row(5985));
        for (int id = 6000; id < 6010; id++)
            execute("INSERT INTO %s (id, kind, votes, created) VALUES (?, 5, ?, 0)", id, id);
        execute("UPDATE %s SET created = 1 WHERE id = 5999");
        beforeAndAfterFlush(() -> checkFewSteps("{\"sort\": {\"votes\": 1, \"created\": 1}}", row(0), row(1), row(2)));
    }

    private void checkFewSteps(String sort, Object[]... rows) throws Throwable
    {
        // the first one with an order loads the keys for it
        assertRows(searchFew(sort), rows);
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_000_000))
        {
            assertRows(searchFew(sort), rows);
        }
    }

    /**
     * The rows with a lesser first value don't match, whichever part of a row has it.
     */
    @Test
    public void testFilterOnTheFirstOfSeveralSortColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, kind int, created int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 3000; id++)
            execute("INSERT INTO %s (id, kind, created) VALUES (?, ?, ?)", id, id / 1000, 10000 - id);
        flush();
        for (int id = 0; id < 3000; id++)
            execute("UPDATE %s SET c = 1 WHERE id = ?", id);
        execute("UPDATE %s SET kind = 2 WHERE id = 5");
        execute("UPDATE %s SET kind = 0 WHERE id = 2999");
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
        beforeAndAfterFlush(() -> {
            long read = rowsRead();
            String select = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3";
            assertRows(execute(select, "{\"filter\": {\"kind\": 2}, \"sort\": {\"kind\": 1, \"created\": 1}}"), row(2998), row(2997), row(2996));
            assertRows(execute(select, "{\"filter\": {\"kind\": 2}, \"sort\": {\"kind\": 1, \"created\": -1}}"), row(5), row(2000), row(2001));
            assertThat(rowsRead() - read).isLessThan(100);
        });
    }

    /**
     * Another client changes the first value between two pages.
     */
    @Test
    public void testSortByColumnsThatChangeBetweenPages() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 40; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, id / 10, id);
        flush();
        for (int id = 0; id < 40; id++)
            execute("UPDATE %s SET b = ? WHERE id = ?", 100 - id, id);
        // the first page ends within the rows with a = 0
        Iterator<com.datastax.driver.core.Row> rows = executeNetWithPaging("SELECT id FROM %s WHERE expr(" + index + ", '{\"sort\": {\"a\": 1, \"b\": 1}}') LIMIT 100", 5).iterator();
        List<Integer> found = new ArrayList<>();
        for (int i = 0; i < 5; i++)
            found.add(rows.next().getInt("id"));
        assertThat(found).containsExactly(9, 8, 7, 6, 5);
        // to a later place, and to one that was passed
        execute("UPDATE %s SET a = 2 WHERE id = 3");
        execute("UPDATE %s SET a = -1 WHERE id = 20");
        flush();
        while (rows.hasNext())
            found.add(rows.next().getInt("id"));
        assertThat(found).doesNotHaveDuplicates().hasSize(39).doesNotContain(20);
        assertThat(found.indexOf(3)).isGreaterThan(found.indexOf(10));
    }

    /**
     * Few rows match each member of an $and, and hardly any both.
     */
    @Test
    public void testAlternativesOfDividedRowsWithTwoRareValues() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, d int, e int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 6000; id++)
            execute("INSERT INTO %s (id, a, b, c, d) VALUES (?, ?, ?, ?, ?)", id, id % 20, id / 20 % 20, id % 30, id / 30 % 30);
        flush();
        for (int id = 0; id < 6000; id++)
            execute("UPDATE %s SET e = 1 WHERE id = ?", id);
        beforeAndAfterFlush(() -> {
            long read = rowsRead();
            // a 20th and a 30th of the rows match one member of an alternative
            assertThat(executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 100", "{\"filter\": {\"$or\": [{\"a\": 1, \"b\": 2}, {\"c\": 3, \"d\": 4}]}}").size()).isEqualTo(22);
            assertThat(rowsRead() - read).isEqualTo(22);
        });
    }

    /**
     * An alternative that no part can decide keeps the $or from telling which rows match, whatever its other alternatives match.
     */
    @Test
    public void testAlternativesOfDividedRowsThatNoPartDecides() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, x int, a int, b int, c int, s text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'pattern_paths': 's'}");
        for (int id = 0; id < 4000; id++)
            execute("INSERT INTO %s (id, x, a, b, s) VALUES (?, ?, ?, ?, 'xcommonx')", id, id % 20, id / 400 == 0 ? 1 : 2, id % 400 < 100 ? 1 : id % 9);
        flush();
        for (int id = 0; id < 4000; id++)
            execute("UPDATE %s SET c = 2 WHERE id = ?", id);
        beforeAndAfterFlush(() -> {
            for (String other : new String[]{ "\"$or\": [{\"a\": 1, \"b\": 1}, {\"c\": {\"$ne\": 1}}]", "\"$or\": [{\"c\": {\"$ne\": 1}}, {\"a\": 1, \"b\": 1}]",
                                              "\"s\": {\"$like\": \"%common%\"}", "\"b\": {\"$in\": [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]}" })
            {
                long read = rowsRead();
                assertThat(executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", "{\"filter\": {\"x\": 1, " + other + "}}").size()).as(other).isEqualTo(10);
                assertThat(rowsRead() - read).as(other).isLessThanOrEqualTo(12);
            }
        });
    }

    /**
     * A condition with too many matches to look them up is tested on the rows that another one leaves. Its second alternative needs a value that no part can decide.
     */
    @Test
    public void testCountWithAlternativeThatNoPartDecides() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, x int, a int, b int, s set<int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 4000; id++)
            execute("INSERT INTO %s (id, x, b, s) VALUES (?, ?, 1, {1})", id, id < 10 ? 1 : 2);
        flush();
        for (int id = 0; id < 4000; id++)
            execute("UPDATE %s SET s = s + {2}, a = ? WHERE id = ?", id >= 5 ? 1 : 2, id);
        execute("UPDATE %s SET s = s + {3} WHERE id = 9");
        beforeAndAfterFlush(() -> {
            assertThat(count("{\"x\": 1, \"$or\": [{\"a\": 1}, {\"b\": 1, \"s\": {\"$size\": 2}}]}")).isEqualTo(10);
            assertThat(count("{\"x\": 1, \"$or\": [{\"a\": 7}, {\"b\": 1, \"s\": {\"$size\": 2}}]}")).isEqualTo(9);
        });
    }

    /**
     * The first condition matches too many rows for the memory of the look-ups, and the second one few.
     */
    @Test
    public void testLookUpsWithoutMemoryForOneCondition() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 6000; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, id, id);
        flush();
        for (int id = 0; id < 6000; id++)
            execute("UPDATE %s SET c = 1 WHERE id = ?", id);
        flush();
        for (int mebibytes : new int[]{ 24, 32, 48 })
        {
            try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, mebibytes + "MiB"))
            {
                for (String filter : new String[]{ "{\"b\": {\"$gte\": 1000}, \"a\": {\"$lt\": 1005}}", "{\"a\": {\"$lt\": 1005}, \"b\": {\"$gte\": 1000}}" })
                {
                    long read = rowsRead();
                    assertThat(executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 100", "{\"filter\": " + filter + '}').size()).isEqualTo(5);
                    assertThat(rowsRead() - read).as("%d MiB: %s", mebibytes, filter).isLessThan(200);
                }
            }
        }
    }

    /**
     * Many rows match each of the conditions, but few of the divided ones, which are a quarter of all.
     */
    @Test
    public void testFrequentValuesWithFewDividedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, e int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 6000; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, id % 40, id / 40 % 40);
        flush();
        for (int id = 0; id < 6000; id++)
        {
            if ((id * 31 + 7) % 11 < 3)
                execute("UPDATE %s SET e = 1 WHERE id = ?", id);
        }
        beforeAndAfterFlush(() -> {
            long read = rowsRead();
            assertThat(search("{\"filter\": {\"a\": 1, \"b\": 2}}").size()).isEqualTo(4);
            assertThat(rowsRead() - read).isLessThan(25);
        });
    }

    /**
     * To look up the parts of all rows with a frequent value takes more steps than this search has, and a page needs only some of them.
     */
    @Test
    public void testPageOfDividedRowsWithFrequentValue() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 3000; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, 1, ?)", id, id);
        flush();
        for (int id = 0; id < 3000; id++)
            execute("UPDATE %s SET c = 1 WHERE id = ?", id);
        // compares the rows of the memtable, which counts as well
        assertThat(count("{\"a\": 1}")).isEqualTo(3000);
        beforeAndAfterFlush(() -> {
            try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 300_000))
            {
                assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": 1}}') LIMIT 5").size()).isEqualTo(5);
            }
        });
    }

    /**
     * A page can end between them, and between two parts of one of them.
     */
    @Test
    public void testDividedRowsWithOneToken() throws Throwable
    {
        createTable("CREATE TABLE %s (id blob PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        List<ByteBuffer> keys = new ArrayList<>();
        for (int i = 0; i < 6; i++)
            keys.add(Util.generateMurmurCollision(ByteBufferUtil.bytes("one_token"), (byte) i));
        for (ByteBuffer key : keys)
            execute("UPDATE %s SET a = 5, b = 1 WHERE id = ?", key);
        flush();
        for (ByteBuffer key : keys)
            execute("UPDATE %s SET a = 5 WHERE id = ?", key);
        beforeAndAfterFlush(() -> {
            for (int pageSize = 1; pageSize < 5; pageSize++)
            {
                List<ByteBuffer> found = new ArrayList<>();
                for (com.datastax.driver.core.Row row : executeNetWithPaging("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": 5, \"b\": 1}}')", pageSize))
                    found.add(row.getBytes("id"));
                assertThat(found).containsExactlyInAnyOrderElementsOf(keys);
            }
        });
    }

    /**
     * Each of the two matches many rows, and both only few, which the search has to know before it leaves them to the read.
     */
    @Test
    public void testFrequentWordsThatAreRarelyTogether() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, t text, s text, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't', 'pattern_paths': 's'}");
        for (int id = 0; id < 4000; id++)
        {
            boolean isBoth = id % 400 == 0;
            execute("INSERT INTO %s (id, t, s) VALUES (?, ?, ?)", id, isBoth ? "red blue" : id % 2 == 0 ? "red" : "blue", isBoth ? "xabcdx" : id % 2 == 0 ? "xabcx" : "xbcdx");
        }
        flush();
        for (int id = 0; id < 4000; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        flush();
        for (String filter : new String[]{ "{\"t\": {\"$match\": {\"query\": \"red blue\", \"minimumShouldMatch\": 2}}}", "{\"s\": {\"$like\": \"%abcd%\"}}" })
        {
            long read = rowsRead();
            assertThat(search("{\"filter\": " + filter + '}').size()).as(filter).isEqualTo(10);
            assertThat(rowsRead() - read).as(filter).isEqualTo(10);
            read = rowsRead();
            assertThat(count(filter)).as(filter).isEqualTo(10);
            assertThat(rowsRead() - read).as(filter).isLessThanOrEqualTo(10);
        }
    }

    /**
     * The list of divided rows has a row of a memtable once for each write.
     */
    @Test
    public void testDividedRowsWrittenManyTimes() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 4000; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, ?)", id, id);
        flush();
        for (int i = 0; i < 60; i++)
        {
            for (int id = 0; id < 4000; id += 100)
                execute("UPDATE %s SET b = ? WHERE id = ?", i, id);
        }
        beforeAndAfterFlush(() -> {
            long read = rowsRead();
            assertThat(count("{\"a\": {\"$lte\": 3000}}")).isEqualTo(3001);
            assertThat(rowsRead() - read).isZero();
        });
    }

    /**
     * The keys of the rows to read take more than the memory of a query, and all rows are read instead.
     */
    @Test
    public void testCountWithLongKeys() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        String start = "k".repeat(1 << 15);
        for (int i = 0; i < 100; i++)
            execute("UPDATE %s SET a = 1 WHERE id = ?", start + i);
        flush();
        for (int i = 0; i < 100; i++)
            execute("UPDATE %s SET a = 2 WHERE id = ?", start + i);
        assertCount(100, true, "{\"a\": 2}");
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "4MiB"))
        {
            assertCount(100, false, "{\"a\": 2}");
        }
    }

    /**
     * So many divided rows match that the read of the rows tests them. To collect all rows of the range to find that out takes twice as many steps as this search has.
     */
    @Test
    public void testWideRangeWithManyDividedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 60000; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, ?)", id, id);
        flush();
        compact();
        for (int id = 0; id < 60000; id += 2)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        flush();
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 80000))
        {
            assertRows(executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3", "{\"filter\": {\"a\": {\"$lte\": 50000}}, \"sort\": {\"a\": -1}}"), row(50000), row(49999), row(49998));
        }
    }

    /**
     * To go through all rows of the memtable takes more steps than this count has.
     */
    @Test
    public void testCountOfRareValueInLargeMemtable() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 20; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, ?)", id, id % 2);
        flush();
        execute("UPDATE %s SET b = 1 WHERE id = 3");
        for (int id = 100; id < 20000; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, ?)", id, id < 105 ? 1 : 2);
        assertCount(15, true, "{\"a\": 1}");
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 100_000))
        {
            assertCount(15, true, "{\"a\": 1}");
            assertCount(15, true, "{\"a\": 1, \"b\": {\"$ne\": 7}}");
        }
    }

    /**
     * These searches read the rows for their place before the first one, so only those that match. The matches are few in each SSTable and too many in all.
     */
    @Test
    public void testPlacesOfDividedRowsOfManySSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, t text, u text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't, u'}");
        for (int id = 0; id < 4000; id++)
        {
            execute("INSERT INTO %s (id, a, b, c, t) VALUES (?, ?, ?, ?, 'red')", id, id, id, id % 4);
            if (id % 500 == 499)
                flush();
        }
        for (int id = 0; id < 4000; id++)
            execute("UPDATE %s SET a = ?, u = 'red' WHERE id = ?", -id, id);
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
        beforeAndAfterFlush(() -> {
            for (String sort : new String[]{ "{\"a\": 1, \"b\": 1}", "{\"$search\": {\"query\": \"red\", \"path\": [\"t\", \"u\"]}}" })
            {
                long read = rowsRead();
                assertThat(search("{\"filter\": {\"c\": 1}, \"sort\": " + sort + '}')).as(sort).hasSize(10);
                assertThat(rowsRead() - read).as(sort).isLessThan(1200);
            }
        });
        for (int id = 0; id < 4000; id++)
        {
            execute("DELETE FROM %s WHERE id = ?", id);
            execute("INSERT INTO %s (id, a, b, c) VALUES (?, ?, 1, ?)", id, id, id % 4);
        }
        beforeAndAfterFlush(() -> {
            long read = rowsRead();
            assertRows(execute("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"c\": 1}, \"sort\": {\"a\": -1}}') LIMIT 2"), row(3997), row(3993));
            assertThat(rowsRead() - read).isLessThan(1200);
        });
    }

    /**
     * Each row that is read matches, so to look up which do would only cost steps, more than this search has.
     */
    @Test
    public void testLongPageOfDividedRowsThatMatch() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 4000; id++)
            execute("INSERT INTO %s (id, a, c) VALUES (?, ?, 1)", id, id);
        flush();
        for (int id = 0; id < 4000; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        flush();
        search("{\"sort\": {\"a\": -1}}");
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 6_500_000))
        {
            for (String filter : new String[]{ "{\"c\": 1}", "{\"a\": {\"$gte\": 0}}" })
                assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1000", "{\"filter\": " + filter + ", \"sort\": {\"a\": -1}}").size()).as(filter).isEqualTo(1000);
        }
    }

    /**
     * Half of the rows match, so a walk finds them after a few. To look up all that match takes more steps than this search has, in how many SSTables and memtables they ever are.
     */
    @Test
    public void testFrequentFilterOfRowsInManySources() throws Throwable
    {
        String[] columns = { "a", "b", "d", "e", "f", "g" };
        for (int sstables : new int[]{ 1, 2, 5 })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, d int, e int, f int, g int)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            for (int part = 0; part <= sstables; part++)
            {
                for (int id = 0; id < 6000; id++)
                    execute("UPDATE %s SET " + columns[part] + " = ?, c = ? WHERE id = ?", id, id % 2, id);
                // the last part stays in the memtable
                if (part < sstables)
                    flush();
            }
            beforeAndAfterFlush(() -> {
                // compares the rows of the memtable, which counts as well
                search("{\"sort\": {\"a\": -1}}");
                try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 500_000))
                {
                    assertRows(searchFew("{\"filter\": {\"c\": 1}, \"sort\": {\"a\": -1}}"), row(5999), row(5997), row(5995));
                }
            });
        }
    }

    /**
     * The rows of each SSTable are few enough to look up those that match, and all together aren't. To look them up takes more steps than this search has.
     */
    @Test
    public void testDividedRowsOfManySSTables() throws Throwable
    {
        for (boolean isCompacted : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, d int, e int, t text)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 't'}");
            for (int id = 0; id < 4000; id++)
            {
                execute("INSERT INTO %s (id, a, c, d, e, t) VALUES (?, ?, 1, ?, ?, ?)", id, id, id % 8, id / 1000, id == 9 ? "red" : "blue");
                if (id % 500 == 499)
                    flush();
            }
            if (isCompacted)
                compact();
            for (int id = 0; id < 4000; id++)
                execute("UPDATE %s SET b = 1 WHERE id = ?", id);
            DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
            beforeAndAfterFlush(() -> {
                // compares the rows of the memtable, which counts as well
                search("{\"sort\": {\"a\": -1}}");
                try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_000_000))
                {
                    String select = "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3";
                    assertRows(executeLocalSearch(select, "{\"filter\": {\"c\": 1}, \"sort\": {\"a\": -1}}"), row(3999), row(3998), row(3997));
                    assertRows(executeLocalSearch(select, "{\"filter\": {\"c\": 1}, \"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"t\"}}}"), row(9));
                    // each member matches few
                    assertRows(executeLocalSearch(select, "{\"filter\": {\"$or\": [{\"d\": 1}, {\"d\": 2}, {\"d\": 3}, {\"d\": 4}, {\"d\": 5}, {\"d\": 6}]}, \"sort\": {\"a\": -1}}"),
                               row(3998), row(3997), row(3996));
                }
                // these are looked up
                DividedRows.lookUps = DividedRows.LookUpsOfOrder.BY_PRICE;
                long read = rowsRead();
                assertRows(execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3", "{\"filter\": {\"d\": 0}, \"sort\": {\"a\": -1}}"), row(3992), row(3984), row(3976));
                assertThat(rowsRead() - read).isLessThan(8);
                // all that match come after the others, so they are looked up after some reads
                DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
                read = rowsRead();
                assertRows(execute("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3", "{\"filter\": {\"e\": 0}, \"sort\": {\"a\": -1}}"), row(999), row(998), row(997));
                assertThat(rowsRead() - read).isLessThan(500);
            });
        }
    }

    @Test
    public void testCountWithManyDividedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 800; id++)
            execute("UPDATE %s SET a = 1 WHERE id = ?", id);
        flush();
        for (int id = 0; id < 805; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        execute("DELETE a FROM %s WHERE id = 7");
        beforeAndAfterFlush(() -> {
            // those with a value in one of their parts aren't read, unless another part can take it away
            long read = rowsRead();
            assertCount(6, true, "{\"a\": {\"$exists\": false}}");
            assertThat(rowsRead() - read).isLessThanOrEqualTo(1);
            assertCount(805, true, "{}");
        });
        for (int id = 1000; id < 4000; id++)
            execute("UPDATE %s SET a = 1 WHERE id = ?", id);
        flush();
        for (int id = 1000; id < 4000; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        beforeAndAfterFlush(() -> assertCount(3805, true, "{\"a\": {\"$ne\": 2}}"));
        compact();
        assertCount(3805, true, "{\"a\": {\"$ne\": 2}}");
    }

    @Test
    public void testCountWithManyDividedRowsInManySSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 4000; id++)
        {
            execute("INSERT INTO %s (id, a) VALUES (?, ?)", id, id < 3000 ? 1 : 2);
            if (id % 800 == 799)
                flush();
        }
        for (int id = 0; id < 4000; id++)
        {
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
            if (id % 800 == 799)
                flush();
        }
        assertCount(4000, true, "{}");
        assertCount(3000, true, "{\"a\": 1}");
        assertCount(1000, true, "{\"a\": 2}");
    }

    /**
     * The first of them that are read are a sample of a small part of the rows only.
     */
    @Test
    public void testDividedRowsBesideEachOther() throws Throwable
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
        for (int round = 0; round < 5; round++)
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            List<Integer> byToken = new ArrayList<>();
            for (int id = 0; id < 5000; id++)
                byToken.add(id);
            byToken.sort(Comparator.comparing(id -> getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(id))));
            int divided = 1030 + random.nextInt(150);
            int first = random.nextInt(100);
            int percent = 35 + random.nextInt(10);
            int matches = 0;
            int matchesOfDivided = 0;
            for (int i = 0; i < byToken.size(); i++)
            {
                boolean isDivided = i >= first && i < first + divided;
                boolean isMatch = random.nextInt(100) < (isDivided ? percent : 60);
                matches += isMatch ? 1 : 0;
                matchesOfDivided += isDivided && isMatch ? 1 : 0;
                execute("INSERT INTO %s (id, a) VALUES (?, ?)", byToken.get(i), isMatch ? 1 : 2);
            }
            flush();
            for (int id : byToken.subList(first, first + divided))
                execute("UPDATE %s SET b = 1 WHERE id = ?", id);
            flush();
            String as = String.format("seed %d, %d divided from %d on, %d match", seed, divided, first, matchesOfDivided);
            long read = rowsRead();
            assertThat(count("{\"a\": 1}")).as(as).isEqualTo(matches);
            assertThat(rowsRead() - read).as(as).isZero();
        }
    }

    /**
     * The few of them that a search of some tokens can find are the first rows there, and the others are outside.
     */
    @Test
    public void testDividedRowsAtTheStartOfTheTokens() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, n int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        List<Integer> byToken = new ArrayList<>();
        for (int id = 0; id < 5000; id++)
            byToken.add(id);
        byToken.sort(Comparator.comparing(id -> getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(id))));
        for (int i = 0; i < byToken.size(); i++)
            execute("INSERT INTO %s (id, a, n) VALUES (?, ?, ?)", byToken.get(i), i % 4 == 0 ? 2 : 1, -i);
        flush();
        for (int i = 0; i < byToken.size(); i++)
        {
            if (i < 100 || i >= 2500)
                execute("UPDATE %s SET b = 1 WHERE id = ?", byToken.get(i));
        }
        flush();
        DividedRows.lookUps = DividedRows.LookUpsOfOrder.NEVER;
        long read = rowsRead();
        assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": 1}, \"sort\": {\"n\": -1}}') AND token(id) <= token(?) LIMIT 50", byToken.get(2499)).size()).isEqualTo(50);
        // these and the others up to the last of them, a quarter of the rows
        assertThat(rowsRead() - read).isLessThanOrEqualTo(67);
    }

    /**
     * Many rows match in the table, but few in a 20th of the tokens. A node is asked for some of them, too.
     */
    @Test
    public void testDividedRowsInAPartOfTheTokens() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, n int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        List<Integer> byToken = new ArrayList<>();
        for (int id = 0; id < 5000; id++)
        {
            byToken.add(id);
            execute("INSERT INTO %s (id, a, n) VALUES (?, ?, ?)", id, id % 4, -id);
        }
        byToken.sort(Comparator.comparing(id -> getCurrentColumnFamilyStore().decorateKey(Int32Type.instance.decompose(id))));
        flush();
        for (int id = 0; id < 5000; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        flush();
        for (String filter : new String[]{ "{\"a\": 2}", "{\"$or\": [{\"a\": 2, \"b\": {\"$ne\": 0}}, {\"n\": 1}]}" })
        {
            long read = rowsRead();
            assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", ?) AND token(id) <= token(?) LIMIT 20", "{\"filter\": " + filter + ", \"sort\": {\"n\": -1}}", byToken.get(249)).size()).isEqualTo(20);
            assertThat(rowsRead() - read).as(filter).isEqualTo(20);
        }
    }

    /**
     * The time of a drop can be older than that of cells, which don't count without their column either.
     */
    @Test
    public void testCountAfterDropWithAnOlderTime() throws Throwable
    {
        for (boolean isAddedAgain : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, x int, m map<text, int>)");
            disableCompaction();
            execute("INSERT INTO %s (id, a) VALUES (1, 3)");
            execute("UPDATE %s USING TIMESTAMP 100 SET x = 1, m['k'] = 1 WHERE id = 2");
            flush();
            execute("UPDATE %s USING TIMESTAMP 10 SET x = 1, m['k'] = 1 WHERE id = 3");
            // only the drop flushes this one
            execute("UPDATE %s USING TIMESTAMP 100 SET x = 1 WHERE id = 4");
            for (String column : new String[]{ "x", "m" })
            {
                alterTable("ALTER TABLE %s DROP " + column + " USING TIMESTAMP 50");
                if (isAddedAgain)
                    alterTable("ALTER TABLE %s ADD " + column + (column.equals("x") ? " int" : " map<text, int>"));
            }
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            int rows = execute("SELECT id FROM %s").size();
            assertThat(rows).isEqualTo(isAddedAgain ? 3 : 1);
            CheckedFunction check = () -> {
                assertCount(rows, true, "{}");
                assertCount(rows, true, "{\"a\": {\"$ne\": 7}}");
                assertCount(rows - 1, true, "{\"id\": {\"$gt\": 1}}");
                assertCount(rows - 1, true, "{\"a\": {\"$exists\": false}}");
                assertThat(search("{\"filter\": {}}").size()).isEqualTo(rows);
            };
            check.apply();
            compact();
            check.apply();
            execute("UPDATE %s SET a = null WHERE id = 2");
            beforeAndAfterFlush(check);
            compact();
            check.apply();
        }
    }

    /**
     * The Java driver can't read a response with facets and a warning, as that of a search by a vector above ONE would be.
     */
    @Test
    public void testFacetsAtQuorum()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, v vector<float, 2>)");
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        for (int id = 0; id < 10; id++)
            execute("INSERT INTO %s (id, a, b, v) VALUES (?, 1, ?, [1, 1])", id, id);
        for (String search : new String[]{ "WHERE expr(" + index + ", '{\"filter\": {\"a\": 1}, \"sort\": {\"b\": -1}}') LIMIT 3", "ORDER BY v ANN OF [1, 1] LIMIT 3" })
        {
            Statement query = new SimpleStatement(formatQuery("SELECT id FROM %s " + search)).setConsistencyLevel(ConsistencyLevel.QUORUM);
            List<String> warnings = sessionNet().execute(query).getExecutionInfo().getWarnings();
            if (search.startsWith("ORDER BY"))
                assertThat(warnings).anyMatch(warning -> warning.contains("QUORUM"));
            else
                assertThat(warnings).isEmpty();
            query = new SimpleStatement(formatQuery("SELECT id FROM %s " + search + " FACET BY a")).setConsistencyLevel(ConsistencyLevel.QUORUM);
            ResultSet result = sessionNet().execute(query);
            assertThat(result.all()).hasSize(3);
            assertThat(UTF8Type.instance.compose(result.getExecutionInfo().getIncomingPayload().get("facets"))).isEqualTo("{\"a\": [{\"value\": 1, \"count\": 10}]}");
        }
    }

    @Test
    public void testAggregatesOfSortedSearch() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 20; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, ?, ?)", id, id % 2, id < 5 ? null : id);
        String function = createFunction(KEYSPACE, "int, int", "CREATE FUNCTION %s (first int, next int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return first == null ? next : first;'");
        String first = createAggregate(KEYSPACE, "int", "CREATE AGGREGATE %s (int) SFUNC " + shortFunctionName(function) + " STYPE int");
        for (String sort : new String[]{ "{\"b\": 1}", "{\"b\": -1}" })
        {
            String expression = "{\"filter\": {\"a\": 1}, \"sort\": " + sort + '}';
            long before = countedFromLists();
            assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", expression), row(10L));
            assertThat(countedFromLists() - before).isOne();
            assertRows(executeLocalSearch("SELECT max(b), count(b) FROM %s WHERE expr(" + index + ", ?)", expression), row(19, 8L));
            // the value of the first row
            assertRows(executeLocalSearch("SELECT b, count(*) FROM %s WHERE expr(" + index + ", ?)", expression), row(sort.contains("-1") ? 19 : null, 10L));
            // a user's own aggregate sees the order
            assertRows(executeLocalSearch("SELECT " + first + "(b) FROM %s WHERE expr(" + index + ", ?)", expression), row(sort.contains("-1") ? 19 : 5));
        }
    }

    @Test
    public void testCountsBesideWrites() throws Throwable
    {
        checkCountsBesideWrites(false);
    }

    @Test
    public void testCountsBesideWritesFlushesAndCompactions() throws Throwable
    {
        checkCountsBesideWrites(true);
    }

    /**
     * The writes don't change which rows match.
     */
    private void checkCountsBesideWrites(boolean isFlushed) throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        int rows = 1000;
        for (int id = 0; id < rows; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, 3, ?)", id, id % 2);
        String[] updates = { formatQuery("UPDATE %s SET c = ? WHERE id = ?"), formatQuery("UPDATE %s SET c = ?, a = 3 WHERE id = ?") };
        AtomicBoolean isOver = new AtomicBoolean();
        List<CompletableFuture<Void>> writers = new ArrayList<>();
        for (int i = 0; i < 2; i++)
        {
            Random random = new Random(i);
            writers.add(CompletableFuture.runAsync(() -> {
                while (!isOver.get())
                    executeFormattedQuery(updates[random.nextInt(2)], random.nextInt(), random.nextInt(rows));
            }));
        }
        try
        {
            long before = countedFromLists();
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            for (int i = 1; System.nanoTime() < end; i++)
            {
                assertThat(count("{\"a\": 3}")).isEqualTo(rows);
                assertThat(count("{\"a\": 3, \"b\": 1}")).isEqualTo(rows / 2);
                if (isFlushed && i % 25 == 0)
                    flush();
                if (isFlushed && i % 100 == 0)
                    compact();
            }
            assertThat(countedFromLists()).isGreaterThan(before);
        }
        finally
        {
            isOver.set(true);
            for (CompletableFuture<Void> writer : writers)
                writer.join();
        }
    }

    private OptionalLong countIn(Range<PartitionPosition> range, String expression)
    {
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand("SELECT count(*) FROM %s WHERE expr(" + index + ", '" + expression + "')");
        return ((JsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index)).countRanges(command, List.of(range), PageLimit.ofSteps(command));
    }

    private void assertNumberOfWords(String paths, int least, Integer... ids) throws Throwable
    {
        Object[][] rows = new Object[ids.length][];
        for (int i = 0; i < ids.length; i++)
            rows[i] = row(ids[i]);
        String words = "\"query\": \"red fox blue\", \"minimumShouldMatch\": " + least;
        String filter = "{\"filter\": {\"" + paths + "\": {\"$match\": {" + words + "}}}}";
        assertRowsIgnoringOrder(search(filter), rows);
        assertRows(executeLocalSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", ?)", filter), row((long) ids.length));
        assertRowsIgnoringOrder(search("{\"sort\": {\"$search\": {" + words + ", \"path\": [\"" + paths.replace(", ", "\", \"") + "\"]}}}"), rows);
    }

    @Test
    public void testWordsInEntriesOfMap() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, m map<text, text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'm.*'}");
        execute("INSERT INTO %s (id, m) VALUES (1, {'a': 'red'})");
        flush();
        execute("UPDATE %s SET m['b'] = 'blue' WHERE id = 1");
        beforeAndAfterFlushAndCompaction(() -> {
            assertRows(search("{\"filter\": {\"m.a, m.b\": {\"$match\": \"red blue\"}}}"), row(1));
            assertRows(search("{\"filter\": {\"m.a\": {\"$match\": \"red\"}, \"m.b\": {\"$match\": \"blue\"}}}"), row(1));
            assertRows(search("{\"sort\": {\"$search\": {\"query\": \"red blue\", \"path\": [\"m.a\", \"m.b\"], \"matchCriteria\": \"all\"}}}"), row(1));
        });
    }

    /**
     * The number of words in all entries of the map counts for the score in one of them.
     */
    @Test
    public void testRankedSearchInEntryOfMap() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, m map<text, text>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'm.*'}");
        execute("INSERT INTO %s (id, m) VALUES (1, {'color': 'red'})");
        execute("INSERT INTO %s (id, m) VALUES (2, {'color': 'red', 'size': 'a few more words'})");
        execute("INSERT INTO %s (id, m) VALUES (3, {'color': 'blue'})");
        flush();
        execute("UPDATE %s SET m['size'] = 'many more words that make the text of the whole map a lot longer than before' WHERE id = 1");
        beforeAndAfterFlushAndCompaction(() -> assertRows(search("{\"sort\": {\"$search\": {\"query\": \"red\", \"path\": \"m.color\"}}}"), row(2), row(1)));
    }

    /**
     * A literal finds the value with its members in any order, as in CQL.
     */
    @Test
    public void testOrderOfMembers() throws Throwable
    {
        String type = createType("CREATE TYPE %s (street text, number int)");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, z " + type + ", q frozen<" + type + ">, m map<text, int>, i map<int, text>, s set<text>, n set<int>, l list<frozen<" + type + ">>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, z, q, m, i, s, n, l) VALUES (1, {street: 'a', number: 1}, {street: 'a', number: 1}, {'y': 1, 'x': 2}, {10: 'a', 9: 'b'}, {'x', 'b'}, {10, 9}, [{street: 'a', number: 1}])");
        beforeAndAfterFlush(() -> {
            for (String filter : new String[]{ "'z': {'number': 1, 'street': 'a'}", "'z': {'street': 'a', 'number': 1}", "'q': {'number': 1, 'street': 'a'}", "'q': {'$in': [{'number': 1, 'street': 'a'}]}",
                                               "'m': {'y': 1, 'x': 2}", "'m': {'x': 2, 'y': 1}", "'i': {'10': 'a', '9': 'b'}", "'i': {'9': 'b', '10': 'a'}", "'s': ['x', 'b']", "'s': ['b', 'x']",
                                               "'n': [10, 9]", "'n': [9, 10]", "'l': [{'number': 1, 'street': 'a'}]", "'l': {'$all': [{'number': 1, 'street': 'a'}]}" })
                assertRows(search("{\"filter\": {" + filter.replace('\'', '"') + "}}"), row(1));
            for (String filter : new String[]{ "'z': {'$ne': {'number': 1, 'street': 'a'}}", "'z': {'number': 1}", "'z': {'number': 1, 'street': 'a', 'more': 1}", "'s': ['x']", "'m': {'y': 2, 'x': 1}" })
                assertRows(search("{\"filter\": {" + filter.replace('\'', '"') + "}}"));
        });
    }

    @Test
    public void testPlaceOfRowThatIsNotWhole() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, m map<text, int>, list list<int>)");
        disableCompaction();
        String longKey = "x".repeat(1050);
        execute("INSERT INTO %s (id, m) VALUES (1, {'" + longKey + "': 1}) USING TIMESTAMP 100");
        execute("UPDATE %s USING TIMESTAMP 10 SET list = [10, 30] WHERE id = 1");
        execute("INSERT INTO %s (id, list) VALUES (2, [20]) USING TIMESTAMP 10");
        flush();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        assertRows(search("{\"sort\": {\"list.0\": 1}}"), row(1), row(2));
        execute("DELETE list[0] FROM %s USING TIMESTAMP 50 WHERE id = 1");
        flush();
        assertRows(search("{\"sort\": {\"list.0\": 1}}"), row(2), row(1));
    }

    @Test
    public void testMissingPathOfRowThatIsNotWhole() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, f frozen<map<text, int>>)");
        disableCompaction();
        execute("INSERT INTO %s (id, f) VALUES (1, {'x': 1})");
        flush();
        execute("INSERT INTO %s (id, f) VALUES (1, {'" + "y".repeat(1050) + "': 1})");
        flush();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        assertRows(search("{\"filter\": {\"f.x\": {\"$exists\": false}}}"), row(1));
        assertRows(search("{\"filter\": {\"f.x\": {\"$exists\": false}}, \"sort\": {\"f.x\": 1}}"), row(1));
    }

    /**
     * The values have expired by the time of the query, but not by the clock of the node.
     */
    @Test
    public void testVectorSearchAtTheTimeOfTheQuery() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, v vector<float, 2>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (id, v) VALUES (1, [1, 2])");
        execute("UPDATE %s USING TTL 10000 SET a = 1 WHERE id = 1");
        execute("INSERT INTO %s (id, a, v) VALUES (2, 1, [1, 3])");
        String search = "{\"filter\": {\"a\": {\"$exists\": false}}, \"sort\": {\"$vector\": [1, 2]}}";
        QueryState later = new QueryState(ClientState.forInternalCalls(), Long.MIN_VALUE, FBUtilities.nowInSeconds() + 20_000);
        beforeAndAfterFlush(() -> {
            assertRows(search(search));
            assertRows(executeLocalSearch(later, "SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 5", search), row(1));
        });
    }

    @Test
    public void testVectorSearchInSeveralSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, v vector<float, 2>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        for (int id = 0; id < 20; id++)
            execute("INSERT INTO %s (id, a, v) VALUES (" + id + ", " + (id % 2) + ", [" + id + ".0, 1.0])");
        flush();
        for (int id = 0; id < 20; id++)
            execute("UPDATE %s SET b = ? WHERE id = ?", id % 3, id);
        beforeAndAfterFlush(() -> {
            assertRows(search("{\"filter\": {\"a\": 1, \"b\": 2}, \"sort\": {\"$vector\": [5.0, 1.0]}}"), row(5), row(11), row(17));
            assertRows(search("{\"filter\": {\"a\": 1, \"b\": {\"$ne\": 2}}, \"sort\": {\"$vector\": [1.0, 1.0]}}"), row(1), row(3), row(7), row(9), row(13), row(15), row(19));
        });
    }
    @Test
    public void testVectorSearchWithMissingValueInSeveralSSTables() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, v vector<float, 2>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        for (int id = 0; id < 100; id++)
            execute("INSERT INTO %s (id, a, v) VALUES (" + id + ", " + (id % 10 == 3 ? "null" : "1") + ", [" + id + ".0, 1.0])");
        flush();
        for (int id = 0; id < 90; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        execute("DELETE a FROM %s WHERE id = 50");
        beforeAndAfterFlushAndCompaction(() -> {
            assertRows(execute("SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$exists\": false}}}')"), row(11L));
            assertRowsIgnoringOrder(search("{\"filter\": {\"a\": {\"$exists\": false}}, \"sort\": {\"$vector\": [100.0, 1.0]}}"),
                                    row(93), row(83), row(73), row(63), row(53), row(50), row(43), row(33), row(23), row(13));
            assertRowsIgnoringOrder(search("{\"filter\": {\"a\": {\"$exists\": false}, \"b\": 1}, \"sort\": {\"$vector\": [100.0, 1.0]}}"),
                                    row(83), row(73), row(63), row(53), row(50), row(43), row(33), row(23), row(13), row(3));
        });
    }

    /**
     * An update of other columns doesn't change the place of a row, so it isn't read for it.
     */
    @Test
    public void testReadsAfterUpdatesOfOtherColumns() throws Throwable
    {
        for (String update : new String[]{ "votes = 7", "v = [1, 2]" })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, price int, votes int, title text, body text, v vector<float, 2>)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
            for (int id = 0; id < 2000; id++)
                execute("INSERT INTO %s (id, price, votes, title, body) VALUES (?, ?, 1, ?, 'fox')", id, id, id % 100 == 0 ? "red" : "blue");
            flush();
            for (int id = 0; id < 1000; id++)
                execute("UPDATE %s SET " + update + " WHERE id = ?", id);
            // one that has to be read
            execute("DELETE price FROM %s WHERE id = 1999");
            beforeAndAfterFlush(() -> {
                assertReads(30, "{\"sort\": {\"price\": 1}}", 1999, 0, 1);
                assertReads(30, "{\"sort\": {\"price\": -1}}", 1998, 1997, 1996);
                assertReads(30, "{\"sort\": {\"price\": 1, \"id\": -1}}", 1999, 0, 1);
                assertReads(30, "{\"sort\": {\"price\": 1, \"title\": 1}}", 1999, 0, 1);
                assertReads(30, "{\"filter\": {\"price\": {\"$exists\": true}}, \"sort\": {\"price\": 1}}", 0, 1, 2);
                assertReads(30, "{\"filter\": {\"price\": {\"$gt\": 1500}}, \"sort\": {\"price\": 1}}", 1501, 1502, 1503);
                assertReads(60, "{\"filter\": {\"price\": {\"$lt\": 250}}, \"sort\": {\"$search\": {\"query\": \"red\", \"path\": [\"title\", \"body\"]}}}", (Integer[]) null);
            });
        }
    }

    /**
     * A part of a row without the value would match by itself. The read is left out only if nothing can have deleted the value of the other part.
     */
    @Test
    public void testReadsForMissingValue() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, m map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        int rows = 2000;
        for (int id = 0; id < rows; id++)
            execute("UPDATE %s SET a = 1, b = 1, m['x'] = 1 WHERE id = ?", id);
        // has none
        execute("INSERT INTO %s (id, b) VALUES (?, 1)", rows);
        flush();
        for (int id = 0; id < rows; id++)
            execute("UPDATE %s SET b = 2 WHERE id = ?", id);
        flush();
        execute("UPDATE %s SET b = 2 WHERE id = ?", rows);
        for (String delete : new String[]{ "DELETE a, m['x'] FROM %s WHERE id = 1", "DELETE a, m FROM %s WHERE id = 2", "DELETE FROM %s WHERE id = 3", "UPDATE %s SET a = null, m = {} WHERE id = 4", "UPDATE %s SET b = 3 WHERE id = 5" })
            execute(delete);
        execute("UPDATE %s SET b = 2 WHERE id = 3");
        beforeAndAfterFlush(() -> {
            for (String path : new String[]{ "a", "m.x" })
            {
                String isMissing = "\"" + path + "\": {\"$exists\": false}";
                assertReads(30, "{\"filter\": {" + isMissing + "}, \"sort\": {\"id\": 1}}", 1, 2, 3, 4, rows);
                assertReads(30, "{\"filter\": {\"b\": 2, " + isMissing + "}, \"sort\": {\"id\": -1}}", rows, 4, 3, 2, 1);
                assertReads(30, "{\"filter\": {\"$not\": {\"" + path + "\": {\"$exists\": true}}}, \"sort\": {\"id\": 1}}", 1, 2, 3, 4, rows);
                assertReads(30, "{\"filter\": {\"$nor\": [{\"b\": 1}, {\"" + path + "\": {\"$exists\": true}}]}, \"sort\": {\"id\": 1}}", 1, 2, 3, 4, rows);
                assertThat(execute("SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {" + isMissing + "}}')").one().getLong("count")).isEqualTo(5);
                assertRows(search("{\"filter\": {\"" + path + "\": null}}"));
            }
        });
    }

    /**
     * Each of two parts has an entry of the map, and deletes that of the other one.
     */
    @Test
    public void testMissingValueOfPartsThatDeleteEachOther() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, b int, m map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("UPDATE %s USING TIMESTAMP 10 SET m = {'x': 1} WHERE id = 1");
        execute("UPDATE %s USING TIMESTAMP 10 SET m = {'x': 1} WHERE id = 2");
        flush();
        for (int id = 1; id <= 2; id++)
            execute("UPDATE %s USING TIMESTAMP 20 SET b = 1 WHERE id = ?", id);
        flush();
        execute("UPDATE %s USING TIMESTAMP 5 SET m['y'] = 2 WHERE id = 1");
        execute("DELETE m['x'] FROM %s USING TIMESTAMP 30 WHERE id = 1");
        beforeAndAfterFlushAndCompaction(() -> {
            for (String sort : new String[]{ "", ", \"sort\": {\"b\": 1}", ", \"sort\": {\"m.x\": 1}", ", \"sort\": {\"b\": 1, \"m.y\": 1}" })
            {
                assertRows(search("{\"filter\": {\"m\": {\"$exists\": false}}" + sort + '}'), row(1));
                assertRows(search("{\"filter\": {\"m.x\": {\"$exists\": false}, \"m.y\": {\"$exists\": false}}" + sort + '}'), row(1));
                assertRowsIgnoringOrder(search("{\"filter\": {\"b\": 1}" + sort + '}'), row(1), row(2));
            }
        });
    }

    /**
     * No part has the value, so there is nothing that a look-up could leave out.
     */
    @Test
    public void testLookupsForMissingValue() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (String column : new String[]{ "b", "c" })
        {
            for (int id = 0; id < 20_000; id++)
                execute("UPDATE %s SET " + column + " = 1 WHERE id = ?", id);
            flush();
        }
        Injections.Counter lookups = Injections.newCounter("lookups")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(DividedRows.class.getName()).onMethod("haveValue").atEntry())
                                               .build();
        Injections.inject(lookups);
        try
        {
            assertThat(search("{\"filter\": {\"a\": {\"$exists\": false}}}").size()).isEqualTo(10);
            assertThat(lookups.get()).isLessThan(25);
        }
        finally
        {
            Injections.deleteAll();
        }
    }

    /**
     * The place comes from columns that can have a part in each SSTable, of which many have a value.
     */
    @Test
    public void testReadsForPlacesInSeveralColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, b int, title text, body text, nums list<int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, body'}");
        int rows = 4000;
        for (int part = 0; part < 2; part++)
        {
            for (int id = part; id < rows; id += 2)
                execute("INSERT INTO %s (id, b, title, body, nums) VALUES (?, 0, 'red', 'fox', ?)", id, list(id, 1));
            flush();
        }
        for (int id = 0; id < rows; id += 4)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        // these can have another place than each of their parts
        execute("UPDATE %s SET title = 'blue' WHERE id = 17");
        execute("UPDATE %s SET nums = nums + [5] WHERE id = 18");
        execute("UPDATE %s SET nums = [-7] WHERE id = 20");
        try
        {
            beforeAndAfterFlush(() -> {
                for (DividedRows.LookUpsOfOrder lookUps : new DividedRows.LookUpsOfOrder[]{ DividedRows.LookUpsOfOrder.ALWAYS, DividedRows.LookUpsOfOrder.NEVER })
                {
                    DividedRows.lookUps = lookUps;
                    assertReads(60, "{\"sort\": {\"$search\": {\"query\": \"red fox\", \"path\": [\"title\", \"body\"]}}}", (Integer[]) null);
                    assertReads(60, "{\"filter\": {\"b\": {\"$gte\": 0}}, \"sort\": {\"nums.0\": 1}}", 20, 0, 1, 2);
                    assertReads(60, "{\"sort\": {\"nums.0\": -1}}", rows - 1, rows - 2);
                }
            });
        }
        finally
        {
            DividedRows.lookUps = DividedRows.LookUpsOfOrder.BY_PRICE;
        }
    }

    private void assertReads(int most, String expression, Integer... first) throws Throwable
    {
        long before = getCurrentColumnFamilyStore().metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram().getCount();
        UntypedResultSet found = search(expression);
        long reads = getCurrentColumnFamilyStore().metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram().getCount() - before;
        if (first != null)
            assertThat(found.stream().map(row -> row.getInt("id"))).as(expression).startsWith(first);
        assertThat(reads).as(expression).isLessThan(most);
    }

    /**
     * The timeouts are those of a default configuration.
     */
    @Test
    public void testSearchesBesideManyRowsInTheMemtable() throws Throwable
    {
        long read = DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS);
        long range = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS);
        DatabaseDescriptor.setReadRpcTimeout(5000);
        DatabaseDescriptor.setRangeRpcTimeout(10_000);
        try
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, price int, votes int)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            int id = 0;
            for (int sstable = 0; sstable < 20; sstable++)
            {
                for (int i = 0; i < 5000; i++, id++)
                    execute("INSERT INTO %s (id, price) VALUES (?, ?)", id, id);
                flush();
            }
            // new ones, and another part of all those before
            for (int i = 0; i < 100_000; i++)
            {
                execute("INSERT INTO %s (id, price) VALUES (?, ?)", id + i, id + i);
                execute("UPDATE %s SET votes = ? WHERE id = ?", i, i);
                if (i % 20_000 == 0)
                    assertRows(search("{\"filter\": {\"price\": 5}}"), row(5));
            }
            for (int i = 0; i < 3; i++)
            {
                assertRows(search("{\"filter\": {\"price\": 77, \"votes\": 77}}"), row(77));
                assertRows(search("{\"filter\": {\"price\": 150000}}"), row(150_000));
                assertRows(search("{\"filter\": {\"price\": {\"$lt\": 3}, \"votes\": {\"$ne\": 1}}, \"sort\": {\"votes\": 1}}"), row(0), row(2));
            }
        }
        finally
        {
            DatabaseDescriptor.setReadRpcTimeout(read);
            DatabaseDescriptor.setRangeRpcTimeout(range);
        }
    }

    /**
     * The part with the deletion isn't a document, so it has no place in the sort.
     */
    @Test
    public void testSortWithPartThatOnlyDeletes() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, m map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a) VALUES (1, 1)");
        execute("INSERT INTO %s (id, a) VALUES (2, 1)");
        flush();
        execute("DELETE m['x'] FROM %s WHERE id = 1");
        beforeAndAfterFlushAndCompaction(() -> {
            assertRows(search("{\"filter\": {\"a\": 1}, \"sort\": {\"m.x\": 1, \"id\": 1}}"), row(1), row(2));
            assertRows(search("{\"filter\": {\"a\": 1}, \"sort\": {\"m.x\": 1, \"a\": 1, \"id\": 1}}"), row(1), row(2));
        });
    }

    /**
     * The value that a part deletes gives the place in another part, so the row is read for it. The part can be alone in its SSTable, or beside many documents.
     */
    @Test
    public void testSortWithValueThatAnotherPartDeletes() throws Throwable
    {
        for (int others : new int[]{ 0, 3000 })
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, m map<text, int>)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            for (int id = 1; id <= 3; id++)
                execute("UPDATE %s SET a = 1, m['x'] = ? WHERE id = ?", 10 * id, id);
            for (int id = 100; id < 100 + others; id++)
                execute("UPDATE %s SET a = 2, m['x'] = 1 WHERE id = ?", id);
            flush();
            execute("UPDATE %s SET b = 1 WHERE id = 2");
            execute("UPDATE %s SET b = 1 WHERE id = 3");
            flush();
            execute("DELETE m['x'] FROM %s WHERE id = 2");
            // rows of this SSTable alone
            for (int id = 10_000; id < 10_000 + others; id++)
                execute("UPDATE %s SET a = 2, m['x'] = 1 WHERE id = ?", id);
            beforeAndAfterFlushAndCompaction(() -> {
                assertRows(search("{\"filter\": {\"a\": 1}, \"sort\": {\"m.x\": 1}}"), row(2), row(1), row(3));
                assertRows(search("{\"filter\": {\"a\": 1}, \"sort\": {\"m.x\": -1}}"), row(3), row(1), row(2));
                assertRows(search("{\"filter\": {\"a\": 1}, \"sort\": {\"a\": -1, \"m.x\": {\"order\": \"desc\", \"missing\": \"_last\"}}}"), row(3), row(1), row(2));
            });
        }
    }

    /**
     * All parts of a row are at the place of missing values, and only one of them has a value of a column of the sort. A search fetches the parts in batches, of which many end
     * between two parts of a row.
     */
    @Test
    public void testSortWithSeveralPartsAtOnePlace() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, m map<text, int>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        int rows = 500;
        for (String update : new String[]{ "b = 1", "c = 1", "m['h'] = 1" })
        {
            flush();
            for (int id = 0; id < rows; id++)
                execute("UPDATE %s SET " + update + " WHERE id = ?", id);
        }
        beforeAndAfterFlush(() -> {
            for (String sort : new String[]{ "\"m.x\": 1", "\"m.x\": -1", "\"a\": 1, \"m.x\": 1", "\"a\": -1, \"m.x\": {\"order\": \"desc\", \"missing\": \"_last\"}" })
                assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"sort\": {" + sort + "}}").size()).as(sort).isEqualTo(rows);
        });
    }

    /**
     * So many rows have the same first value that the second path is walked. Some of them have the other value from another part.
     */
    @Test
    public void testSortWithinLargeTie() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        int rows = 4000;
        for (int id = 0; id < rows; id++)
            execute("INSERT INTO %s (id, a, b, c) VALUES (?, 1, ?, ?)", id, id, id);
        flush();
        // the first ones before all others, the next ones out of the tie, then without a value, and one that is the last by its old part
        execute("UPDATE %s SET b = -1 WHERE id = 3000");
        execute("UPDATE %s SET b = -2 WHERE id = 3001");
        execute("UPDATE %s SET a = 2 WHERE id = 0");
        execute("UPDATE %s SET a = 0 WHERE id = 1");
        execute("DELETE b FROM %s WHERE id = 2");
        execute("DELETE a FROM %s WHERE id = 3");
        execute("UPDATE %s SET b = 100000 WHERE id = 4");
        beforeAndAfterFlushAndCompaction(() -> {
            assertThat(search("{\"sort\": {\"a\": 1, \"b\": 1}}").stream().map(row -> row.getInt("id"))).startsWith(3, 1, 2, 3001, 3000, 5, 6);
            assertThat(search("{\"sort\": {\"a\": -1, \"b\": -1}}").stream().map(row -> row.getInt("id"))).startsWith(0, 4, 3999, 3998);
            assertThat(search("{\"sort\": {\"a\": {\"order\": \"asc\", \"missing\": \"_last\"}, \"b\": {\"order\": \"asc\", \"missing\": \"_last\"}}}").stream().map(row -> row.getInt("id"))).startsWith(1, 3001, 3000, 5, 6);
            assertThat(search("{\"sort\": {\"a\": 1, \"b\": {\"order\": \"desc\", \"missing\": \"_first\"}, \"c\": 1}}").stream().map(row -> row.getInt("id"))).startsWith(3, 1, 2, 4, 3999);
        });
    }

    /**
     * The lists that a sort needs to leave out so many parts take more steps than a search may use.
     */
    @Test
    public void testSkippedPartsWithFewSteps() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        int rows = 4000;
        for (int id = 0; id < rows; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, ?)", id, id);
        flush();
        Set<SSTableReader> ofA = getCurrentColumnFamilyStore().getLiveSSTables();
        for (int id = 0; id < rows; id++)
            execute("INSERT INTO %s (id, b) VALUES (?, ?)", id, id);
        flush();
        String sort = "{\"sort\": {\"a\": 1}}";
        String missing = "{\"filter\": {\"a\": {\"$exists\": false}}}";
        int before = DividedRows.minLookUps;
        DividedRows.minLookUps = 100;
        // the first search asks for the lists, and would find them if they were there before it ends
        Injections.inject(Injections.newPause("late_lists_" + UUID.randomUUID(), 1000)
                                    .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class.getName()).onMethod("findSkippedPartsNow").atEntry()).build());
        try (WithProperties ignored = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 200_000))
        {
            for (String search : new String[]{ sort, missing })
            {
                assertThat(isAnswered(search)).isFalse();
                Util.spinAssertEquals(true, () -> isAnswered(search), 30);
            }
            Injections.deleteAll();
            assertRows(searchFew(sort), row(0), row(1), row(2));
            assertEmpty(searchFew(missing));

            // the lists are there with the sstable of a flush and with that of a compaction, which has too many parts as well
            for (int id = 0; id < 1000; id++)
                execute("INSERT INTO %s (id, b) VALUES (?, ?)", id, id == 7 ? -1 : 1);
            flush();
            assertRows(searchFew(sort), row(0), row(1), row(2));
            assertEmpty(searchFew(missing));
            ColumnFamilyStore table = getCurrentColumnFamilyStore();
            List<Descriptor> ofB = new ArrayList<>();
            for (SSTableReader sstable : table.getLiveSSTables())
            {
                if (!ofA.contains(sstable))
                    ofB.add(sstable.descriptor);
            }
            FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(table, ofB, CompactionManager.NO_GC));
            assertThat(table.getLiveSSTables()).hasSize(2);
            assertRows(searchFew(sort), row(0), row(1), row(2));
            assertEmpty(searchFew(missing));

            // a deletion that the lists don't know takes the row to the missing values, in a memtable and in an sstable
            execute("DELETE a FROM %s WHERE id = 7");
            assertRows(searchFew(sort), row(7), row(0), row(1));
            assertRows(searchFew(missing), row(7));
            assertRows(searchFew("{\"filter\": {\"a\": {\"$exists\": false}, \"b\": -1}}"), row(7));
            flush();
            assertRows(searchFew(sort), row(7), row(0), row(1));
            assertRows(searchFew(missing), row(7));
            assertRows(searchFew("{\"filter\": {\"a\": {\"$exists\": false}, \"b\": -1}}"), row(7));
        }
        finally
        {
            DividedRows.minLookUps = before;
        }
    }

    /**
     * The value that a sort needs is in a part that the lists have for a value which is gone since.
     */
    @Test
    public void testMissingValueAfterFlushedDeletion() throws Throwable
    {
        int minLookUps = DividedRows.minLookUps;
        int stepsOfWalk = DividedRows.stepsOfWalkPerLookUp;
        DividedRows.minLookUps = 0;
        try
        {
            // what the flush has deleted is looked up, or found with a walk through all rows
            for (int steps : new int[]{ 0, 1000 })
            {
                DividedRows.stepsOfWalkPerLookUp = steps;
                createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int, m map<text, int>)");
                disableCompaction();
                index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
                for (int id = 0; id < 3; id++)
                    execute("INSERT INTO %s (id, b, m) VALUES (?, ?, {'x': 1})", id, id);
                flush();
                for (int id = 0; id < 3; id++)
                    execute("UPDATE %s SET c = 1 WHERE id = ?", id);
                flush();
                String missing = "{\"filter\": {\"m.x\": {\"$exists\": false}}, \"sort\": {\"a\": 1, \"b\": 1}}";
                assertRows(search(missing));
                JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
                Util.spinAssertEquals(true, () -> group.withoutPlace.get(PartsWithoutPlace.Sort.missing("m.x")).lists() != null, 30);
                execute("DELETE m FROM %s WHERE id = 1");
                assertRows(search(missing), row(1));
                flush();
                assertRows(search(missing), row(1));
                execute("DELETE m['x'] FROM %s WHERE id = 2");
                flush();
                assertRows(search(missing), row(1), row(2));
                compact();
                assertRows(search(missing), row(1), row(2));
            }
        }
        finally
        {
            DividedRows.minLookUps = minLookUps;
            DividedRows.stepsOfWalkPerLookUp = stepsOfWalk;
        }
    }

    /**
     * A compaction purges a deletion that came late, and then no part of the row says any more that its value is gone.
     */
    @Test
    public void testPurgedDeletionOfListedValue() throws Throwable
    {
        int minLookUps = DividedRows.minLookUps;
        DividedRows.minLookUps = 0;
        try
        {
            for (boolean isInMemory : new boolean[]{ false, true })
            {
                for (boolean isSeen : new boolean[]{ false, true })
                {
                    String what = "in memory: " + isInMemory + ", seen: " + isSeen;
                    createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int) WITH gc_grace_seconds = 0");
                    disableCompaction();
                    index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
                    ColumnFamilyStore table = getCurrentColumnFamilyStore();
                    JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
                    execute("DELETE a FROM %s USING TIMESTAMP 5 WHERE id = 1");
                    flush();
                    table.snapshotWithoutMemtable("late");
                    Set<String> late = new HashSet<>();
                    for (File directory : table.getDirectories().getCFDirectories())
                        late.add(Directories.getSnapshotDirectory(directory, "late").absolutePath());
                    execute("TRUNCATE %s");

                    for (int id = 0; id < 3; id++)
                        execute("UPDATE %s USING TIMESTAMP 1 SET a = ? WHERE id = ?", id, id);
                    flush();
                    List<Descriptor> merged = new ArrayList<>();
                    for (SSTableReader sstable : table.getLiveSSTables())
                        merged.add(sstable.descriptor);
                    for (int id = 0; id < 3; id++)
                        execute("UPDATE %s USING TIMESTAMP 10 SET b = 1 WHERE id = ?", id);
                    if (!isInMemory)
                        flush();
                    String sort = "{\"sort\": {\"a\": 1}}";
                    String missing = "{\"filter\": {\"a\": {\"$exists\": false}}, \"sort\": {\"b\": 1}}";
                    PartsWithoutPlace.Sort byA = new PartsWithoutPlace.Sort(List.of("a"), false);
                    group.withoutPlace.get(byA).want();
                    group.withoutPlace.get(PartsWithoutPlace.Sort.missing("a")).want();
                    PartsWithoutPlace ofSort = group.withoutPlace.get(byA);
                    PartsWithoutPlace ofFilter = group.withoutPlace.get(PartsWithoutPlace.Sort.missing("a"));
                    group.findSkippedParts();
                    Util.spinAssertEquals(true, () -> ofSort.lists() != null && ofFilter.lists() != null, 30);
                    assertRows(search(sort), row(0), row(1), row(2));
                    assertRows(search(missing));
                    assertCount(0, true, "{\"a\": {\"$exists\": false}}");

                    if (!isSeen)
                        Injections.inject(Injections.newCustom("no_update_of_lists_" + UUID.randomUUID())
                                                    .add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class.getName()).onMethod("findSkippedPartsNow").atEntry())
                                                    .add(ActionBuilder.newActionBuilder().actions().doReturn(""))
                                                    .build());
                    Set<SSTableReader> before = table.getLiveSSTables();
                    assertThat(table.importNewSSTables(late, false, false, false, false, false, false, true)).isEmpty();
                    for (SSTableReader sstable : table.getLiveSSTables())
                    {
                        if (!before.contains(sstable))
                            merged.add(sstable.descriptor);
                    }
                    assertThat(merged).hasSize(2);
                    if (isSeen)
                        Util.spinAssertEquals(isInMemory ? 2 : 3, () -> ofSort.lists() == null ? 0 : ofSort.lists().size(), 30);
                    assertRows(search(sort), row(1), row(0), row(2));
                    assertRows(search(missing), row(1));
                    assertCount(1, true, "{\"a\": {\"$exists\": false}}");
                    // the compaction has nothing of the row left
                    FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(table, merged, FBUtilities.nowInSeconds() + 10));
                    assertThat(table.getLiveSSTables()).as(what).hasSize(isInMemory ? 1 : 2);
                    assertRows(search(sort), row(1), row(0), row(2));
                    assertRows(search(missing), row(1));
                    assertCount(1, true, "{\"a\": {\"$exists\": false}}");
                    Injections.deleteAll();
                }
            }
        }
        finally
        {
            DividedRows.minLookUps = minLookUps;
            Injections.deleteAll();
        }
    }

    /**
     * A row that is whole in an SSTable has another part in memory only.
     */
    @Test
    public void testNoReadsOfRowsWithValueAndPartInMemory() throws Throwable
    {
        int minLookUps = DividedRows.minLookUps;
        DividedRows.minLookUps = 0;
        try
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
            disableCompaction();
            index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
            for (int id = 0; id < 100; id++)
                execute("INSERT INTO %s (id, a, b) VALUES (?, 1, ?)", id, id);
            flush();
            for (int id = 0; id < 50; id++)
                execute("UPDATE %s SET b = 1 WHERE id = ?", id);
            JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
            String filter = "{\"filter\": {\"a\": {\"$exists\": false}}}";
            String sorted = "{\"filter\": {\"a\": {\"$exists\": false}}, \"sort\": {\"b\": 1}}";
            group.withoutPlace.get(PartsWithoutPlace.Sort.missing("a")).want();
            group.findSkippedParts();
            Util.spinAssertEquals(true, () -> group.withoutPlace.get(PartsWithoutPlace.Sort.missing("a")).lists() != null, 30);
            for (String search : new String[]{ filter, sorted })
            {
                long before = reads();
                assertRows(search(search));
                assertThat(reads() - before).as(search).isZero();
            }
            // later rows in the same memtable, and one whose value is gone
            for (int id = 50; id < 60; id++)
                execute("UPDATE %s SET b = 1 WHERE id = ?", id);
            execute("DELETE a FROM %s WHERE id = 3");
            for (String search : new String[]{ filter, sorted })
            {
                long before = reads();
                assertRows(search(search), row(3));
                assertThat(reads() - before).as(search).isLessThanOrEqualTo(3);
            }
            flush();
            compact();
            execute("UPDATE %s SET b = 2 WHERE id = 3");
            for (String search : new String[]{ filter, sorted })
                assertRows(search(search), row(3));
        }
        finally
        {
            DividedRows.minLookUps = minLookUps;
        }
    }

    private long reads()
    {
        return getCurrentColumnFamilyStore().metric.sstablesPerReadHistogram.tableOrKeyspaceHistogram().getCount();
    }

    private UntypedResultSet searchFew(String search) throws Throwable
    {
        return executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 3", search);
    }

    private boolean isAnswered(String search)
    {
        try
        {
            searchFew(search);
            return true;
        }
        catch (Throwable t)
        {
            // the message depends on the kind of the search
            assertThat(t).isInstanceOfAny(SearchTooExpensiveException.class, ExpensiveSearch.class);
            return false;
        }
    }

    @Test
    public void testReadsOfMissingValueWithOtherCondition() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, c int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 500; id++)
            execute("INSERT INTO %s (id, b) VALUES (?, ?)", id, id < 25 ? 1 : 0);
        for (int id = 500; id < 1000; id++)
            execute("INSERT INTO %s (id, a, b) VALUES (?, 1, ?)", id, id < 530 ? 1 : 0);
        flush();
        for (int id = 500; id < 1000; id++)
            execute("UPDATE %s SET c = 1 WHERE id = ?", id);
        flush();
        for (int id = 500; id < 1000; id++)
            execute("UPDATE %s SET c = 2 WHERE id = ?", id);
        Injections.Counter reads = Injections.newCounter("rowsTested")
                                             .add(InvokePointBuilder.newInvokePoint().onClass(org.apache.cassandra.index.json.JsonExpression.class.getName()).onMethod("isSatisfiedBy").atEntry())
                                             .build();
        Injections.inject(reads);
        try
        {
            assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$exists\": false}, \"b\": 1}}') LIMIT 100").size()).isEqualTo(25);
            assertThat(reads.get()).isGreaterThanOrEqualTo(25).isLessThan(100);
        }
        finally
        {
            Injections.deleteAll();
        }
    }
    @Test
    public void testLookUpsOfMissingValueInRankedSearch() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, title text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        int rows = 3000;
        for (int id = 0; id < rows; id++)
            execute("INSERT INTO %s (id, title) VALUES (?, 'red')", id);
        flush();
        for (int id = 0; id < rows; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        flush();
        Injections.Counter lookups = Injections.newCounter("rankedLookups")
                                               .add(InvokePointBuilder.newInvokePoint().onClass(DividedRows.class.getName()).onMethod("haveValue").atEntry())
                                               .build();
        Injections.inject(lookups);
        try
        {
            assertThat(executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": {\"$exists\": false}}, \"sort\": {\"title\": \"red\"}}') LIMIT 50").size()).isEqualTo(50);
            assertThat(lookups.get()).isLessThan(50);
        }
        finally
        {
            Injections.deleteAll();
        }
    }
    /**
     * The segments of an index would still have the old values of a column that comes back.
     */
    @Test
    public void testDroppedColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, v vector<float, 2>)");
        disableCompaction();
        execute("INSERT INTO %s (id, a, b, v) VALUES (1, 1, 1, [1, 1])");
        flush();
        alterTable("ALTER TABLE %s DROP b");
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        assertInvalidMessage("Cannot drop column a because it has dependent secondary indexes (" + index + ')', "ALTER TABLE %s DROP a");
        assertInvalidMessage("Cannot drop column a because it has dependent secondary indexes (" + index + ')', "ALTER TABLE %s DROP IF EXISTS a");
        // the index doesn't have its values
        alterTable("ALTER TABLE %s DROP v");
        for (String column : new String[]{ "b int", "v vector<float, 2>" })
        {
            String message = "Cannot re-add previously dropped column '" + column.charAt(0) + "' while the index " + index + " exists";
            assertInvalidMessage(message, "ALTER TABLE %s ADD " + column);
            assertInvalidMessage(message, "ALTER TABLE %s ADD IF NOT EXISTS " + column);
        }

        dropIndex("DROP INDEX %s." + index);
        alterTable("ALTER TABLE %s ADD b int");
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        assertRows(search("{\"filter\": {\"a\": 1, \"b\": {\"$exists\": false}}}"), row(1));
        execute("UPDATE %s SET b = 2 WHERE id = 1");
        beforeAndAfterFlush(() -> assertRows(search("{\"filter\": {\"b\": 2}}"), row(1)));
    }

    /**
     * A new column and a new field of a type are in the index without a build, as no row has a value of them yet.
     */
    @Test
    public void testAddedColumns() throws Throwable
    {
        String type = createType("CREATE TYPE %s (x int)");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, u frozen<" + type + ">)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a, u) VALUES (1, 1, {x: 1})");
        flush();
        execute("INSERT INTO %s (id, a, u) VALUES (2, 1, {x: 1})");
        assertInvalidMessage("The index has no column c", "SELECT id FROM %s WHERE expr(" + index + ", ?)", "{\"filter\": {\"c\": 5}}");
        alterTable("ALTER TABLE %s ADD c int");
        execute("ALTER TYPE " + KEYSPACE + '.' + type + " ADD y int");
        assertRows(search("{\"filter\": {\"c\": 5}}"));
        execute("UPDATE %s SET c = 5, u = {x: 1, y: 2} WHERE id = 2");
        execute("INSERT INTO %s (id, a, c) VALUES (3, 1, 6)");
        CheckedFunction check = () -> {
            assertRows(search("{\"filter\": {\"c\": 5}}"), row(2));
            assertRows(search("{\"filter\": {\"u.y\": 2}}"), row(2));
            assertRows(search("{\"filter\": {\"c\": {\"$exists\": false}}}"), row(1));
            assertRows(search("{\"filter\": {\"a\": 1}, \"sort\": {\"c\": -1}}"), row(3), row(2), row(1));
            assertRows(search("{\"filter\": {\"a\": 1}, \"sort\": {\"c\": 1}}"), row(1), row(2), row(3));
        };
        beforeAndAfterFlush(check);
        ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        check.apply();
        compact();
        check.apply();

        // also with a type that the index doesn't have
        for (String columnType : new String[]{ "int", "vector<float, 2>" })
            assertInvalidMessage("can't have the column _id, unless it is the partition key", "ALTER TABLE %s ADD \"_id\" " + columnType);
        assertInvalidMessage("Can't rename column id because it has dependent secondary indexes", "ALTER TABLE %s RENAME id TO \"_id\"");
        assertInvalidMessage(" as the index " + index + " on ", "ALTER TYPE " + KEYSPACE + '.' + type + " RENAME x TO z");
        // the index would lose the column
        for (String fieldType : new String[]{ "duration", "frozen<list<duration>>", "vector<float, 2>" })
            assertInvalidMessage(" as the index " + index + " on ", "ALTER TYPE " + KEYSPACE + '.' + type + " ADD d " + fieldType);
        dropIndex("DROP INDEX %s." + index);
        execute("ALTER TYPE " + KEYSPACE + '.' + type + " RENAME x TO z");
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        assertRowsIgnoringOrder(search("{\"filter\": {\"u.z\": 1}}"), row(1), row(2));
    }

    /**
     * A node can get the write of another one that knows a new field of a type already.
     */
    @Test
    public void testFieldThatIsWrittenBeforeItIsKnown() throws Throwable
    {
        String type = createType("CREATE TYPE %s (x int)");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, u " + type + ", f frozen<" + type + ">, l list<frozen<" + type + ">>, m frozen<map<text, frozen<" + type + ">>>)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        ByteBuffer one = ByteBufferUtil.bytes(1);
        ByteBuffer two = ByteBufferUtil.bytes(2);
        ByteBuffer value = UserType.buildValue(one, two);
        execute("INSERT INTO %s (id, u, f) VALUES (0, {x: 1}, {x: 1})");
        write(1, "f", null, value);
        write(2, "u", ByteBufferUtil.bytes((short) 1), two);
        write(3, "l", ByteBufferUtil.bytes(TimeUUID.Generator.nextTimeUUID().asUUID()), value);
        write(4, "m", null, CollectionSerializer.pack(List.of(ByteBufferUtil.bytes("k"), value), 1));
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(search("{\"filter\": {\"f.x\": 1}}"), row(0), row(1));
            assertRowsIgnoringOrder(search("{\"filter\": {\"u.x\": 1}}"), row(0));
        });

        execute("ALTER TYPE " + KEYSPACE + '.' + type + " ADD y int");
        CheckedFunction check = () -> {
            assertRowsIgnoringOrder(search("{\"filter\": {\"f.x\": 1}}"), row(0), row(1));
            assertRows(search("{\"filter\": {\"f.y\": 2}}"), row(1));
            assertRows(search("{\"filter\": {\"u.y\": 2}}"), row(2));
            assertRows(search("{\"filter\": {\"l.0.y\": 2}}"), row(3));
            assertRows(search("{\"filter\": {\"m.k.y\": 2}}"), row(4));
            assertRows(search("{\"filter\": {\"f.y\": {\"$exists\": true}}, \"sort\": {\"f.y\": 1}}"), row(1));
        };
        check.apply();
        execute("INSERT INTO %s (id, u) VALUES (5, {x: 3})");
        flush();
        compact();
        check.apply();
    }

    /**
     * @param path of the cell, {@code null} for a frozen value
     */
    private void write(int id, String column, ByteBuffer path, ByteBuffer value)
    {
        TableMetadata table = getCurrentColumnFamilyStore().metadata();
        Row.Builder builder = BTreeRow.unsortedBuilder();
        builder.newRow(Clustering.EMPTY);
        builder.addCell(BufferCell.live(table.getColumn(ByteBufferUtil.bytes(column)), FBUtilities.timestampMicros(), value, path == null ? null : CellPath.create(path)));
        new Mutation(PartitionUpdate.singleRowUpdate(table, table.partitioner.decorateKey(ByteBufferUtil.bytes(id)), builder.build())).apply();
    }

    /**
     * A read doesn't return what is older than the drop of its column, which was added again before the index was created.
     */
    @Test
    public void testCellsOlderThanDropOfTheirColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int, m map<text, int>)");
        disableCompaction();
        alterTable("ALTER TABLE %s DROP a");
        alterTable("ALTER TABLE %s DROP m");
        alterTable("ALTER TABLE %s ADD a int");
        alterTable("ALTER TABLE %s ADD m map<text, int>");
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a, b) VALUES (1, 5, 1) USING TIMESTAMP 1");
        execute("UPDATE %s USING TIMESTAMP 1 SET m['x'] = 5 WHERE id = 1");
        execute("INSERT INTO %s (id, a, b) VALUES (2, 5, 2)");
        execute("UPDATE %s SET m['x'] = 5 WHERE id = 2");
        CheckedFunction check = () -> {
            assertRowsIgnoringOrder(execute("SELECT id, a, b, m FROM %s"), row(1, null, 1, null), row(2, 5, 2, map("x", 5)));
            for (String path : new String[]{ "a", "m", "m.x" })
            {
                assertRows(search("{\"filter\": {\"" + path + "\": {\"$exists\": false}}}"), row(1));
                assertRows(search("{\"filter\": {\"" + path + "\": {\"$exists\": true}}}"), row(2));
            }
            assertRows(search("{\"filter\": {\"a\": 5}}"), row(2));
            assertRows(search("{\"sort\": {\"a\": 1}}"), row(1), row(2));
            assertRows(search("{\"sort\": {\"a\": -1}}"), row(2), row(1));
        };
        beforeAndAfterFlush(check);
        execute("UPDATE %s USING TIMESTAMP 1 SET a = 6 WHERE id = 3");
        beforeAndAfterFlush(check);
        compact();
        check.apply();
    }

    /**
     * What a restart does with a damaged list, and what is left of them after a drop.
     */
    @Test
    public void testSavedLists() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 10; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, 1)", id);
        flush();
        for (int id = 0; id < 5; id++)
            execute("UPDATE %s SET b = 2 WHERE id = ?", id);
        flush();
        String search = "{\"filter\": {\"a\": 1, \"b\": 2}}";
        assertThat(search(search).size()).isEqualTo(5);
        File[] lists = savedLists();
        assertThat(lists).isNotEmpty();
        for (File list : lists)
        {
            byte[] content = Files.readAllBytes(list.toPath());
            content[0] ^= 1;
            Files.write(list.toPath(), content);
        }
        ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
        assertThat(search(search).size()).isEqualTo(5);
        assertThat(savedLists()).isNotEmpty();
        dropIndex("DROP INDEX %s." + index);
        Util.spinAssertEquals(0, () -> savedLists().length, 15);
    }

    private File[] savedLists()
    {
        return DatabaseDescriptor.getSavedCachesLocation().tryList((dir, name) -> name.startsWith(getCurrentColumnFamilyStore().metadata().id.toHexString()) && name.contains("SharedRows"));
    }

    /**
     * An sstable keeps its deleted rows for the next sorts unless there are too many.
     */
    @Test
    public void testSortBesideManyDeletedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 1; id <= 5; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, ?) USING TIMESTAMP 10", id, id);
        flush();
        for (int id = 1; id <= 4; id++)
            execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = ?", id);
        flush();
        execute("UPDATE %s USING TIMESTAMP 30 SET b = 1 WHERE id = 2");
        flush();
        Injections.Counter lookups = Injections.newCounter("lookups").add(InvokePointBuilder.newInvokePoint().onClass(SegmentReader.class.getName()).onMethod("rowsWithoutDocument").atEntry()).build();
        Injections.inject(lookups);
        int before = SSTableSegment.maxKnownDeletions;
        try
        {
            for (int max : new int[]{ 4, 3 })
            {
                SSTableSegment.maxKnownDeletions = max;
                ReplacedJsonDocumentsTest.openAgain(getCurrentColumnFamilyStore(), index);
                lookups.reset();
                for (int i = 0; i < 3; i++)
                {
                    assertRows(search("{\"sort\": {\"a\": 1}}"), row(2), row(5));
                    assertRows(search("{\"sort\": {\"a\": -1}}"), row(5), row(2));
                }
                assertThat(lookups.get()).isEqualTo(1);
            }
        }
        finally
        {
            SSTableSegment.maxKnownDeletions = before;
            Injections.deleteAll();
        }
    }

    /**
     * The deletion is older than another column of the same part, so that a value it takes away is only in a part that isn't deleted.
     */
    @Test
    public void testDeletionBetweenParts() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        execute("INSERT INTO %s (id, a) VALUES (1, 5) USING TIMESTAMP 10");
        execute("UPDATE %s USING TIMESTAMP 30 SET b = 1 WHERE id = 1");
        execute("INSERT INTO %s (id, a, b) VALUES (2, 3, 1) USING TIMESTAMP 10");
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 20 WHERE id = 1");
        beforeAndAfterFlush(() -> {
            assertRows(search("{\"sort\": {\"a\": 1}}"), row(1), row(2));
            assertRows(search("{\"sort\": {\"a\": -1}}"), row(2), row(1));
            assertRows(search("{\"filter\": {\"a\": {\"$exists\": false}, \"b\": 1}}"), row(1));
            assertRows(search("{\"filter\": {\"a\": 5}}"));
        });
    }

    @Test
    public void testPagesByTwoColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, price int)");
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int i = -2; i <= 2; i++)
            execute("INSERT INTO %s (id, price) VALUES (?, ?)", i, Math.abs(i));
        String select = "SELECT id FROM %s WHERE expr(" + index + ", '{\"sort\": {\"price\": 1, \"id\": -1}}')";
        beforeAndAfterFlush(() -> {
            for (int pageSize : PAGE_SIZES)
                assertThat(executeNetWithPaging(select, pageSize).all()).extracting(row -> row.getInt(0)).containsExactly(0, 1, -1, 2, -2);
        });
    }

    /**
     * In an OpenSearch query a name is looked up in the fields of a tuple, as in the elements of a list.
     */
    @Test
    public void testNamesThroughTuples() throws Throwable
    {
        String part = createType("CREATE TYPE %s (name text, n int)");
        String item = createType("CREATE TYPE %s (stock int, day date, parts frozen<list<frozen<" + part + ">>>)");
        createTable("CREATE TABLE %s (id text PRIMARY KEY, t tuple<int, frozen<" + item + ">>, other int)");
        String name = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + '\'');
        execute("INSERT INTO %s (id, t) VALUES ('a', (7, {stock: 5, day: '2025-01-01', parts: [{name: 'x', n: 1}, {name: 'y', n: 2}]}))");
        execute("INSERT INTO %s (id, t) VALUES ('b', (5, {stock: 7, day: '2025-01-02', parts: [{name: 'x', n: 2}]}))");
        execute("INSERT INTO %s (id, other) VALUES ('c', 5)");
        beforeAndAfterFlush(() -> {
            for (String clause : List.of("{\"term\": {\"t.stock\": 5}}", "{\"term\": {\"t.1.stock\": 5}}", "{\"term\": {\"t.day\": \"2025-01-01\"}}", "{\"term\": {\"t.1.day\": \"2025-01-01\"}}",
                                         "{\"term\": {\"t.parts.name\": \"y\"}}", "{\"range\": {\"t.day\": {\"lt\": \"2025-01-02\"}}}",
                                         "{\"nested\": {\"path\": \"t\", \"query\": {\"bool\": {\"filter\": [{\"term\": {\"t.stock\": 5}}, {\"term\": {\"t.parts.n\": 2}}]}}}}",
                                         "{\"nested\": {\"path\": \"t.parts\", \"query\": {\"bool\": {\"filter\": [{\"term\": {\"t.parts.name\": \"x\"}}, {\"term\": {\"t.parts.n\": 1}}]}}}}"))
            {
                for (boolean isNegated : new boolean[]{ false, true })
                {
                    String body = "{\"query\": {\"bool\": {\"" + (isNegated ? "must_not" : "filter") + "\": " + clause + "}}}";
                    Object[][] rows = isNegated ? new Object[][]{ row("b"), row("c") } : new Object[][]{ row("a") };
                    assertRowsIgnoringOrder(execute("SELECT id FROM %s WHERE expr(" + name + ", ?)", body), rows);
                    assertRows(execute("SELECT count(*) FROM %s WHERE expr(" + name + ", ?)", body), row((long) rows.length));
                }
            }
        });
    }

    /**
     * The fields of a tuple can have members with the same name and different types.
     */
    @Test
    public void testNamesOfSeveralTypesInTuples() throws Throwable
    {
        String first = createType("CREATE TYPE %s (z int, v timestamp)");
        String second = createType("CREATE TYPE %s (z text, v text)");
        createTable("CREATE TABLE %s (id text PRIMARY KEY, t tuple<frozen<" + first + ">, frozen<" + second + ">>)");
        String name = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + '\'');
        execute("INSERT INTO %s (id, t) VALUES ('a', ({z: 5, v: 1700000000000}, {z: 'bar', v: 'foo'}))");
        execute("INSERT INTO %s (id, t) VALUES ('b', ({z: 7, v: 1700000000001}, {z: 'other', v: 'five'}))");
        beforeAndAfterFlush(() -> {
            for (String clause : List.of("{\"term\": {\"t.z\": 5}}", "{\"term\": {\"t.z\": \"bar\"}}", "{\"wildcard\": {\"t.z\": \"ba*\"}}", "{\"term\": {\"t.v\": \"foo\"}}",
                                         "{\"term\": {\"t.v\": 1700000000000}}", "{\"nested\": {\"path\": \"t\", \"query\": {\"term\": {\"t.z\": \"bar\"}}}}"))
                assertRows(execute("SELECT id FROM %s WHERE expr(" + name + ", ?)", "{\"query\": {\"bool\": {\"filter\": " + clause + "}}}"), row("a"));
        });
    }

    /**
     * Collections of user types, tuples and maps work with text paths, wildcards, phrases, ranking, counts and multi-cell updates.
     */
    @Test
    public void testTextPathsInCollectionsOfUserTypes() throws Throwable
    {
        String review = createType("CREATE TYPE %s (author text, comment text, rating int)");
        String item = createType("CREATE TYPE %s (note text)");
        String order = createType("CREATE TYPE %s (items frozen<list<frozen<" + item + ">>>)");
        String noText = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (id int PRIMARY KEY, reviews list<frozen<" + review + ">>, " +
                    "other set<frozen<" + review + ">>, orders list<frozen<" + order + ">>, nums list<frozen<" + noText + ">>, " +
                    "pair tuple<int, frozen<" + review + ">>, attrs list<frozen<map<text, text>>>)");
        disableCompaction();
        String create = "CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'";
        // non-text fields and pattern_paths through collections of user types, tuples and maps are refused
        assertInvalidMessage("needs a text", create + " WITH OPTIONS = {'text_paths': 'reviews.rating'}");
        assertInvalidMessage("needs a text", create + " WITH OPTIONS = {'text_paths': 'reviews.missing'}");
        assertInvalidMessage("needs a text", create + " WITH OPTIONS = {'text_paths': 'nums.*'}");
        assertInvalidMessage("needs a text", create + " WITH OPTIONS = {'text_paths': 'pair.rating'}");
        assertInvalidMessage("needs a text", create + " WITH OPTIONS = {'pattern_paths': 'reviews.comment'}");
        assertInvalidMessage("needs a text", create + " WITH OPTIONS = {'pattern_paths': 'pair.comment'}");
        assertInvalidMessage("needs a text", create + " WITH OPTIONS = {'pattern_paths': 'attrs.comment'}");

        index = createIndex(create + " WITH OPTIONS = {'text_paths': 'reviews.comment, other.*, orders.items.note, pair.comment, attrs.comment'}");
        execute("INSERT INTO %s (id, reviews, other, orders, pair, attrs) VALUES (1, [{author: 'a', comment: 'nice red', rating: 5}], " +
                "{{author: 'a', comment: 'red', rating: 1}}, [{items: [{note: 'fast ship'}]}], " +
                "(1, {author: 'a', comment: 'red', rating: 5}), [{'comment': 'red'}, {'comment': 'blue'}])");
        execute("INSERT INTO %s (id, reviews, other, orders) VALUES (2, [{author: 'b', comment: 'nice', rating: 4}, {author: 'c', comment: 'blue hat', rating: 2}], " +
                "{{author: 'b', comment: 'red', rating: 1}, {author: 'c', comment: 'blue', rating: 2}}, " +
                "[{items: [{note: 'fast'}]}, {items: [{note: 'ship'}]}])");
        execute("INSERT INTO %s (id, reviews) VALUES (3, [{author: 'd', comment: 'gone', rating: 1}])");
        execute("INSERT INTO %s (id, reviews) VALUES (4, [])");

        String rankNice = "{\"sort\": {\"$search\": {\"query\": \"nice\", \"path\": \"reviews.comment\"}}}";
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(search("{\"filter\": {\"reviews.comment\": {\"$match\": \"nice\"}}}"), row(1), row(2));
            assertRows(search("{\"filter\": {\"reviews.comment\": {\"$match\": {\"query\": \"nice blue\", \"matchCriteria\": \"all\"}}}}"), row(2));
            assertRows(search("{\"filter\": {\"reviews.comment\": {\"$phrase\": \"nice red\"}}}"), row(1));
            assertRows(search("{\"filter\": {\"reviews.comment\": {\"$phrase\": \"nice blue\"}}}"));
            assertRowsIgnoringOrder(search("{\"filter\": {\"$not\": {\"reviews.comment\": {\"$match\": \"nice\"}}}}"), row(3), row(4));
            assertRows(search(rankNice), row(1), row(2));
            assertRows(executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1", rankNice), row(1));
            assertRows(search("{\"filter\": {\"other.comment\": {\"$match\": \"red blue\"}}}"), row(2));
            assertRows(search("{\"filter\": {\"other.comment\": {\"$phrase\": \"red blue\"}}}"));
            assertRowsIgnoringOrder(search("{\"filter\": {\"orders.items.note\": {\"$match\": \"fast ship\"}}}"), row(1), row(2));
            assertRows(search("{\"filter\": {\"orders.items.note\": {\"$phrase\": \"fast ship\"}}}"), row(1));
            assertRows(search("{\"filter\": {\"pair.comment\": {\"$match\": \"red\"}}}"), row(1));
            assertRows(search("{\"filter\": {\"attrs.comment\": {\"$match\": {\"query\": \"red blue\", \"matchCriteria\": \"all\"}}}}"), row(1));
            assertRows(search("{\"filter\": {\"attrs.comment\": {\"$phrase\": \"red blue\"}}}"));
            assertRows(executeSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"reviews.comment\": {\"$match\": \"nice\"}}}')"), row(2L));
        });

        // multi-cell list append in a new sstable lengthens row 1 from 2 to 4 words (vs row 2's 3 words), reversing rank
        execute("UPDATE %s SET reviews = reviews + [{author: 'e', comment: 'warm wool', rating: 5}] WHERE id = 1");
        execute("DELETE FROM %s WHERE id = 3");
        runThenFlushThenCompact(() -> {
            assertRows(search("{\"filter\": {\"reviews.comment\": {\"$match\": \"nice wool\"}}}"), row(1));
            assertRows(search("{\"filter\": {\"reviews.comment\": {\"$phrase\": \"warm wool\"}}}"), row(1));
            assertRows(search("{\"filter\": {\"reviews.comment\": {\"$phrase\": \"red warm\"}}}"));
            assertRows(search("{\"filter\": {\"reviews.comment\": {\"$match\": \"gone\"}}}"));
            assertRows(search(rankNice), row(2), row(1));
            assertRows(executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1", rankNice), row(2));
            assertRows(search("{\"filter\": {\"pair.comment\": {\"$match\": \"red\"}}}"), row(1));
            assertRows(search("{\"filter\": {\"attrs.comment\": {\"$match\": {\"query\": \"red blue\", \"matchCriteria\": \"all\"}}}}"), row(1));
            assertRows(search("{\"filter\": {\"attrs.comment\": {\"$phrase\": \"red blue\"}}}"));
            assertRows(executeSearch("SELECT count(*) FROM %s WHERE expr(" + index + ", '{\"filter\": {\"reviews.comment\": {\"$match\": \"nice wool\"}}}')"), row(1L));
        });
    }

    @Test
    public void testRefused() throws Throwable
    {
        String create = "CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'";
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, c vector<float, 2>)");
        index = createIndex(create);
        assertInvalidMessage("sort.$key.id", "SELECT * FROM %s WHERE expr(" + index + ", '{\"sort\": {\"a\": 1, \"$key.id\": 1}}')");
        assertThatThrownBy(() -> executeSearch("SELECT * FROM %s WHERE expr(" + index + ", '{\"sort\": {\"a\": 1, \"$key.id\": 1}}')")).hasMessageContaining("name the column itself");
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
        createTable("CREATE TABLE %s (\"_id\" double PRIMARY KEY, a int)");
        assertInvalidMessage("can't have the column _id of the type double", create);
    }

    private UntypedResultSet search(String expression) throws Throwable
    {
        return executeLocalSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 10", expression);
    }

    private void insertRow(String id, String title, String body, long created, int votes, String... tags) throws Throwable
    {
        execute("INSERT INTO %s (id, title, body, tags, created, votes) VALUES (?, ?, ?, ?, ?, ?)", id, title, body, set((Object[]) tags), new Date(created), votes);
    }
}
