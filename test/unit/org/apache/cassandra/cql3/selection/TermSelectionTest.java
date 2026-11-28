/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.cql3.selection;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.datastax.driver.core.PreparedStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.ColumnSpecification;
import org.apache.cassandra.cql3.Duration;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.TypeParser;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.VECTOR_FLOAT_ONLY;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class TermSelectionTest extends CQLTester
{
    @BeforeClass
    public static void setUp()
    {
        VECTOR_FLOAT_ONLY.setBoolean(false);
    }

    @AfterClass
    public static void tearDown()
    {
        VECTOR_FLOAT_ONLY.setBoolean(true);
    }

    // Helper method for testSelectLiteral()
    private void assertConstantResult(UntypedResultSet result, Object constant)
    {
        assertRows(result,
                   row(1, "one", constant),
                   row(2, "two", constant),
                   row(3, "three", constant));
    }

    @Test
    public void testSelectLiteral() throws Throwable
    {
        long timestampInMicros = System.currentTimeMillis() * 1000;
        createTable("CREATE TABLE %s (pk int, ck int, t text, PRIMARY KEY (pk, ck) )");
        execute("INSERT INTO %s (pk, ck, t) VALUES (?, ?, ?) USING TIMESTAMP ?", 1, 1, "one", timestampInMicros);
        execute("INSERT INTO %s (pk, ck, t) VALUES (?, ?, ?) USING TIMESTAMP ?", 1, 2, "two", timestampInMicros);
        execute("INSERT INTO %s (pk, ck, t) VALUES (?, ?, ?) USING TIMESTAMP ?", 1, 3, "three", timestampInMicros);

        assertInvalidMessage("Cannot infer type for term", "SELECT ck, t, 'a const' FROM %s");
        assertConstantResult(execute("SELECT ck, t, (text)'a const' FROM %s"), "a const");

        assertInvalidMessage("Cannot infer type for term", "SELECT ck, t, 42 FROM %s");
        assertConstantResult(execute("SELECT ck, t, (smallint)42 FROM %s"), (short) 42);

        assertInvalidMessage("Cannot infer type for term", "SELECT ck, t, (1, 'foo') FROM %s");
        assertConstantResult(execute("SELECT ck, t, (tuple<int, text>)(1, 'foo') FROM %s"), tuple(1, "foo"));

        assertInvalidMessage("Cannot infer type for term ((1)) in selection clause", "SELECT ck, t, ((1)) FROM %s");
        // We cannot differentiate a tuple containing a tuple from a tuple between parentheses.
        assertInvalidMessage("Cannot infer type for term ((tuple<int>)(1))", "SELECT ck, t, ((tuple<int>)(1)) FROM %s");
        assertConstantResult(execute("SELECT ck, t, (tuple<tuple<int>>)((1)) FROM %s"), tuple(tuple(1)));

        assertInvalidMessage("Cannot infer type for term", "SELECT ck, t, [1, 2, 3] FROM %s");
        assertConstantResult(execute("SELECT ck, t, (list<int>)[1, 2, 3] FROM %s"), list(1, 2, 3));

        assertInvalidMessage("Cannot infer type for term", "SELECT ck, t, {1, 2, 3} FROM %s");
        assertConstantResult(execute("SELECT ck, t, (set<int>){1, 2, 3} FROM %s"), set(1, 2, 3));

        assertInvalidMessage("Cannot infer type for term", "SELECT ck, t, {1: 'foo', 2: 'bar', 3: 'baz'} FROM %s");
        assertConstantResult(execute("SELECT ck, t, (map<int, text>){1: 'foo', 2: 'bar', 3: 'baz'} FROM %s"), map(1, "foo", 2, "bar", 3, "baz"));

        assertInvalidMessage("Cannot infer type for term", "SELECT ck, t, {} FROM %s");
        assertConstantResult(execute("SELECT ck, t, (map<int, text>){} FROM %s"), map());
        assertConstantResult(execute("SELECT ck, t, (set<int>){} FROM %s"), set());

        assertColumnNames(execute("SELECT ck, t, (int)42, (int)43 FROM %s"), "ck", "t", "(int)42", "(int)43");
        assertRows(execute("SELECT ck, t, (int) 42, (int) 43 FROM %s"),
                   row(1, "one", 42, 43),
                   row(2, "two", 42, 43),
                   row(3, "three", 42, 43));

        assertRows(execute("SELECT min(ck), max(ck), [min(ck), max(ck)] FROM %s"), row(1, 3, list(1, 3)));
        assertRows(execute("SELECT [min(ck), max(ck)] FROM %s"), row(list(1, 3)));
        assertRows(execute("SELECT {min(ck), max(ck)} FROM %s"), row(set(1, 3)));

        // We need to use a cast to differentiate between a map and an UDT
        assertInvalidMessage("Cannot infer type for term {'min': system.min(ck), 'max': system.max(ck)}",
                             "SELECT {'min' : min(ck), 'max' : max(ck)} FROM %s");
        assertRows(execute("SELECT (map<text, int>){'min' : min(ck), 'max' : max(ck)} FROM %s"), row(map("min", 1, "max", 3)));

        assertRows(execute("SELECT [1, min(ck), max(ck)] FROM %s"), row(list(1, 1, 3)));
        assertRows(execute("SELECT {1, min(ck), max(ck)} FROM %s"), row(set(1, 1, 3)));
        assertRows(execute("SELECT (map<text, int>) {'litteral' : 1, 'min' : min(ck), 'max' : max(ck)} FROM %s"), row(map("litteral", 1, "min", 1, "max", 3)));

        // Test List nested within Lists
        assertRows(execute("SELECT [[], [min(ck), max(ck)]] FROM %s"),
                   row(list(list(), list(1, 3))));
        assertRows(execute("SELECT [[], [CAST(pk AS BIGINT), CAST(ck AS BIGINT), WRITETIME(t)]] FROM %s"),
                   row(list(list(), list(1L, 1L, timestampInMicros))),
                   row(list(list(), list(1L, 2L, timestampInMicros))),
                   row(list(list(), list(1L, 3L, timestampInMicros))));
        assertRows(execute("SELECT [[min(ck)], [max(ck)]] FROM %s"),
                   row(list(list(1), list(3))));
        assertRows(execute("SELECT [[min(ck)], ([max(ck)])] FROM %s"),
                   row(list(list(1), list(3))));
        assertRows(execute("SELECT [[pk], [ck]] FROM %s"),
                   row(list(list(1), list(1))),
                   row(list(list(1), list(2))),
                   row(list(list(1), list(3))));
        assertRows(execute("SELECT [[pk], [ck]] FROM %s WHERE pk = 1 ORDER BY ck DESC"),
                   row(list(list(1), list(3))),
                   row(list(list(1), list(2))),
                   row(list(list(1), list(1))));

        // Test Sets nested within Lists
        assertRows(execute("SELECT [{}, {min(ck), max(ck)}] FROM %s"),
                   row(list(set(), set(1, 3))));
        assertRows(execute("SELECT [{}, {CAST(pk AS BIGINT), CAST(ck AS BIGINT), WRITETIME(t)}] FROM %s"),
                   row(list(set(), set(1L, 1L, timestampInMicros))),
                   row(list(set(), set(1L, 2L, timestampInMicros))),
                   row(list(set(), set(1L, 3L, timestampInMicros))));
        assertRows(execute("SELECT [{min(ck)}, {max(ck)}] FROM %s"),
                   row(list(set(1), set(3))));
        assertRows(execute("SELECT [{min(ck)}, ({max(ck)})] FROM %s"),
                   row(list(set(1), set(3))));
        assertRows(execute("SELECT [{pk}, {ck}] FROM %s"),
                   row(list(set(1), set(1))),
                   row(list(set(1), set(2))),
                   row(list(set(1), set(3))));
        assertRows(execute("SELECT [{pk}, {ck}] FROM %s WHERE pk = 1 ORDER BY ck DESC"),
                   row(list(set(1), set(3))),
                   row(list(set(1), set(2))),
                   row(list(set(1), set(1))));
        assertInvalidMessage("Invalid collection literal: all selectors must have the same CQL type inside collection literals",
                             "SELECT [{pk, t}, {ck}] FROM %s WHERE pk = 1");
        assertInvalidMessage("Invalid collection literal: all selectors must have the same CQL type inside collection literals",
                             "SELECT [{pk}, {t}] FROM %s WHERE pk = 1");

        // Test Maps nested within Lists
        assertRows(execute("SELECT [{}, (map<text, int>){'min' : min(ck), 'max' : max(ck)}] FROM %s"),
                   row(list(map(), map("min", 1, "max", 3))));
        assertRows(execute("SELECT [{}, (map<text, bigint>){'pk' : CAST(pk AS BIGINT), 'ck' : CAST(ck AS BIGINT), 'writetime' : WRITETIME(t)}] FROM %s"),
                   row(list(map(), map("pk", 1L, "ck", 1L, "writetime", timestampInMicros))),
                   row(list(map(), map("pk", 1L, "ck", 2L, "writetime", timestampInMicros))),
                   row(list(map(), map("pk", 1L, "ck", 3L, "writetime", timestampInMicros))));
        assertRows(execute("SELECT [{}, (map<text, int>){'pk' : pk, 'ck' : ck}] FROM %s WHERE pk = 1 ORDER BY ck DESC"),
                   row(list(map(), map("pk", 1, "ck", 3))),
                   row(list(map(), map("pk", 1, "ck", 2))),
                   row(list(map(), map("pk", 1, "ck", 1))));

        // Test Tuples nested within Lists
        assertRows(execute("SELECT [(pk, ck, WRITETIME(t))] FROM %s"),
                   row(list(tuple(1, 1, timestampInMicros))),
                   row(list(tuple(1, 2, timestampInMicros))),
                   row(list(tuple(1, 3, timestampInMicros))));
        assertRows(execute("SELECT [(min(ck), max(ck))] FROM %s"),
                   row(list(tuple(1, 3))));
        assertInvalidMessage("Invalid collection literal: all selectors must have the same CQL type inside collection literals",
                             "SELECT [(CAST(pk AS BIGINT), CAST(ck AS BIGINT)), (t, writetime(t))] FROM %s");

        assertRows(execute("SELECT [(CAST(pk AS BIGINT), CAST(ck AS BIGINT), t), (CAST(pk AS BIGINT), CAST(ck AS BIGINT))] FROM %s"),
                   row(list(tuple(1L, 1L, "one"), tuple(1L, 1L))),
                   row(list(tuple(1L, 2L, "two"), tuple(1L, 2L))),
                   row(list(tuple(1L, 3L, "three"), tuple(1L, 3L))));

        assertRows(execute("SELECT [(CAST(pk AS BIGINT), CAST(ck AS BIGINT)), (CAST(pk AS BIGINT), CAST(ck AS BIGINT), t)] FROM %s"),
                   row(list(tuple(1L, 1L), tuple(1L, 1L, "one"))),
                   row(list(tuple(1L, 2L), tuple(1L, 2L, "two"))),
                   row(list(tuple(1L, 3L), tuple(1L, 3L, "three"))));
        assertInvalidMessage("Invalid collection literal: all selectors must have the same CQL type inside collection literals",
                             "SELECT [(CAST(pk AS BIGINT), t, CAST(ck AS BIGINT)), (CAST(pk AS BIGINT), CAST(ck AS BIGINT))] FROM %s");

        // list of tuples of tuples
        assertRows(execute("SELECT [((t,t, t), (t,t,CAST(ck AS BIGINT))), ((t,t), (t,t,CAST(ck AS BIGINT)))] FROM %s"),
                   row(list(tuple(tuple("one", "one", "one"), tuple("one", "one", 1L)),
                            tuple(tuple("one", "one"), tuple("one", "one", 1L)))),
                   row(list(tuple(tuple("two", "two", "two"), tuple("two", "two", 2L)),
                            tuple(tuple("two", "two"), tuple("two", "two", 2L)))),
                   row(list(tuple(tuple("three", "three", "three"), tuple("three", "three", 3L)),
                            tuple(tuple("three", "three"), tuple("three", "three", 3L)))));

        assertRows(execute("SELECT [((t,t), (t,t,CAST(ck AS BIGINT))), ((t,t), (t,t,CAST(ck AS BIGINT),t))] FROM %s"),
                   row(list(tuple(tuple("one", "one"), tuple("one", "one", 1L)),
                            tuple(tuple("one", "one"), tuple("one", "one", 1L, "one")))),
                   row(list(tuple(tuple("two", "two"), tuple("two", "two", 2L)),
                            tuple(tuple("two", "two"), tuple("two", "two", 2L, "two")))),
                   row(list(tuple(tuple("three", "three"), tuple("three", "three", 3L)),
                            tuple(tuple("three", "three"), tuple("three", "three", 3L, "three")))));

        // single element tuple: tuple(t) incompatible with tuple(long, long)
        assertInvalidMessage("(t) is not of the expected type: tuple<bigint, bigint>",
                             "SELECT [(CAST(pk AS BIGINT), CAST(ck AS BIGINT)), (t)] FROM %s");

        assertInvalidMessage("(cast(ck as bigint)) is not of the expected type: tuple<text, text>",
                             "SELECT [(t, t), (CAST(ck AS BIGINT))] FROM %s");

        // single element tuple: tuple(long) compatible with tuple(long, long)
        assertRows(execute("SELECT [(CAST(pk AS BIGINT), CAST(ck AS BIGINT)), (CAST(ck AS BIGINT))] FROM %s"),
                   row(list(tuple(1L, 1L), tuple(1L))),
                   row(list(tuple(1L, 2L), tuple(2L))),
                   row(list(tuple(1L, 3L), tuple(3L))));

        // Test UDTs nested within Lists
        String type = createType("CREATE TYPE %s(a int, b int, c bigint)");
        assertRows(execute("SELECT [(" + type + "){a : min(ck), b: max(ck)}] FROM %s"),
                   row(list(userType("a", 1, "b", 3, "c", null))));
        assertRows(execute("SELECT [(" + type + "){a : pk, b : ck, c : WRITETIME(t)}] FROM %s"),
                   row(list(userType("a", 1, "b", 1, "c", timestampInMicros))),
                   row(list(userType("a", 1, "b", 2, "c", timestampInMicros))),
                   row(list(userType("a", 1, "b", 3, "c", timestampInMicros))));
        assertRows(execute("SELECT [(" + type + "){a : pk, b : ck, c : WRITETIME(t)}] FROM %s WHERE pk = 1 ORDER BY ck DESC"),
                   row(list(userType("a", 1, "b", 3, "c", timestampInMicros))),
                   row(list(userType("a", 1, "b", 2, "c", timestampInMicros))),
                   row(list(userType("a", 1, "b", 1, "c", timestampInMicros))));

        // Test Lists nested within Sets
        assertRows(execute("SELECT {[], [min(ck), max(ck)]} FROM %s"),
                   row(set(list(), list(1, 3))));
        assertRows(execute("SELECT {[], [pk, ck]} FROM %s LIMIT 2"),
                   row(set(list(), list(1, 1))),
                   row(set(list(), list(1, 2))));
        assertRows(execute("SELECT {[], [pk, ck]} FROM %s WHERE pk = 1 ORDER BY ck DESC LIMIT 2"),
                   row(set(list(), list(1, 3))),
                   row(set(list(), list(1, 2))));
        assertRows(execute("SELECT {[min(ck)], ([max(ck)])} FROM %s"),
                   row(set(list(1), list(3))));
        assertRows(execute("SELECT {[pk], ([ck])} FROM %s"),
                   row(set(list(1), list(1))),
                   row(set(list(1), list(2))),
                   row(set(list(1), list(3))));
        assertRows(execute("SELECT {([min(ck)]), [max(ck)]} FROM %s"),
                   row(set(list(1), list(3))));
        assertInvalidMessage("Invalid collection literal: all selectors must have the same CQL type inside collection literals",
                             "SELECT {[min(ck), writetime(t)], [max(ck)]} FROM %s");
        assertInvalidMessage("Invalid collection literal: all selectors must have the same CQL type inside collection literals",
                             "SELECT {[writetime(t)], [max(ck)]} FROM %s");

        // Test Sets nested within Sets
        assertRows(execute("SELECT {{}, {min(ck), max(ck)}} FROM %s"),
                   row(set(set(), set(1, 3))));
        assertRows(execute("SELECT {{}, {pk, ck}} FROM %s LIMIT 2"),
                   row(set(set(), set(1, 1))),
                   row(set(set(), set(1, 2))));
        assertRows(execute("SELECT {{}, {pk, ck}} FROM %s WHERE pk = 1 ORDER BY ck DESC LIMIT 2"),
                   row(set(set(), set(1, 3))),
                   row(set(set(), set(1, 2))));
        assertRows(execute("SELECT {{min(ck)}, ({max(ck)})} FROM %s"),
                   row(set(set(1), set(3))));
        assertRows(execute("SELECT {{pk}, ({ck})} FROM %s"),
                   row(set(set(1), set(1))),
                   row(set(set(1), set(2))),
                   row(set(set(1), set(3))));
        assertRows(execute("SELECT {({min(ck)}), {max(ck)}} FROM %s"),
                   row(set(set(1), set(3))));

        // Test Maps nested within Sets
        assertRows(execute("SELECT {{}, (map<text, int>){'min' : min(ck), 'max' : max(ck)}} FROM %s"),
                   row(set(map(), map("min", 1, "max", 3))));
        assertRows(execute("SELECT {{}, (map<text, int>){'pk' : pk, 'ck' : ck}} FROM %s"),
                   row(set(map(), map("pk", 1, "ck", 1))),
                   row(set(map(), map("pk", 1, "ck", 2))),
                   row(set(map(), map("pk", 1, "ck", 3))));

        // Test Tuples nested within Sets
        assertRows(execute("SELECT {(pk, ck, WRITETIME(t))} FROM %s"),
                   row(set(tuple(1, 1, timestampInMicros))),
                   row(set(tuple(1, 2, timestampInMicros))),
                   row(set(tuple(1, 3, timestampInMicros))));
        assertRows(execute("SELECT {(min(ck), max(ck))} FROM %s"),
                   row(set(tuple(1, 3))));
        assertInvalidMessage("Invalid collection literal: all selectors must have the same CQL type inside collection literals",
                             "SELECT {(min(ck), max(ck)), (t, writetime(t))} FROM %s");

        assertRows(execute("SELECT {(CAST(pk AS BIGINT), CAST(ck AS BIGINT), t), (CAST(pk AS BIGINT), CAST(ck AS BIGINT))} FROM %s"),
                   row(set(tuple(1L, 1L, "one"), tuple(1L, 1L))),
                   row(set(tuple(1L, 2L, "two"), tuple(1L, 2L))),
                   row(set(tuple(1L, 3L, "three"), tuple(1L, 3L))));

        assertRows(execute("SELECT {(CAST(pk AS BIGINT), CAST(ck AS BIGINT)), (CAST(pk AS BIGINT), CAST(ck AS BIGINT), t)} FROM %s"),
                   row(set(tuple(1L, 1L), tuple(1L, 1L, "one"))),
                   row(set(tuple(1L, 2L), tuple(1L, 2L, "two"))),
                   row(set(tuple(1L, 3L), tuple(1L, 3L, "three"))));

        assertInvalidMessage("Invalid collection literal: all selectors must have the same CQL type inside collection literals",
                             "SELECT {(CAST(pk AS BIGINT), t, CAST(ck AS BIGINT)), (CAST(pk AS BIGINT), CAST(ck AS BIGINT))} FROM %s");

        assertInvalidMessage("Invalid collection literal: all selectors must have the same CQL type inside collection literals",
                             "SELECT {(CAST(pk AS BIGINT), t, CAST(ck AS BIGINT)), (CAST(pk AS BIGINT), CAST(ck AS BIGINT))} FROM %s");

        // set of tuples of tuples
        assertRows(execute("SELECT {((t,t, t), (t,t,CAST(ck AS BIGINT))), ((t,t), (t,t,CAST(ck AS BIGINT)))} FROM %s"),
                   row(set(tuple(tuple("one", "one", "one"), tuple("one", "one", 1L)),
                           tuple(tuple("one", "one"), tuple("one", "one", 1L)))),
                   row(set(tuple(tuple("two", "two", "two"), tuple("two", "two", 2L)),
                           tuple(tuple("two", "two"), tuple("two", "two", 2L)))),
                   row(set(tuple(tuple("three", "three", "three"), tuple("three", "three", 3L)),
                           tuple(tuple("three", "three"), tuple("three", "three", 3L)))));

        assertRows(execute("SELECT {((t,t), (t,t,CAST(ck AS BIGINT))), ((t,t), (t,t,CAST(ck AS BIGINT),t))} FROM %s"),
                   row(set(tuple(tuple("one", "one"), tuple("one", "one", 1L)),
                           tuple(tuple("one", "one"), tuple("one", "one", 1L, "one")))),
                   row(set(tuple(tuple("two", "two"), tuple("two", "two", 2L)),
                           tuple(tuple("two", "two"), tuple("two", "two", 2L, "two")))),
                   row(set(tuple(tuple("three", "three"), tuple("three", "three", 3L)),
                           tuple(tuple("three", "three"), tuple("three", "three", 3L, "three")))));

        // getExactType for (t) is null
        assertInvalidMessage("(t) is not of the expected type: tuple<bigint, bigint>",
                             "SELECT {(CAST(pk AS BIGINT), CAST(ck AS BIGINT)), (t), (CAST(pk AS BIGINT), CAST(ck AS BIGINT))} FROM %s");

        // Test UDTs nested within Sets
        assertRows(execute("SELECT {(" + type + "){a : min(ck), b: max(ck)}} FROM %s"),
                   row(set(userType("a", 1, "b", 3, "c", null))));
        assertRows(execute("SELECT {(" + type + "){a : pk, b : ck, c : WRITETIME(t)}} FROM %s"),
                   row(set(userType("a", 1, "b", 1, "c", timestampInMicros))),
                   row(set(userType("a", 1, "b", 2, "c", timestampInMicros))),
                   row(set(userType("a", 1, "b", 3, "c", timestampInMicros))));
        assertRows(execute("SELECT {(" + type + "){a : pk, b : ck, c : WRITETIME(t)}} FROM %s WHERE pk = 1 ORDER BY ck DESC"),
                   row(set(userType("a", 1, "b", 3, "c", timestampInMicros))),
                   row(set(userType("a", 1, "b", 2, "c", timestampInMicros))),
                   row(set(userType("a", 1, "b", 1, "c", timestampInMicros))));

        // Test Lists nested within Maps
        assertRows(execute("SELECT (map<frozen<list<int>>, frozen<list<int>>>){[min(ck)]:[max(ck)]} FROM %s"),
                   row(map(list(1), list(3))));
        assertRows(execute("SELECT (map<frozen<list<int>>, frozen<list<int>>>){[pk]: [ck]} FROM %s"),
                   row(map(list(1), list(1))),
                   row(map(list(1), list(2))),
                   row(map(list(1), list(3))));

        // Test Sets nested within Maps
        assertRows(execute("SELECT (map<frozen<set<int>>, frozen<set<int>>>){{min(ck)} : {max(ck)}} FROM %s"),
                   row(map(set(1), set(3))));
        assertRows(execute("SELECT (map<frozen<set<int>>, frozen<set<int>>>){{pk} : {ck}} FROM %s"),
                   row(map(set(1), set(1))),
                   row(map(set(1), set(2))),
                   row(map(set(1), set(3))));

        // Test Maps nested within Maps
        assertRows(execute("SELECT (map<frozen<map<text, int>>, frozen<map<text, int>>>){{'min' : min(ck)} : {'max' : max(ck)}} FROM %s"),
                   row(map(map("min", 1), map("max", 3))));
        assertRows(execute("SELECT (map<frozen<map<text, int>>, frozen<map<text, int>>>){{'pk' : pk} : {'ck' : ck}} FROM %s"),
                   row(map(map("pk", 1), map("ck", 1))),
                   row(map(map("pk", 1), map("ck", 2))),
                   row(map(map("pk", 1), map("ck", 3))));

        // Test Tuples nested within Maps
        assertRows(execute("SELECT (map<frozen<tuple<int, int>>, frozen<tuple<bigint>>>){(pk, ck) : (WRITETIME(t))} FROM %s"),
                   row(map(tuple(1, 1), tuple(timestampInMicros))),
                   row(map(tuple(1, 2), tuple(timestampInMicros))),
                   row(map(tuple(1, 3), tuple(timestampInMicros))));
        assertRows(execute("SELECT (map<frozen<tuple<int>> , frozen<tuple<int>>>){(min(ck)) : (max(ck))} FROM %s"),
                   row(map(tuple(1), tuple(3))));

        // Test UDTs nested within Maps
        assertRows(execute("SELECT (map<int, frozen<" + type + ">>){ck : {a : min(ck), b: max(ck)}} FROM %s"),
                   row(map(1, userType("a", 1, "b", 3, "c", null))));
        assertRows(execute("SELECT (map<int, frozen<" + type + ">>){ck : {a : pk, b : ck, c : WRITETIME(t)}} FROM %s"),
                   row(map(1, userType("a", 1, "b", 1, "c", timestampInMicros))),
                   row(map(2, userType("a", 1, "b", 2, "c", timestampInMicros))),
                   row(map(3, userType("a", 1, "b", 3, "c", timestampInMicros))));
        assertRows(execute("SELECT (map<int, frozen<" + type + ">>){ck : {a : pk, b : ck, c : WRITETIME(t)}} FROM %s WHERE pk = 1 ORDER BY ck DESC"),
                   row(map(3, userType("a", 1, "b", 3, "c", timestampInMicros))),
                   row(map(2, userType("a", 1, "b", 2, "c", timestampInMicros))),
                   row(map(1, userType("a", 1, "b", 1, "c", timestampInMicros))));

        // Test Lists nested within Tuples
        assertRows(execute("SELECT ([min(ck)], [max(ck)]) FROM %s"),
                   row(tuple(list(1), list(3))));
        assertRows(execute("SELECT ([pk], [ck]) FROM %s"),
                   row(tuple(list(1), list(1))),
                   row(tuple(list(1), list(2))),
                   row(tuple(list(1), list(3))));

        // Test Sets nested within Tuples
        assertRows(execute("SELECT ({min(ck)}, {max(ck)}) FROM %s"),
                   row(tuple(set(1), set(3))));
        assertRows(execute("SELECT ({pk}, {ck}) FROM %s"),
                   row(tuple(set(1), set(1))),
                   row(tuple(set(1), set(2))),
                   row(tuple(set(1), set(3))));

        // Test Maps nested within Tuples
        assertRows(execute("SELECT ((map<text, int>){'min' : min(ck)}, (map<text, int>){'max' : max(ck)}) FROM %s"),
                   row(tuple(map("min", 1), map("max", 3))));
        assertRows(execute("SELECT ((map<text, int>){'pk' : pk}, (map<text, int>){'ck' : ck}) FROM %s"),
                   row(tuple(map("pk", 1), map("ck", 1))),
                   row(tuple(map("pk", 1), map("ck", 2))),
                   row(tuple(map("pk", 1), map("ck", 3))));

        // Test Tuples nested within Tuples
        assertRows(execute("SELECT (tuple<tuple<int, int, bigint>>)((pk, ck, WRITETIME(t))) FROM %s"),
                   row(tuple(tuple(1, 1, timestampInMicros))),
                   row(tuple(tuple(1, 2, timestampInMicros))),
                   row(tuple(tuple(1, 3, timestampInMicros))));
        assertRows(execute("SELECT (tuple<tuple<int, int, bigint>>)((min(ck), max(ck))) FROM %s"),
                   row(tuple(tuple(1, 3))));

        assertRows(execute("SELECT ((t, WRITETIME(t)), (CAST(pk AS BIGINT), CAST(ck AS BIGINT))) FROM %s"),
                   row(tuple(tuple("one", timestampInMicros), tuple(1L, 1L))),
                   row(tuple(tuple("two", timestampInMicros), tuple(1L, 2L))),
                   row(tuple(tuple("three", timestampInMicros), tuple(1L, 3L))));

        // Test UDTs nested within Tuples
        assertRows(execute("SELECT (tuple<" + type + ">)({a : min(ck), b: max(ck)}) FROM %s"),
                   row(tuple(userType("a", 1, "b", 3, "c", null))));
        assertRows(execute("SELECT (tuple<" + type + ">)({a : pk, b : ck, c : WRITETIME(t)}) FROM %s"),
                   row(tuple(userType("a", 1, "b", 1, "c", timestampInMicros))),
                   row(tuple(userType("a", 1, "b", 2, "c", timestampInMicros))),
                   row(tuple(userType("a", 1, "b", 3, "c", timestampInMicros))));
        assertRows(execute("SELECT (tuple<" + type + ">)({a : pk, b : ck, c : WRITETIME(t)}) FROM %s WHERE pk = 1 ORDER BY ck DESC"),
                   row(tuple(userType("a", 1, "b", 3, "c", timestampInMicros))),
                   row(tuple(userType("a", 1, "b", 2, "c", timestampInMicros))),
                   row(tuple(userType("a", 1, "b", 1, "c", timestampInMicros))));

        // Test Lists nested within UDTs
        String containerType = createType("CREATE TYPE %s(l list<int>)");
        assertRows(execute("SELECT (" + containerType + "){l : [min(ck), max(ck)]} FROM %s"),
                   row(userType("l", list(1, 3))));
        assertRows(execute("SELECT (" + containerType + "){l : [pk, ck]} FROM %s"),
                   row(userType("l", list(1, 1))),
                   row(userType("l", list(1, 2))),
                   row(userType("l", list(1, 3))));

        // Test Sets nested within UDTs
        containerType = createType("CREATE TYPE %s(s set<int>)");
        assertRows(execute("SELECT (" + containerType + "){s : {min(ck), max(ck)}} FROM %s"),
                   row(userType("s", set(1, 3))));
        assertRows(execute("SELECT (" + containerType + "){s : {pk, ck}} FROM %s"),
                   row(userType("s", set(1))),
                   row(userType("s", set(1, 2))),
                   row(userType("s", set(1, 3))));

        // Test Maps nested within UDTs
        containerType = createType("CREATE TYPE %s(m map<text, int>)");
        assertRows(execute("SELECT (" + containerType + "){m : {'min' : min(ck), 'max' : max(ck)}} FROM %s"),
                   row(userType("m", map("min", 1, "max", 3))));
        assertRows(execute("SELECT (" + containerType + "){m : {'pk' : pk, 'ck' : ck}} FROM %s"),
                   row(userType("m", map("pk", 1, "ck", 1))),
                   row(userType("m", map("pk", 1, "ck", 2))),
                   row(userType("m", map("pk", 1, "ck", 3))));

        // Test Tuples nested within UDTs
        containerType = createType("CREATE TYPE %s(t tuple<int, int>, w tuple<bigint>)");
        assertRows(execute("SELECT (" + containerType + "){t : (pk, ck), w : (WRITETIME(t))} FROM %s"),
                   row(userType("t", tuple(1, 1), "w", tuple(timestampInMicros))),
                   row(userType("t", tuple(1, 2), "w", tuple(timestampInMicros))),
                   row(userType("t", tuple(1, 3), "w", tuple(timestampInMicros))));

        // Test UDTs nested within Maps
        containerType = createType("CREATE TYPE %s(t frozen<" + type + ">)");
        assertRows(execute("SELECT (" + containerType + "){t : {a : min(ck), b: max(ck)}} FROM %s"),
                   row(userType("t", userType("a", 1, "b", 3, "c", null))));
        assertRows(execute("SELECT (" + containerType + "){t : {a : pk, b : ck, c : WRITETIME(t)}} FROM %s"),
                   row(userType("t", userType("a", 1, "b", 1, "c", timestampInMicros))),
                   row(userType("t", userType("a", 1, "b", 2, "c", timestampInMicros))),
                   row(userType("t", userType("a", 1, "b", 3, "c", timestampInMicros))));
        assertRows(execute("SELECT (" + containerType + "){t : {a : pk, b : ck, c : WRITETIME(t)}} FROM %s WHERE pk = 1 ORDER BY ck DESC"),
                   row(userType("t", userType("a", 1, "b", 3, "c", timestampInMicros))),
                   row(userType("t", userType("a", 1, "b", 2, "c", timestampInMicros))),
                   row(userType("t", userType("a", 1, "b", 1, "c", timestampInMicros))));


        // Test Litteral Set with Duration elements
        assertInvalidMessage("Durations are not allowed inside sets: frozen<set<duration>>",
                             "SELECT pk, ck, (set<duration>){2d, 1mo} FROM %s");

        assertInvalidMessage("Invalid field selection: system.min(ck) of type int is not a user type",
                             "SELECT min(ck).min FROM %s");
        assertInvalidMessage("Invalid field selection: (map<text, int>){'min': system.min(ck), 'max': system.max(ck)} of type frozen<map<text, int>> is not a user type",
                             "SELECT (map<text, int>) {'min' : min(ck), 'max' : max(ck)}.min FROM %s");
    }

    @Test
    public void testCollectionLiteralsWithDurations() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, d1 duration, d2 duration, PRIMARY KEY (pk, ck) )");
        execute("INSERT INTO %s (pk, ck, d1, d2) VALUES (1, 1, 15h, 13h)");
        execute("INSERT INTO %s (pk, ck, d1, d2) VALUES (1, 2, 10h, 12h)");
        execute("INSERT INTO %s (pk, ck, d1, d2) VALUES (1, 3, 11h, 13h)");

        assertRows(execute("SELECT [d1, d2] FROM %s"),
                   row(list(Duration.from("15h"), Duration.from("13h"))),
                   row(list(Duration.from("10h"), Duration.from("12h"))),
                   row(list(Duration.from("11h"), Duration.from("13h"))));

        assertInvalidMessage("Durations are not allowed inside sets: frozen<set<duration>>", "SELECT {d1, d2} FROM %s");

        assertRows(execute("SELECT (map<int, duration>){ck : d1} FROM %s"),
                   row(map(1, Duration.from("15h"))),
                   row(map(2, Duration.from("10h"))),
                   row(map(3, Duration.from("11h"))));

        assertInvalidMessage("Durations are not allowed as map keys: frozen<map<duration, int>>",
                             "SELECT (map<duration, int>){d1 : ck, d2 :ck} FROM %s");
    }

    @Test
    public void testSelectUDTLiteral() throws Throwable
    {
        String type = createType("CREATE TYPE %s(a int, b text)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v " + type + ')');

        execute("INSERT INTO %s(k, v) VALUES (?, ?)", 0, userType("a", 3, "b", "foo"));

        assertInvalidMessage("Cannot infer type for term", "SELECT { a: 4, b: 'bar'} FROM %s");

        assertRows(execute("SELECT k, v, (" + type + "){ a: 4, b: 'bar'} FROM %s"),
            row(0, userType("a", 3, "b", "foo"), userType("a", 4, "b", "bar"))
        );

        assertRows(execute("SELECT k, v, (" + type + ")({ a: 4, b: 'bar'}) FROM %s"),
            row(0, userType("a", 3, "b", "foo"), userType("a", 4, "b", "bar"))
        );

        assertRows(execute("SELECT k, v, ((" + type + "){ a: 4, b: 'bar'}).a FROM %s"),
                   row(0, userType("a", 3, "b", "foo"), 4)
        );

        assertRows(execute("SELECT k, v, (" + type + "){ a: 4, b: 'bar'}.a FROM %s"),
                   row(0, userType("a", 3, "b", "foo"), 4)
        );

        assertInvalidMessage("Cannot infer type for term", "SELECT { a: 4} FROM %s");

        assertRows(execute("SELECT k, v, (" + type + "){ a: 4} FROM %s"),
            row(0, userType("a", 3, "b", "foo"), userType("a", 4, "b", null))
        );

        assertRows(execute("SELECT k, v, (" + type + "){ b: 'bar'} FROM %s"),
                   row(0, userType("a", 3, "b", "foo"), userType("a", null, "b", "bar"))
        );

        execute("INSERT INTO %s(k, v) VALUES (?, ?)", 1, userType("a", 5, "b", "foo"));
        assertRows(execute("SELECT (" + type + "){ a: max(v.a) , b: 'max'} FROM %s"),
                   row(userType("a", 5, "b", "max"))
        );
        assertRows(execute("SELECT (" + type + "){ a: min(v.a) , b: 'min'} FROM %s"),
                   row(userType("a", 3, "b", "min"))
        );
    }

    @Test
    public void testSetAndMapLiteralsWithNullElements() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int, i2 int, t text, t2 text, u frozen<" + type + ">, u2 frozen<" + type + ">)");
        execute("INSERT INTO %s (k, i, t, u) VALUES (0, 7, 'x', {a: 1, b: 2})");
        SetType<Integer> intSet = SetType.getInstance(Int32Type.instance, false);
        MapType<Integer, Integer> intMap = MapType.getInstance(Int32Type.instance, Int32Type.instance, false);

        // a null element is kept, as in a list literal, and sorted first
        assertEquals(intSet.pack(Arrays.asList(null, ByteBufferUtil.bytes(7))),
                     selectedValue("SELECT {i, i2} FROM %s"));
        assertEquals(intSet.pack(Arrays.asList(null, ByteBufferUtil.bytes(7))),
                     selectedValue("SELECT {i, i2, i} FROM %s"));
        assertEquals(intSet.pack(Arrays.asList(null, ByteBufferUtil.bytes(7))),
                     selectedValue("SELECT (set<int>){i, i2} FROM %s"));
        assertEquals(intMap.pack(Arrays.asList(null, ByteBufferUtil.bytes(7))),
                     selectedValue("SELECT (map<int, int>){i2: i} FROM %s"));
        assertEquals(intMap.pack(Arrays.asList(ByteBufferUtil.bytes(7), null)),
                     selectedValue("SELECT (map<int, int>){i: i2} FROM %s"));

        // a key given twice is kept once, with the last value
        assertEquals(intMap.pack(Arrays.asList(ByteBufferUtil.bytes(7), ByteBufferUtil.bytes(7))),
                     selectedValue("SELECT (map<int, int>){i: k, i: i} FROM %s"));
        assertEquals(intMap.pack(Arrays.asList(null, ByteBufferUtil.bytes(0))),
                     selectedValue("SELECT (map<int, int>){i2: i, i2: k} FROM %s"));

        // a set, list or map with a null element, as a set element or a map key, is sorted with the null first
        ListType<ByteBuffer> bytesList = ListType.getInstance(BytesType.instance, false);
        MapType<ByteBuffer, ByteBuffer> bytesMap = MapType.getInstance(BytesType.instance, BytesType.instance, false);
        ByteBuffer setWithNull = bytesList.pack(Arrays.asList(null, ByteBufferUtil.bytes(7)));
        ByteBuffer set = bytesList.pack(Arrays.asList(ByteBufferUtil.bytes(7)));
        ByteBuffer listWithNull = bytesList.pack(Arrays.asList(ByteBufferUtil.bytes(7), null));
        ByteBuffer list = bytesList.pack(Arrays.asList(ByteBufferUtil.bytes(7), ByteBufferUtil.bytes(7)));
        ByteBuffer mapWithNullKey = bytesMap.pack(Arrays.asList(null, ByteBufferUtil.bytes(7)));
        ByteBuffer mapWithNullValue = bytesMap.pack(Arrays.asList(ByteBufferUtil.bytes(7), null));
        ByteBuffer map = bytesMap.pack(Arrays.asList(ByteBufferUtil.bytes(7), ByteBufferUtil.bytes(7)));
        assertEquals(bytesList.pack(Arrays.asList(setWithNull)),
                     selectedValue("SELECT {{i, i2}} FROM %s"));
        assertEquals(bytesList.pack(Arrays.asList(setWithNull, set)),
                     selectedValue("SELECT {{i}, {i, i2}} FROM %s"));
        assertEquals(bytesList.pack(Arrays.asList(listWithNull, list)),
                     selectedValue("SELECT {[i, i], [i, i2]} FROM %s"));
        assertEquals(bytesList.pack(Arrays.asList(mapWithNullKey, map)),
                     selectedValue("SELECT {(map<int, int>){i: i}, (map<int, int>){i2: i}} FROM %s"));
        assertEquals(bytesList.pack(Arrays.asList(mapWithNullValue, map)),
                     selectedValue("SELECT {(map<int, int>){i: i}, (map<int, int>){i: i2}} FROM %s"));
        assertEquals(bytesMap.pack(Arrays.asList(setWithNull, ByteBufferUtil.bytes(1), set, ByteBufferUtil.bytes(2))),
                     selectedValue("SELECT (map<frozen<set<int>>, int>){{i}: 2, {i, i2}: 1} FROM %s"));

        assertEquals(new HashSet<>(Arrays.asList(null, "x")), executeNet("SELECT {t, t2} FROM %s").one().getSet(0, String.class));
        assertEquals(2, executeNet("SELECT {u, u2} FROM %s").one().getSet(0, UDTValue.class).size());
        assertEquals(Collections.singletonMap(null, 7), executeNet("SELECT (map<text, int>){t2: i} FROM %s").one().getMap(0, String.class, Integer.class));
    }

    @Test
    public void testSetAndMapLiteralsWithNullElementsAsFunctionArguments() throws Throwable
    {
        String fSet = createFunction(KEYSPACE,
                                     "set<int>",
                                     "CREATE FUNCTION %s (s set<int>) " +
                                     "CALLED ON NULL INPUT " +
                                     "RETURNS int " +
                                     "LANGUAGE java\n" +
                                     "AS 'return s.size();';");
        String fMap = createFunction(KEYSPACE,
                                     "map<int, int>",
                                     "CREATE FUNCTION %s (m map<int, int>) " +
                                     "CALLED ON NULL INPUT " +
                                     "RETURNS int " +
                                     "LANGUAGE java\n" +
                                     "AS 'return m.size();';");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int, i2 int)");
        execute("INSERT INTO %s (k, i) VALUES (0, 7)");

        assertEquals(2, executeNet("SELECT " + fSet + "({i, i2}) FROM %s").one().getInt(0));
        assertEquals(1, executeNet("SELECT " + fMap + "({i2: i}) FROM %s").one().getInt(0));
        assertEquals(2, executeNet("SELECT collection_count({i, i2}) FROM %s").one().getInt(0));
        assertEquals(2, executeNet("SELECT collection_count((set<int>){i, i2}) FROM %s").one().getInt(0));
        assertEquals(1, executeNet("SELECT collection_count((map<int, int>){i2: i}) FROM %s").one().getInt(0));
    }

    @Test
    public void testCollectionLiteralsOfValueCompatibleElementTypes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int, vi varint, vi2 varint, bi bigint, ts timestamp, tm time, t text)");
        execute("INSERT INTO %s (k, i, vi, vi2, bi, ts, tm, t) VALUES (0, 7, 10, 7, 9, 1000, '00:00:01', 'x')");
        BigInteger seven = BigInteger.valueOf(7);
        BigInteger ten = BigInteger.valueOf(10);

        // the type of the first element is kept if it can read the values of the others, like a varint for an int
        assertRows(execute("SELECT [vi, i], [[vi], [i]], [bi, ts] FROM %s"),
                   row(list(ten, seven), list(list(ten), list(seven)), list(9L, 1000L)));
        assertEquals(Arrays.asList(ten, seven), executeNet("SELECT [vi, i] FROM %s").one().getList(0, BigInteger.class));
        assertEquals(Arrays.asList(9L, 1000L), executeNet("SELECT [bi, ts] FROM %s").one().getList(0, Long.class));
        List<TupleValue> tuples = executeNet("SELECT [(vi, t), (i, t)] FROM %s").one().getList(0, TupleValue.class);
        assertEquals(ten, tuples.get(0).getVarint(0));
        assertEquals(seven, tuples.get(1).getVarint(0));
        assertEquals("x", tuples.get(1).getString(1));

        // the elements of a set are sorted and deduplicated as varints
        assertRows(execute("SELECT {vi, i}, {vi2, i} FROM %s"), row(set(seven, ten), set(seven)));
        assertEquals(new HashSet<>(Arrays.asList(seven, ten)), executeNet("SELECT {vi, i} FROM %s").one().getSet(0, BigInteger.class));
        assertEquals(1, executeNet("SELECT {vi2, i} FROM %s").one().getSet(0, BigInteger.class).size());

        String incompatible = "Invalid collection literal: all selectors must have the same CQL type inside collection literals";
        // a later element's type is only used if it reads and orders the values of the previous elements in the same
        // way; a varint doesn't order the values of an int as an int does, and a time can read a bigint but not a
        // timestamp
        assertInvalidMessage(incompatible, "SELECT [i, vi] FROM %s");
        assertInvalidMessage(incompatible, "SELECT {i, vi} FROM %s");
        assertInvalidMessage(incompatible, "SELECT [[i], [vi]] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [(i, t), (vi, t)] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [bi, tm] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [bi, ts, tm] FROM %s");
        // elements whose types can't read each other's values are still rejected
        assertInvalidMessage(incompatible, "SELECT [bi, i] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [i, bi] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [i, t] FROM %s");
        assertInvalidMessage(incompatible, "SELECT {vi, t} FROM %s");
        // a frozen set of varints doesn't sort its elements as a frozen set of ints does
        assertInvalidMessage(incompatible, "SELECT [{vi}, {i}] FROM %s");
    }

    @Test
    public void testCollectionLiteralElementTypes() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int, j int, bi bigint, vi varint, t text, " +
                    "v " + type + ", fv frozen<" + type + ">, l list<int>, fl frozen<list<int>>, tp tuple<int, int>)");
        execute("INSERT INTO %s (k, i, j, bi, vi, t, v, fv, l, fl, tp) " +
                "VALUES (0, 7, 8, 9, 10, 'x', {a: 1, b: 2}, {a: 3, b: 4}, [1], [2], (5, 6))");

        // elements that are not of the element type of the collection, between parentheses or not
        String incompatible = "Invalid collection literal: all selectors must have the same CQL type inside collection literals";
        assertInvalidMessage("(i) is not of the expected type: " + type, "SELECT [v, (i)] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [v, i] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [i, t] FROM %s");
        assertInvalidMessage("(t) is not of the expected type: int", "SELECT [i, (t)] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [i, bi] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [i, writetime(i)] FROM %s");
        assertInvalidMessage("(v) is not of the expected type: list<int>", "SELECT [l, (v)] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [[i], [t]] FROM %s");
        assertInvalidMessage("(t) is not of the expected type: int", "SELECT {i, (t)} FROM %s");
        assertInvalidMessage("(i) is not of the expected type: " + type, "SELECT {v, (i)} FROM %s");
        assertInvalidMessage("{i: t} is not of the expected type: frozen<map<int, int>>",
                             "SELECT [(map<int, int>){i: j}, {i: t}] FROM %s");
        assertInvalidMessage("{t: j} is not of the expected type: frozen<map<int, int>>",
                             "SELECT [(map<int, int>){i: j}, {t: j}] FROM %s");
        assertInvalidMessage("{a: t} is not of the expected type: " + type, "SELECT [v, {a: t}] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [tp, (i, t)] FROM %s");
        assertInvalidMessage("(1, t) is not of the expected type: tuple<int, int>", "SELECT [tp, (1, t)] FROM %s");

        // elements of the element type of the collection, or whose values are values of it
        Object v = userType("a", 1, "b", 2);
        Object fv = userType("a", 3, "b", 4);
        assertRows(execute("SELECT [fv, (fv)] FROM %s"), row(list(fv, fv)));
        assertRows(execute("SELECT [(int) 1, i] FROM %s"), row(list(1, 7)));
        assertRows(execute("SELECT [i, (j)] FROM %s"), row(list(7, 8)));
        assertRows(execute("SELECT [i, 1, null] FROM %s"), row(list(7, 1, null)));
        assertRows(execute("SELECT [vi, i] FROM %s"), row(list(BigInteger.valueOf(10), BigInteger.valueOf(7))));
        assertRows(execute("SELECT {i, (j)} FROM %s"), row(set(7, 8)));
        assertRows(execute("SELECT [l, fl] FROM %s"), row(list(list(1), list(2))));
        assertRows(execute("SELECT [fl, l] FROM %s"), row(list(list(2), list(1))));
        assertRows(execute("SELECT [[i], [(j)]] FROM %s"), row(list(list(7), list(8))));
        assertRows(execute("SELECT [(map<int, int>){i: j}, {j: (i)}] FROM %s"), row(list(map(7, 8), map(8, 7))));
        assertRows(execute("SELECT [tp, (i, j)] FROM %s"), row(list(tuple(5, 6), tuple(7, 8))));
        assertRows(execute("SELECT [fv, {a: i, b: 1}] FROM %s"), row(list(fv, userType("a", 7, "b", 1))));
        assertRows(execute("SELECT [v, fv] FROM %s"), row(list(v, fv)));
        assertRows(execute("SELECT [fv, v] FROM %s"), row(list(fv, v)));
        assertRows(execute("SELECT [v, (v)] FROM %s"), row(list(v, v)));
        assertRows(execute("SELECT [fv, (v)] FROM %s"), row(list(fv, v)));
        assertRows(execute("SELECT [v, tp] FROM %s"), row(list(v, userType("a", 5, "b", 6))));
        assertRows(execute("SELECT [[v], [fv]] FROM %s"), row(list(list(v), list(fv))));
        assertRows(execute("SELECT [[fv], [v]] FROM %s"), row(list(list(fv), list(v))));
        assertRows(execute("SELECT to_json([v, (fv)]) FROM %s"), row("[{\"a\": 1, \"b\": 2}, {\"a\": 3, \"b\": 4}]"));

        // the client decodes the values
        for (String literal : new String[]{ "[fv, (fv)]", "[(int) 1, i]", "[i, (j)]", "[i, 1, null]", "[vi, i]", "{i, (j)}",
                                            "[l, fl]", "[fl, l]", "[[i], [(j)]]", "[(map<int, int>){i: j}, {j: (i)}]",
                                            "[tp, (i, j)]", "[fv, {a: i, b: 1}]", "[v, fv]", "[fv, v]", "[v, (v)]",
                                            "[fv, (v)]", "[v, tp]", "[[v], [fv]]", "[[fv], [v]]" })
            assertNotNull(literal, executeNet("SELECT " + literal + " FROM %s").one().getObject(0));
    }

    @Test
    public void testSetLiteralWithCastOrFunctionParameterType() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int)");
        execute("INSERT INTO %s (k, i) VALUES (0, 30)");
        String varintSet = createFunction(KEYSPACE, "set<varint>",
                                          "CREATE FUNCTION %s (x set<varint>) CALLED ON NULL INPUT " +
                                          "RETURNS text LANGUAGE java AS 'return String.valueOf(x);'");

        // the set keeps the int type of its elements, so it is sorted and deduplicated as ints and read as varints
        assertRowsNet(executeNet("SELECT collection_count((set<varint>){i, 30}) FROM %s"), row(1));
        assertRowsNet(executeNet("SELECT to_json((set<varint>){i, 1}) FROM %s"), row("[1, 30]"));
        assertRowsNet(executeNet("SELECT " + varintSet + "({i, 1}) FROM %s"), row("[1, 30]"));
    }

    @Test
    public void testBindMarkersInCollectionLiteralWithCastOrFunctionParameterType() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int)");
        execute("INSERT INTO %s (k, i) VALUES (0, 30)");
        String varintSet = createFunction(KEYSPACE, "set<varint>",
                                          "CREATE FUNCTION %s (x set<varint>) CALLED ON NULL INPUT " +
                                          "RETURNS text LANGUAGE java AS 'return String.valueOf(x);'");
        String varintLists = createFunction(KEYSPACE, "list<frozen<list<varint>>>",
                                            "CREATE FUNCTION %s (x list<frozen<list<varint>>>) CALLED ON NULL INPUT " +
                                            "RETURNS text LANGUAGE java AS 'return String.valueOf(x);'");

        // bind markers keep the element type of the literal if all its elements are of it, as without a cast or function
        for (String selector : new String[]{ "(list<varint>)[i, ?]", varintSet + "({i, ?})", varintLists + "([[i], [?]])" })
        {
            PreparedStatement prepared = sessionNet().prepare(formatQuery("SELECT " + selector + " FROM %s"));
            assertEquals(selector, "int", prepared.getVariables().getType(0).toString());
            assertRowCountNet(sessionNet().execute(prepared.bind(5)), 1);
        }
    }

    @Test
    public void testTupleLiteralWithTooManyComponents() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int, v " + type + ", " +
                    "tp frozen<tuple<int, int>>, tp3 frozen<tuple<int, int, int>>)");
        execute("INSERT INTO %s (k, i, v, tp, tp3) VALUES (0, 7, {a: 1, b: 2}, (5, 6), (1, 2, 3))");

        String message = "(1, 2, 3) is not of the expected type: tuple<int, int>";
        assertInvalidMessage(message, "SELECT [tp, (1, 2, 3)] FROM %s");
        assertInvalidMessage(message, "SELECT {tp, (1, 2, 3)} FROM %s");
        assertInvalidMessage(message, "SELECT [[tp], [(1, 2, 3)]] FROM %s");
        assertInvalidMessage("(tp, (1, 2, 3)) is not of the expected type: tuple<tuple<int, int>, tuple<int, int>>",
                             "SELECT [(tp, tp), (tp, (1, 2, 3))] FROM %s");
        assertInvalidMessage("{1: (1, 2, 3)} is not of the expected type: frozen<map<int, tuple<int, int>>>",
                             "SELECT [(map<int, frozen<tuple<int, int>>>){1: tp}, {1: (1, 2, 3)}] FROM %s");
        assertInvalidMessage("(1, 2, 3, 4) is not of the expected type: tuple<int, int, int>",
                             "SELECT [tp, tp3, (1, 2, 3, 4)] FROM %s");
        assertInvalidMessage("(1, 2, 3) is not of the expected type: " + type, "SELECT [v, (1, 2, 3)] FROM %s");

        // a tuple literal may have fewer components than its type
        assertRows(execute("SELECT [tp3, (1, 2)] FROM %s"), row(list(tuple(1, 2, 3), tuple(1, 2))));
        assertRows(execute("SELECT [tp3, (i, i)] FROM %s"), row(list(tuple(1, 2, 3), tuple(7, 7))));
    }

    @Test
    public void testCollectionLiteralTypeOfWiderElement() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int, b int)");
        String type3 = createType("CREATE TYPE %s (a int, b int, c int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v " + type + ", fv3 frozen<" + type3 + ">, " +
                    "tp frozen<tuple<int, int>>, tp3 frozen<tuple<int, int, int>>, tt frozen<tuple<text, int>>, " +
                    "l list<frozen<tuple<int, int>>>, l3 list<frozen<tuple<int, int, int>>>)");
        execute("INSERT INTO %s (k, v, fv3, tp, tp3, tt, l, l3) VALUES " +
                "(0, {a: 4, b: 5}, {a: 6, b: 7, c: 8}, (9, 10), (11, 12, 13), ('x', 14), [(15, 16)], [(17, 18, 19)])");

        // a tuple or user type with more components is the type of the literal, whatever the order of the elements
        String tupleList = "(list<frozen<tuple<int, int, int>>>)";
        assertSameResultNet("SELECT [tp, tp3] FROM %s", "SELECT " + tupleList + "[tp, tp3] FROM %s");
        assertSameResultNet("SELECT [tp3, tp] FROM %s", "SELECT " + tupleList + "[tp3, tp] FROM %s");
        assertSameResultNet("SELECT [tp, null, tp3] FROM %s", "SELECT " + tupleList + "[tp, null, tp3] FROM %s");
        assertSameResultNet("SELECT [v, tp3] FROM %s", "SELECT " + tupleList + "[v, tp3] FROM %s");
        assertSameResultNet("SELECT [tp, v, tp3] FROM %s", "SELECT " + tupleList + "[tp, v, tp3] FROM %s");
        assertSameResultNet("SELECT {tp, tp3} FROM %s", "SELECT (set<frozen<tuple<int, int, int>>>){tp, tp3} FROM %s");
        assertEquals(executeNet("SELECT [l3, l3] FROM %s").getColumnDefinitions().getType(0),
                     executeNet("SELECT [l, l3] FROM %s").getColumnDefinitions().getType(0));
        assertSameResultNet("SELECT [[tp], [tp3]] FROM %s",
                            "SELECT (list<frozen<list<frozen<tuple<int, int, int>>>>>)[[tp], [tp3]] FROM %s");

        List<TupleValue> tuples = executeNet("SELECT [tp, tp3] FROM %s").one().getList(0, TupleValue.class);
        assertEquals(10, tuples.get(0).getInt(1));
        assertTrue(tuples.get(0).isNull(2));
        assertEquals(13, tuples.get(1).getInt(2));

        ResultSet result = executeNet("SELECT [v, fv3] FROM %s");
        assertEquals(executeNet("SELECT [fv3, fv3] FROM %s").getColumnDefinitions().getType(0),
                     result.getColumnDefinitions().getType(0));
        List<UDTValue> values = result.one().getList(0, UDTValue.class);
        assertEquals(5, values.get(0).getInt("b"));
        assertTrue(values.get(0).isNull("c"));
        assertEquals(8, values.get(1).getInt("c"));

        assertRowsNet(executeNet("SELECT collection_count([[tp], [tp3]]) FROM %s"), row(2));
        String tupleLists = createFunction(KEYSPACE, "list<frozen<list<frozen<tuple<int, int, int>>>>>",
                                           "CREATE FUNCTION %s (x list<frozen<list<frozen<tuple<int, int, int>>>>>) " +
                                           "CALLED ON NULL INPUT RETURNS text LANGUAGE java AS 'return String.valueOf(x);'");
        assertRowsNet(executeNet("SELECT " + tupleLists + "([[tp], [tp3]]) FROM %s"), row("[[(9,10,NULL)], [(11,12,13)]]"));

        // the first element type is kept when all the elements are of it
        assertEquals(executeNet("SELECT [tp, tp] FROM %s").getColumnDefinitions().getType(0),
                     executeNet("SELECT [tp, v] FROM %s").getColumnDefinitions().getType(0));
        assertEquals(executeNet("SELECT [v, v] FROM %s").getColumnDefinitions().getType(0),
                     executeNet("SELECT [v, tp] FROM %s").getColumnDefinitions().getType(0));

        // no element type of which all the elements are
        String incompatible = "Invalid collection literal: all selectors must have the same CQL type inside collection literals";
        assertInvalidMessage(incompatible, "SELECT [tp, tt, tp3] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [tp3, tt] FROM %s");
    }

    @Test
    public void testCollectionLiteralTypeOfWiderNativeElement() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int, b bigint, vi varint, at ascii, txt text, bl blob, " +
                    "d date, tm time, ts timestamp, u uuid, tu timeuuid)");
        execute("INSERT INTO %s (k, i, b, vi, at, txt, bl, d, tm, ts, u, tu) VALUES (0, 1, 2, 3, 'a', 'b', 0xcafe, " +
                "'2020-01-01', '01:00:00', '2020-01-01 00:00:00+0000', 3e5e9a3a-3f6e-4d0a-9a39-7c2b5e3f4a10, " +
                "6d3d1c40-c25b-11ee-8000-000000000000)");

        // a text reads and orders the values of an ascii as an ascii does, and a blob those of a text
        assertSameResultNet("SELECT [at, txt] FROM %s", "SELECT (list<text>)[at, txt] FROM %s");
        assertSameResultNet("SELECT {at, txt} FROM %s", "SELECT (set<text>){at, txt} FROM %s");
        assertSameResultNet("SELECT [at, txt, bl] FROM %s", "SELECT (list<blob>)[at, txt, bl] FROM %s");

        // a first element type that reads the values of the others is kept
        assertSameResultNet("SELECT [bl, i] FROM %s", "SELECT (list<blob>)[bl, i] FROM %s");
        assertSameResultNet("SELECT [vi, b] FROM %s", "SELECT (list<varint>)[vi, b] FROM %s");
        assertSameResultNet("SELECT [u, tu] FROM %s", "SELECT (list<uuid>)[u, tu] FROM %s");

        // a later type that reads the values of the earlier ones but doesn't order them in the same way isn't used, and
        // neither is one whose values are those of another type but mean other values
        String incompatible = "Invalid collection literal: all selectors must have the same CQL type inside collection literals";
        assertInvalidMessage(incompatible, "SELECT [i, bl] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [b, vi] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [tu, u] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [i, d] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [b, tm] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [ts, vi] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [[i], [d]] FROM %s");
        assertInvalidMessage(incompatible, "SELECT [(i, i), (d, i)] FROM %s");
    }

    private void assertSameResultNet(String query, String expectedQuery)
    {
        ResultSet result = executeNet(query);
        ResultSet expected = executeNet(expectedQuery);
        assertEquals(expected.getColumnDefinitions().getType(0), result.getColumnDefinitions().getType(0));
        Row row = result.one();
        Row expectedRow = expected.one();
        assertEquals(expectedRow.getBytesUnsafe(0), row.getBytesUnsafe(0));
        assertEquals(expectedRow.getObject(0), row.getObject(0));
    }

    private ByteBuffer selectedValue(String query) throws Throwable
    {
        UntypedResultSet result = execute(query);
        return result.one().getBytes(result.metadata().get(0).name.toString());
    }

    @Test
    public void testSelectLiteralWithReversedTypeHint() throws Throwable
    {
        String type = createType("CREATE TYPE %s(a int, b text)");
        createTable("CREATE TABLE %s (pk int, s frozen<set<int>>, l frozen<list<int>>, m frozen<map<int, text>>, t frozen<tuple<int, text>>, u frozen<" + type + ">, v vector<int, 2>, " +
                    "PRIMARY KEY (pk, s, l, m, t, u, v)) WITH CLUSTERING ORDER BY (s DESC, l DESC, m DESC, t DESC, u DESC, v DESC)");
        execute("INSERT INTO %s (pk, s, l, m, t, u, v) VALUES (0, {}, [], {}, (0, ''), {a: 0}, [0, 0])");

        assertRows(execute("SELECT (" + typeHintOf("s") + "){1, 2} FROM %s"), row(set(1, 2)));
        assertRows(execute("SELECT (" + typeHintOf("s") + "){} FROM %s"), row(set()));
        assertRows(execute("SELECT (" + typeHintOf("l") + ")[1, 2] FROM %s"), row(list(1, 2)));
        assertRows(execute("SELECT (" + typeHintOf("m") + "){1: 'foo'} FROM %s"), row(map(1, "foo")));
        assertRows(execute("SELECT (" + typeHintOf("m") + "){} FROM %s"), row(map()));
        assertRows(execute("SELECT (" + typeHintOf("t") + ")(1, 'foo') FROM %s"), row(tuple(1, "foo")));
        assertRows(execute("SELECT (" + typeHintOf("u") + "){a: 1, b: 'foo'} FROM %s"), row(userType("a", 1, "b", "foo")));
        assertRows(execute("SELECT (" + typeHintOf("v") + ")[1, 2] FROM %s"), row(vector(1, 2)));

        assertInvalidMessage("Cannot assign value", "SELECT (" + typeHintOf("m") + "){1, 2} FROM %s");
    }

    private String typeHintOf(String column)
    {
        return "'" + currentTableMetadata().getColumn(ColumnIdentifier.getInterned(column, false)).type + "'";
    }

    @Test
    public void testInvalidSelect() throws Throwable
    {
        // Creates a table just so we can reference it in the (invalid) SELECT below
        createTable("CREATE TABLE %s (k int PRIMARY KEY)");

        assertInvalidMessage("Cannot infer type for term", "SELECT ? FROM %s");
        assertInvalidMessage("Cannot infer type for term", "SELECT k, ? FROM %s");

        assertInvalidMessage("Cannot infer type for term", "SELECT k, null FROM %s");
    }

    @Test
    public void testCollectionLiteralArgumentOfAnotherType() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, i int, j int)");
        execute("INSERT INTO %s (k, i, j) VALUES (0, 1, 2)");

        // The client gets an InvalidQueryException, not a server error.
        assertInvalidNet("Type error: [i, j] cannot be passed as argument 0 of function system.count of type blob",
                         "SELECT count([i, j]) FROM %s");
        assertInvalidNet("Type error: [1, 2] cannot be passed as argument 0 of function system.count of type blob",
                         "SELECT count([1, 2]) FROM %s");
        assertInvalidNet("Type error: {i: j} cannot be passed as argument 0 of function system.count of type blob",
                         "SELECT count({i: j}) FROM %s");
        assertInvalidNet("Type error: {i, j} cannot be passed as argument 0 of function system.count of type blob",
                         "SELECT count({i, j}) FROM %s");
        assertInvalidNet("Type error: (i, j) cannot be passed as argument 0 of function system.count of type blob",
                         "SELECT count((i, j)) FROM %s");
        assertInvalidThrow(InvalidRequestException.class, "SELECT k FROM %s WHERE k = blob_as_int({1: 2})");
        assertInvalidNet("Type error: [i, []] cannot be passed as argument 0 of function system.max of type frozen<list<int>>",
                         "SELECT max([i, []]) FROM %s");

        assertRowsNet(executeNet("SELECT max([i, j]), max((map<int, int>){i: j}) FROM %s"), row(list(1, 2), map(1, 2)));
    }

    private void assertInvalidNet(String errorMessage, String query) throws Throwable
    {
        assertInvalidThrowMessage(Optional.of(ProtocolVersion.CURRENT), errorMessage, InvalidQueryException.class, query);
    }

    private void assertColumnSpec(ColumnSpecification spec, String expectedName, AbstractType<?> expectedType)
    {
        assertEquals(expectedName, spec.name.toString());
        assertEquals(expectedType, spec.type);
    }

    @Test
    public void testSelectPrepared() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, t text, PRIMARY KEY (pk, ck) )");
        execute("INSERT INTO %s (pk, ck, t) VALUES (1, 1, 'one')");
        execute("INSERT INTO %s (pk, ck, t) VALUES (1, 2, 'two')");
        execute("INSERT INTO %s (pk, ck, t) VALUES (1, 3, 'three')");

        String query = "SELECT (int)?, (decimal):adecimal, (text)?, (tuple<int,text>):atuple, pk, ck, t FROM %s WHERE pk = ?";
        ResultMessage.Prepared prepared = prepare(query);

        List<ColumnSpecification> boundNames = prepared.metadata.names;

        // 5 bound variables
        assertEquals(5, boundNames.size());
        assertColumnSpec(boundNames.get(0), "[selection]", Int32Type.instance);
        assertColumnSpec(boundNames.get(1), "adecimal", DecimalType.instance);
        assertColumnSpec(boundNames.get(2), "[selection]", UTF8Type.instance);
        assertColumnSpec(boundNames.get(3), "atuple", TypeParser.parse("TupleType(Int32Type,UTF8Type)").freeze());
        assertColumnSpec(boundNames.get(4), "pk", Int32Type.instance);


        List<ColumnSpecification> resultNames = prepared.resultMetadata.names;

        // 7 result "columns"
        assertEquals(7, resultNames.size());
        assertColumnSpec(resultNames.get(0), "(int)?", Int32Type.instance);
        assertColumnSpec(resultNames.get(1), "(decimal)?", DecimalType.instance);
        assertColumnSpec(resultNames.get(2), "(text)?", UTF8Type.instance);
        assertColumnSpec(resultNames.get(3), "(tuple<int, text>)?", TypeParser.parse("TupleType(Int32Type,UTF8Type)").freeze());
        assertColumnSpec(resultNames.get(4), "pk", Int32Type.instance);
        assertColumnSpec(resultNames.get(5), "ck", Int32Type.instance);
        assertColumnSpec(resultNames.get(6), "t", UTF8Type.instance);

        assertRows(execute(query, 88, BigDecimal.TEN, "foo bar baz", tuple(42, "ursus"), 1),
                   row(88, BigDecimal.TEN, "foo bar baz", tuple(42, "ursus"),
                       1, 1, "one"),
                   row(88, BigDecimal.TEN, "foo bar baz", tuple(42, "ursus"),
                       1, 2, "two"),
                   row(88, BigDecimal.TEN, "foo bar baz", tuple(42, "ursus"),
                       1, 3, "three"));
    }

    @Test
    public void testConstantFunctionArgs() throws Throwable
    {
        String fInt = createFunction(KEYSPACE,
                                     "int,int",
                                     "CREATE FUNCTION %s (val1 int, val2 int) " +
                                     "CALLED ON NULL INPUT " +
                                     "RETURNS int " +
                                     "LANGUAGE java\n" +
                                     "AS 'return Math.max(val1, val2);';");
        String fFloat = createFunction(KEYSPACE,
                                       "float,float",
                                       "CREATE FUNCTION %s (val1 float, val2 float) " +
                                       "CALLED ON NULL INPUT " +
                                       "RETURNS float " +
                                       "LANGUAGE java\n" +
                                       "AS 'return Math.max(val1, val2);';");
        String fText = createFunction(KEYSPACE,
                                      "text,text",
                                      "CREATE FUNCTION %s (val1 text, val2 text) " +
                                      "CALLED ON NULL INPUT " +
                                      "RETURNS text " +
                                      "LANGUAGE java\n" +
                                      "AS 'return val2;';");
        String fAscii = createFunction(KEYSPACE,
                                       "ascii,ascii",
                                       "CREATE FUNCTION %s (val1 ascii, val2 ascii) " +
                                       "CALLED ON NULL INPUT " +
                                       "RETURNS ascii " +
                                       "LANGUAGE java\n" +
                                       "AS 'return val2;';");
        String fTimeuuid = createFunction(KEYSPACE,
                                          "timeuuid,timeuuid",
                                          "CREATE FUNCTION %s (val1 timeuuid, val2 timeuuid) " +
                                          "CALLED ON NULL INPUT " +
                                          "RETURNS timeuuid " +
                                          "LANGUAGE java\n" +
                                          "AS 'return val2;';");

        createTable("CREATE TABLE %s (pk int PRIMARY KEY, valInt int, valFloat float, valText text, valAscii ascii, valTimeuuid timeuuid)");
        execute("INSERT INTO %s (pk, valInt, valFloat, valText, valAscii, valTimeuuid) " +
                "VALUES (1, 10, 10.0, '100', '100', 2deb23e0-96b5-11e5-b26d-a939dd1405a3)");

        assertRows(execute("SELECT pk, " + fInt + "(valInt, 100) FROM %s"),
                   row(1, 100));
        assertRows(execute("SELECT pk, " + fInt + "(valInt, (int)100) FROM %s"),
                   row(1, 100));
        assertInvalidMessage("Type error: (bigint)100 cannot be passed as argument 1 of function",
                             "SELECT pk, " + fInt + "(valInt, (bigint)100) FROM %s");
        assertRows(execute("SELECT pk, " + fFloat + "(valFloat, (float)100.00) FROM %s"),
                   row(1, 100f));
        assertRows(execute("SELECT pk, " + fText + "(valText, 'foo') FROM %s"),
                   row(1, "foo"));
        assertRows(execute("SELECT pk, " + fAscii + "(valAscii, (ascii)'foo') FROM %s"),
                   row(1, "foo"));
        assertRows(execute("SELECT pk, " + fTimeuuid + "(valTimeuuid, (timeuuid)34617f80-96b5-11e5-b26d-a939dd1405a3) FROM %s"),
                   row(1, UUID.fromString("34617f80-96b5-11e5-b26d-a939dd1405a3")));

        // ambiguous

        String fAmbiguousFunc1 = createFunction(KEYSPACE,
                                                "int,bigint",
                                                "CREATE FUNCTION %s (val1 int, val2 bigint) " +
                                                "CALLED ON NULL INPUT " +
                                                "RETURNS bigint " +
                                                "LANGUAGE java\n" +
                                                "AS 'return Math.max((long)val1, val2);';");
        assertRows(execute("SELECT pk, " + fAmbiguousFunc1 + "(valInt, 100) FROM %s"),
                   row(1, 100L));
        createFunctionOverload(fAmbiguousFunc1, "int,int",
                                                "CREATE FUNCTION %s (val1 int, val2 int) " +
                                                "CALLED ON NULL INPUT " +
                                                "RETURNS int " +
                                                "LANGUAGE java\n" +
                                                "AS 'return Math.max(val1, val2);';");
        assertRows(execute("SELECT pk, " + fAmbiguousFunc1 + "(valInt, 100) FROM %s"),
                   row(1, 100));
    }

    @Test
    public void testPreparedFunctionArgs() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, t text, i int, PRIMARY KEY (pk, ck) )");
        execute("INSERT INTO %s (pk, ck, t, i) VALUES (1, 1, 'one', 50)");
        execute("INSERT INTO %s (pk, ck, t, i) VALUES (1, 2, 'two', 100)");
        execute("INSERT INTO %s (pk, ck, t, i) VALUES (1, 3, 'three', 150)");

        String fIntMax = createFunction(KEYSPACE,
                                        "int,int",
                                        "CREATE FUNCTION %s (val1 int, val2 int) " +
                                        "CALLED ON NULL INPUT " +
                                        "RETURNS int " +
                                        "LANGUAGE java\n" +
                                        "AS 'return Math.max(val1, val2);';");

        // weak typing

        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, ?) FROM %s", 0),
                   row(1, 1, 50),
                   row(1, 2, 100),
                   row(1, 3, 150));
        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, ?) FROM %s", 100),
                   row(1, 1, 100),
                   row(1, 2, 100),
                   row(1, 3, 150));
        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, ?) FROM %s", 200),
                   row(1, 1, 200),
                   row(1, 2, 200),
                   row(1, 3, 200));

        // explicit typing

        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, (int)?) FROM %s", 0),
                   row(1, 1, 50),
                   row(1, 2, 100),
                   row(1, 3, 150));
        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, (int)?) FROM %s", 100),
                   row(1, 1, 100),
                   row(1, 2, 100),
                   row(1, 3, 150));
        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, (int)?) FROM %s", 200),
                   row(1, 1, 200),
                   row(1, 2, 200),
                   row(1, 3, 200));

        // weak typing

        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, ?) FROM %s WHERE pk = " + fIntMax + "(1,1)", 0),
                   row(1, 1, 50),
                   row(1, 2, 100),
                   row(1, 3, 150));
        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, ?) FROM %s WHERE pk = " + fIntMax + "(2,1)", 0));

        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, ?) FROM %s WHERE pk = " + fIntMax + "(?,1)", 0, 1),
                   row(1, 1, 50),
                   row(1, 2, 100),
                   row(1, 3, 150));
        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, ?) FROM %s WHERE pk = " + fIntMax + "(?,1)", 0, 2));

        // explicit typing

        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, (int)?) FROM %s WHERE pk = " + fIntMax + "((int)1,(int)1)", 0),
                   row(1, 1, 50),
                   row(1, 2, 100),
                   row(1, 3, 150));
        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, (int)?) FROM %s WHERE pk = " + fIntMax + "((int)2,(int)1)", 0));

        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, (int)?) FROM %s WHERE pk = " + fIntMax + "((int)?,(int)1)", 0, 1),
                   row(1, 1, 50),
                   row(1, 2, 100),
                   row(1, 3, 150));
        assertRows(execute("SELECT pk, ck, " + fIntMax + "(i, (int)?) FROM %s WHERE pk = " + fIntMax + "((int)?,(int)1)", 0, 2));

        assertInvalidMessage("Invalid unset value for argument", "SELECT pk, ck, " + fIntMax + "(i, (int)?) FROM %s WHERE pk = " + fIntMax + "((int)1,(int)1)", unset());
    }

    @Test
    public void testFunctionArgsFromDescendingColumns() throws Throwable
    {
        String innerType = createType("CREATE TYPE %s (y int)");
        String type = createType("CREATE TYPE %s (x int, sub frozen<" + innerType + ">)");
        for (String order : new String[]{ "ASC", "DESC" })
        {
            createTable(String.format("CREATE TABLE %%s (pk int, ck int, t text, u frozen<%1$s>, m frozen<map<int, int>>, l frozen<list<int>>, v vector<float, 2>, " +
                                      "PRIMARY KEY (pk, ck, t, u, m, l, v)) " +
                                      "WITH CLUSTERING ORDER BY (ck %2$s, t %2$s, u %2$s, m %2$s, l %2$s, v %2$s)", type, order));
            execute("INSERT INTO %s (pk, ck, t, u, m, l, v) VALUES (1, 2, 'a', {x: 3, sub: {y: 4}}, {1: 5}, [6, 7], [1.0, 0.0])");

            assertRows(execute("SELECT sum(u.x), max(u.x), sum(m[1]), max(m[1]) FROM %s"),
                       row(3, 3, 5, 5));
            assertRows(execute("SELECT u.x + 1, CAST(u.x AS bigint), toJson(u.x), [u.x], (u.sub).y, m[1] + 1, toJson(m[1..2]), CAST(t AS text) FROM %s"),
                       row(4, 3L, "3", list(3), 4, 6, "{\"1\": 5}", "a"));
            assertRows(execute("SELECT map_keys(m), collection_sum(l), similarity_cosine(v, [2.0, 0.0]), toJson({ck, pk}) FROM %s"),
                       row(set(1), 13, 1.0f, "[1, 2]"));

            execute("INSERT INTO %s (pk, ck, t, u, m, l, v) VALUES (1, 1, 'b', {x: 3, sub: {y: 4}}, {1: 5}, [6, 7], [1.0, 0.0])");
            assertRows(execute("SELECT max((ck, pk)), min((ck, pk)) FROM %s"),
                       row(tuple(2, 1), tuple(1, 1)));
        }
    }

    @Test
    public void testInsertUpdateDelete() throws Throwable
    {
        String fIntMax = createFunction(KEYSPACE,
                                        "int,int",
                                        "CREATE FUNCTION %s (val1 int, val2 int) " +
                                        "CALLED ON NULL INPUT " +
                                        "RETURNS int " +
                                        "LANGUAGE java\n" +
                                        "AS 'return Math.max(val1, val2);';");

        createTable("CREATE TABLE %s (pk int, ck int, t text, i int, PRIMARY KEY (pk, ck) )");

        execute("UPDATE %s SET i = " + fIntMax + "(100, 200) WHERE pk = 1 AND ck = 1");
        assertRows(execute("SELECT i FROM %s WHERE pk = 1 AND ck = 1"),
                   row(200));

        execute("UPDATE %s SET i = " + fIntMax + "(100, 300) WHERE pk = 1 AND ck = " + fIntMax + "(1,2)");
        assertRows(execute("SELECT i FROM %s WHERE pk = 1 AND ck = 2"),
                   row(300));

        execute("DELETE FROM %s WHERE pk = 1 AND ck = " + fIntMax + "(1,2)");
        assertRows(execute("SELECT i FROM %s WHERE pk = 1 AND ck = 2"));

        execute("INSERT INTO %s (pk, ck, i) VALUES (1, " + fIntMax + "(1,2), " + fIntMax + "(100, 300))");
        assertRows(execute("SELECT i FROM %s WHERE pk = 1 AND ck = 2"),
                   row(300));
    }
}
