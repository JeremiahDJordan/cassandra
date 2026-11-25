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

package org.apache.cassandra.cql3.validation.operations;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;

import org.assertj.core.api.Assertions;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.FunctionContext;
import org.apache.cassandra.cql3.functions.Arguments;
import org.apache.cassandra.cql3.functions.FunctionArguments;
import org.apache.cassandra.cql3.functions.NativeFunctions;
import org.apache.cassandra.cql3.functions.NativeScalarFunction;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.CQLTypeParser;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static java.lang.String.format;
import static org.apache.cassandra.config.CassandraRelevantProperties.VECTOR_FLOAT_ONLY;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;

public class CQLVectorTest extends CQLTester.InMemory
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
    
    @Test
    public void select()
    {
        createTable(KEYSPACE, "CREATE TABLE %s (pk vector<int, 2> primary key)");

        execute("INSERT INTO %s (pk) VALUES ([1, 2])");

        Vector<Integer> vector = vector(1, 2);
        Object[] row = row(vector);

        assertRows(execute("SELECT * FROM %s WHERE pk = [1, 2]"), row);
        assertRows(execute("SELECT * FROM %s WHERE pk = ?", vector), row);
        assertRows(execute("SELECT * FROM %s WHERE pk = [1, 1 + 1]"), row);
        assertRows(execute("SELECT * FROM %s WHERE pk = [1, ?]", 2), row);
        assertRows(execute("SELECT * FROM %s WHERE pk = [1, (int) ?]", 2), row);
        assertRows(execute("SELECT * FROM %s WHERE pk = [1, 1 + (int) ?]", 1), row);

        assertRows(execute("SELECT * FROM %s WHERE pk IN ([1, 2])"), row);
        assertRows(execute("SELECT * FROM %s WHERE pk IN ([1, 2], [1, 2])"), row);
        assertRows(execute("SELECT * FROM %s WHERE pk IN (?)", vector), row);
        assertRows(execute("SELECT * FROM %s WHERE pk IN ?", list(vector)), row);
        assertRows(execute("SELECT * FROM %s WHERE pk IN ([1, 1 + 1])"), row);
        assertRows(execute("SELECT * FROM %s WHERE pk IN ([1, ?])", 2), row);
        assertRows(execute("SELECT * FROM %s WHERE pk IN ([1, (int) ?])", 2), row);
        assertRows(execute("SELECT * FROM %s WHERE pk IN ([1, 1 + (int) ?])", 1), row);

        assertRows(execute("SELECT * FROM %s WHERE pk > [0, 0] AND pk < [1, 3] ALLOW FILTERING"), row);
        assertRows(execute("SELECT * FROM %s WHERE token(pk) = token([1, 2])"), row);

        assertRows(execute("SELECT * FROM %s"), row);
        Assertions.assertThat(execute("SELECT * FROM %s").one().getVector("pk", Int32Type.instance, 2))
                  .isEqualTo(vector);
    }

    @Test
    public void selectNonPk() throws Throwable
    {
        createTable(KEYSPACE, "CREATE TABLE %s (pk int primary key, value vector<int, 2>)");

        execute("INSERT INTO %s (pk, value) VALUES (0, [1, 2])");
        assertRows(execute("SELECT * FROM %s WHERE value=[1, 2] ALLOW FILTERING"), row(0, list(1, 2)));

        assertInvalidThrowMessage("Cannot execute this query as it might involve data filtering and thus may have unpredictable performance. If you want to execute this query despite the performance unpredictability, use ALLOW FILTERING",
                                  InvalidRequestException.class,
                                  "SELECT * FROM %s WHERE value=[1, 2]");
    }

    @Test
    public void insert()
    {
        Runnable test = () -> {
            assertRows(execute("SELECT * FROM %s"), row(list(1, 2)));
            execute("TRUNCATE %s");
            assertRows(execute("SELECT * FROM %s"));
        };

        createTable(KEYSPACE, "CREATE TABLE %s (pk vector<int, 2> primary key)");

        execute("INSERT INTO %s (pk) VALUES ([1, 2])");
        test.run();

        execute("INSERT INTO %s (pk) VALUES (?)", vector(1, 2));
        test.run();

        execute("INSERT INTO %s (pk) VALUES ([1, 1 + 1])");
        test.run();

        execute("INSERT INTO %s (pk) VALUES ([1, ?])", 2);
        test.run();

        execute("INSERT INTO %s (pk) VALUES ([1, (int) ?])", 2);
        test.run();

        execute("INSERT INTO %s (pk) VALUES ([1, 1 + (int) ?])", 1);
        test.run();
    }

    @Test
    public void insertNonPK()
    {
        Runnable test = () -> {
            assertRows(execute("SELECT * FROM %s"), row(0, list(1, 2)));
            execute("TRUNCATE %s");
            assertRows(execute("SELECT * FROM %s"));
        };

        createTable(KEYSPACE, "CREATE TABLE %s (pk int primary key, value vector<int, 2>)");

        execute("INSERT INTO %s (pk, value) VALUES (0, [1, 2])");
        test.run();

        execute("INSERT INTO %s (pk, value) VALUES (0, ?)", vector(1, 2));
        test.run();

        execute("INSERT INTO %s (pk, value) VALUES (0, [1, 1 + 1])");
        test.run();

        execute("INSERT INTO %s (pk, value) VALUES (0, [1, ?])", 2);
        test.run();

        execute("INSERT INTO %s (pk, value) VALUES (0, [1, (int) ?])", 2);
        test.run();

        execute("INSERT INTO %s (pk, value) VALUES (0, [1, 1 + (int) ?])", 1);
        test.run();
    }

    @Test
    public void invalidNumberOfDimensionsFixedWidth() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int primary key, value vector<int, 2>)");

        // fewer values than expected, with literals and bind markers
        assertInvalidThrowMessage("Invalid vector literal for value of type vector<int, 2>; expected 2 elements, but given 1",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, [1])");
        assertInvalidThrowMessage("Not enough bytes to read a vector<int, 2>",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ?)", vector(1));

        // more values than expected, with literals and bind markers
        assertInvalidThrowMessage("Invalid vector literal for value of type vector<int, 2>; expected 2 elements, but given 3",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, [1, 2, 3])");
        assertInvalidThrowMessage("Unexpected 4 extraneous bytes after vector<int, 2> value",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ?)", vector(1, 2, 3));
    }

    @Test
    public void invalidNumberOfDimensionsVariableWidth() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int primary key, value vector<text, 2>)");

        // fewer values than expected, with literals and bind markers
        assertInvalidThrowMessage("Invalid vector literal for value of type vector<text, 2>; expected 2 elements, but given 1",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ['a'])");
        assertInvalidThrowMessage("Not enough bytes to read a vector<text, 2>",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ?)", vector("a"));

        // more values than expected, with literals and bind markers
        assertInvalidThrowMessage("Invalid vector literal for value of type vector<text, 2>; expected 2 elements, but given 3",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ['a', 'b', 'c'])");
        assertInvalidThrowMessage("Unexpected 2 extraneous bytes after vector<text, 2> value",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ?)", vector("a", "b", "c"));
    }

    @Test
    public void sandwichBetweenUDTs()
    {
        schemaChange("CREATE TYPE cql_test_keyspace.b (y int);");
        schemaChange("CREATE TYPE cql_test_keyspace.a (z vector<frozen<b>, 2>);");

        // make sure types can be loaded back; see https://issues.apache.org/jira/browse/CASSANDRA-18964
        SchemaKeyspace.fetchNonSystemKeyspaces();

        createTable("CREATE TABLE %s (pk int primary key, value a)");

        execute("INSERT INTO %s (pk, value) VALUES (0, {z: [{y:1}, {y:2}]})");
        assertRows(execute("SELECT * FROM %s"),
                   row(0, userType("z", vector((Object)userType("y", 1), (Object)userType("y", 2)))));
    }

    @Test
    public void schemaTypes()
    {
        // column and field types are stored as in Apache Cassandra 5.0, which repeats frozen<> inside vectors
        String udt = createType("CREATE TYPE %s (a int)");
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, " +
                    "t vector<tuple<int, int>, 2>, " +
                    "l vector<frozen<list<frozen<set<int>>>>, 2>, " +
                    "m vector<frozen<map<frozen<" + udt + ">, frozen<list<int>>>>, 2>, " +
                    "v vector<vector<tuple<int, int>, 2>, 2>, " +
                    "c list<vector<tuple<int, frozen<" + udt + ">>, 2>>)");

        assertRows(execute("SELECT column_name, type FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?",
                           KEYSPACE, currentTable()),
                   row("c", "list<vector<frozen<tuple<int, frozen<" + udt + ">>>, 2>>"),
                   row("l", "vector<frozen<list<frozen<set<int>>>>, 2>"),
                   row("m", "vector<frozen<map<frozen<" + udt + ">, frozen<list<int>>>>, 2>"),
                   row("pk", "int"),
                   row("t", "vector<frozen<tuple<int, int>>, 2>"),
                   row("v", "vector<vector<frozen<tuple<int, int>>, 2>, 2>"));

        String withVector = createType("CREATE TYPE %s (v vector<tuple<int, int>, 2>)");
        assertRows(execute("SELECT field_types FROM system_schema.types WHERE keyspace_name = ? AND type_name = ?",
                           KEYSPACE, withVector),
                   row(list("vector<frozen<tuple<int, int>>, 2>")));

        execute("ALTER TABLE %s DROP m");
        assertRows(execute("SELECT type FROM system_schema.dropped_columns WHERE keyspace_name = ? AND table_name = ? AND column_name = 'm'",
                           KEYSPACE, currentTable()),
                   row("vector<frozen<map<frozen<tuple<int>>, frozen<list<int>>>>, 2>"));
    }

    @Test
    public void legacySchemaKeysOfFunctions() throws Throwable
    {
        // rows of functions and aggregates written by earlier versions are keyed without frozen<> inside vectors
        String type = "vector<frozen<tuple<int, int>>, 2>";
        String legacy = "vector<tuple<int, int>, 2>";
        String body = " (x vector<tuple<int, int>, 2>) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS ";
        String f = createFunction(KEYSPACE, legacy, "CREATE FUNCTION %s" + body + "'return 1;'");
        String tupleType = "frozen<tuple<int, vector<frozen<tuple<int, int>>, 2>>>";
        String tupleLegacy = "frozen<tuple<int, vector<tuple<int, int>, 2>>>";
        String state = createFunction(KEYSPACE, "int, tuple<int, vector<tuple<int, int>, 2>>",
                                      "CREATE FUNCTION %s (s int, x tuple<int, vector<tuple<int, int>, 2>>) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s;'");
        String a = createAggregate(KEYSPACE, "tuple<int, vector<tuple<int, int>, 2>>",
                                   "CREATE AGGREGATE %s (tuple<int, vector<tuple<int, int>, 2>>) SFUNC " + shortFunctionName(state) + " STYPE int INITCOND 0");

        rekeySchemaRow("functions", "function_name", f, type, legacy);
        schemaChange("CREATE OR REPLACE FUNCTION " + f + body + "'return 2;'");
        assertRows(execute("SELECT argument_types FROM system_schema.functions WHERE keyspace_name = ? AND function_name = ?",
                           KEYSPACE, shortFunctionName(f)),
                   row(list(type)));
        rekeySchemaRow("functions", "function_name", f, type, legacy);
        schemaChange("CREATE OR REPLACE FUNCTION " + f +
                     " (x 'ReversedType(VectorType(TupleType(Int32Type,Int32Type),2))') CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 3;'");
        assertRows(execute("SELECT argument_types FROM system_schema.functions WHERE keyspace_name = ? AND function_name = ?",
                           KEYSPACE, shortFunctionName(f)),
                   row(list(type)));
        rekeySchemaRow("functions", "function_name", f, type, legacy);
        schemaChange("DROP FUNCTION " + f);
        assertEmpty(execute("SELECT argument_types FROM system_schema.functions WHERE keyspace_name = ? AND function_name = ?",
                            KEYSPACE, shortFunctionName(f)));

        rekeySchemaRow("aggregates", "aggregate_name", a, tupleType, tupleLegacy);
        schemaChange("CREATE OR REPLACE AGGREGATE " + a + " (tuple<int, vector<tuple<int, int>, 2>>) SFUNC " + shortFunctionName(state) + " STYPE int INITCOND 1");
        assertRows(execute("SELECT argument_types FROM system_schema.aggregates WHERE keyspace_name = ? AND aggregate_name = ?",
                           KEYSPACE, shortFunctionName(a)),
                   row(list(tupleType)));
        rekeySchemaRow("aggregates", "aggregate_name", a, tupleType, tupleLegacy);
        schemaChange("DROP AGGREGATE " + a);
        assertEmpty(execute("SELECT argument_types FROM system_schema.aggregates WHERE keyspace_name = ? AND aggregate_name = ?",
                            KEYSPACE, shortFunctionName(a)));
    }

    /**
     * Moves the schema row of a function or aggregate taking a single argument from one argument type text to another.
     */
    private void rekeySchemaRow(String table, String nameColumn, String function, String from, String to) throws InterruptedException
    {
        String name = shortFunctionName(function);
        String select = format("SELECT JSON * FROM system_schema.%s WHERE keyspace_name = ? AND %s = ? AND argument_types = ?", table, nameColumn);
        String json = execute(select, KEYSPACE, name, list(from)).one().getString("[json]");
        // schema changes are timestamped in milliseconds; keep the moved row clear of the changes before and after it
        long timestamp = nextMillisecond();
        execute(format("DELETE FROM system_schema.%s USING TIMESTAMP ? WHERE keyspace_name = ? AND %s = ? AND argument_types = ?", table, nameColumn),
                timestamp, KEYSPACE, name, list(from));
        execute(format("INSERT INTO system_schema.%s JSON ? USING TIMESTAMP ?", table), json.replace(from, to), timestamp);
        nextMillisecond();
    }

    private static long nextMillisecond() throws InterruptedException
    {
        long start = FBUtilities.timestampMicros();
        while (FBUtilities.timestampMicros() == start)
            Thread.sleep(1);
        return FBUtilities.timestampMicros();
    }

    @Test
    public void userTypesInVectors() throws Throwable
    {
        String udt = createType("CREATE TYPE %s (a int)");
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<frozen<" + udt + ">, 2>, d vector<frozen<" + udt + ">, 2>, " +
                    "n frozen<list<vector<frozen<" + udt + ">, 2>>>)");

        assertInvalidThrowMessage("Cannot drop user type '" + KEYSPACE + '.' + udt + "' as it is still used by tables " + currentTable(),
                                  InvalidRequestException.class,
                                  "DROP TYPE " + KEYSPACE + '.' + udt);

        schemaChange("ALTER TYPE " + KEYSPACE + '.' + udt + " RENAME a TO b");
        execute("INSERT INTO %s (pk, v, d) VALUES (0, [{b: 1}, {b: 2}], [{b: 1}, {b: 2}])");
        assertRows(execute("SELECT v FROM %s WHERE pk = 0"), row(vector(userType("b", 1), userType("b", 2))));
        flush();
        schemaChange("ALTER TYPE " + KEYSPACE + '.' + udt + " ADD c text");
        execute("INSERT INTO %s (pk, v) VALUES (1, [{b: 3, c: 'x'}, {b: 4}])");
        assertRows(execute("SELECT v FROM %s WHERE pk = 0"), row(vector(userType("b", 1), userType("b", 2))));
        assertRows(execute("SELECT v FROM %s WHERE pk = 1"), row(vector(userType("b", 3, "c", "x"), userType("b", 4, "c", null))));

        // dropped column types are stored without user types, so that the schema loads after the type is dropped
        execute("ALTER TABLE %s DROP d");
        String dropped = execute("SELECT type FROM system_schema.dropped_columns WHERE keyspace_name = ? AND table_name = ? AND column_name = 'd'",
                                 KEYSPACE, currentTable()).one().getString("type");
        Assertions.assertThat(CQLTypeParser.parseDroppedType(KEYSPACE, dropped).asCQL3Type().toString()).isEqualTo("vector<tuple<int, text>, 2>");
        execute("ALTER TABLE %s DROP n");
        String nested = execute("SELECT type FROM system_schema.dropped_columns WHERE keyspace_name = ? AND table_name = ? AND column_name = 'n'",
                                KEYSPACE, currentTable()).one().getString("type");
        Assertions.assertThat(nested).doesNotContain(udt);
        CQLTypeParser.parseDroppedType(KEYSPACE, nested);

        // the dropped column can be added back with its type, and is read together with the sstable written before
        execute("ALTER TABLE %s ADD d vector<frozen<" + udt + ">, 2>");
        execute("INSERT INTO %s (pk, d) VALUES (0, [{b: 5, c: 'y'}, {b: 6}])");
        flush();
        compact();
        assertRows(execute("SELECT toJson(d) FROM %s WHERE pk = 0"), row("[{\"b\": 5, \"c\": \"y\"}, {\"b\": 6, \"c\": null}]"));
    }

    @Test
    public void invalidElementTypeFixedWidth() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int primary key, value vector<int, 2>)");

        // fixed-length bigint instead of int, with literals and bind markers
        assertInvalidThrowMessage("Invalid vector literal for value: value (bigint)1 is not of type int",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, [(bigint) 1, (bigint) 2])");
        assertInvalidThrowMessage("Unexpected 8 extraneous bytes after vector<int, 2> value",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ?)", vector(1L, Long.MAX_VALUE));

        // variable-length text instead of int, with literals and bind markers
        assertInvalidThrowMessage("Invalid vector literal for value: value 'a' is not of type int",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ['a', 'b'])");
        assertInvalidThrowMessage("Not enough bytes to read a vector<int, 2>",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ?)", vector("a", "b"));
    }

    @Test
    public void invalidElementTypeVariableWidth() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int primary key, value vector<text, 2>)");

        // fixed-length int instead of text, with literals and bind markers
        assertInvalidThrowMessage("Invalid vector literal for value: value 1 is not of type text",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, [1, 2])");
        assertInvalidThrowMessage("Unexpected 6 extraneous bytes after vector<text, 2> value",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ?)", vector(1, 2));

        // variable-length varint instead of text, with literals and bind markers
        assertInvalidThrowMessage("Invalid vector literal for value: value (varint)1 is not of type text",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, [(varint) 1, (varint) 2])");
        assertInvalidThrowMessage("String didn't validate.",
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (pk, value) VALUES (0, ?)",
                                  vector(BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE), BigInteger.ONE));
    }

    @Test
    public void boundUnsortedSetElement()
    {
        createTable(KEYSPACE, "CREATE TABLE %s (pk vector<frozen<set<int>>, 1> primary key)");

        // {2, 1, 2}, not sorted and with a duplicate
        ByteBuffer set = ListType.getInstance(Int32Type.instance, false).pack(Arrays.asList(bytes(2), bytes(1), bytes(2)));
        execute("INSERT INTO %s (pk) VALUES (?)", vector(set));
        assertRows(execute("SELECT * FROM %s WHERE pk = [{1, 2}]"), row(vector(set(1, 2))));
    }

    @Test
    public void update()
    {
        Runnable test = () -> {
            assertRows(execute("SELECT * FROM %s"), row(0, list(1, 2)));
            execute("TRUNCATE %s");
            assertRows(execute("SELECT * FROM %s"));
        };

        createTable(KEYSPACE, "CREATE TABLE %s (pk int primary key, value vector<int, 2>)");

        execute("UPDATE %s set VALUE = [1, 2] WHERE pk = 0");
        test.run();

        execute("UPDATE %s set VALUE = ? WHERE pk = 0", vector(1, 2));
        test.run();

        execute("UPDATE %s set VALUE = [1, 1 + 1] WHERE pk = 0");
        test.run();

        execute("UPDATE %s set VALUE = [1, ?] WHERE pk = 0", 2);
        test.run();

        execute("UPDATE %s set VALUE = [1, (int) ?] WHERE pk = 0", 2);
        test.run();

        execute("UPDATE %s set VALUE = [1, 1 + (int) ?] WHERE pk = 0", 1);
        test.run();
    }

    @Test
    public void nullValues()
    {
        assertAcceptsNullValues("int"); // fixed length
        assertAcceptsNullValues("float"); // fixed length with special/optimized treatment
        assertAcceptsNullValues("text"); // variable length
    }

    private void assertAcceptsNullValues(String type)
    {
        createTable(format("CREATE TABLE %%s (k int primary key, v vector<%s, 2>)", type));

        execute("INSERT INTO %s (k, v) VALUES (0, null)");
        assertRows(execute("SELECT * FROM %s"), row(0, null));

        execute("INSERT INTO %s (k, v) VALUES (0, ?)", (List<Integer>) null);
        assertRows(execute("SELECT * FROM %s"), row(0, null));
    }

    @Test
    public void emptyValues() throws Throwable
    {
        assertRejectsEmptyValues("int"); // fixed length
        assertRejectsEmptyValues("float"); // fixed length with special/optimized treatment
        assertRejectsEmptyValues("text"); // variable length
    }

    private void assertRejectsEmptyValues(String type) throws Throwable
    {
        createTable(format("CREATE TABLE %%s (k int primary key, v vector<%s, 2>)", type));

        assertInvalidThrowMessage(format("Invalid HEX constant (0x) for \"v\" of type vector<%s, 2>", type),
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (k, v) VALUES (0, 0x)");

        assertInvalidThrowMessage(format("Not enough bytes to read a vector<%s, 2>", type),
                                  InvalidRequestException.class,
                                  "INSERT INTO %s (k, v) VALUES (0, ?)",
                                  ByteBufferUtil.EMPTY_BYTE_BUFFER);
    }

    @Test
    public void functions()
    {
        VectorType<Integer> type = VectorType.getInstance(Int32Type.instance, 2);
        Vector<Integer> vector = vector(1, 2);

        NativeFunctions.instance.add(new NativeScalarFunction("f", type, type)
        {
            @Override
            public ByteBuffer execute(Arguments arguments) throws InvalidRequestException
            {
                return arguments.get(0);
            }

            @Override
            public Arguments newArguments(FunctionContext context)
            {
                return FunctionArguments.newNoopInstance(context, 1);
            }
        });

        createTable(KEYSPACE, "CREATE TABLE %s (pk int primary key, value vector<int, 2>)");
        execute("INSERT INTO %s (pk, value) VALUES (0, ?)", vector);

        assertRows(execute("SELECT f(value) FROM %s WHERE pk=0"), row(vector));
        assertRows(execute("SELECT f([1, 2]) FROM %s WHERE pk=0"), row(vector));
    }

    @Test
    public void specializedFunctions()
    {
        VectorType<Float> type = VectorType.getInstance(FloatType.instance, 2);
        Vector<Float> vector = vector(1.0f, 2.0f);

        NativeFunctions.instance.add(new NativeScalarFunction("f", type, type, type)
        {
            @Override
            public ByteBuffer execute(Arguments arguments) throws InvalidRequestException
            {
                float[] left = arguments.get(0);
                float[] right = arguments.get(1);
                int size = Math.min(left.length, right.length);
                float[] sum = new float[size];
                for (int i = 0; i < size; i++)
                    sum[i] = left[i] + right[i];
                return type.decomposeAsFloat(sum);
            }

            @Override
            public Arguments newArguments(FunctionContext context)
            {
                return new FunctionArguments(context,
                                             (v, b) -> type.composeAsFloat(b),
                                             (v, b) -> type.composeAsFloat(b));
            }
        });

        createTable(KEYSPACE, "CREATE TABLE %s (pk int primary key, value vector<float, 2>)");
        execute("INSERT INTO %s (pk, value) VALUES (0, ?)", vector);
        execute("INSERT INTO %s (pk, value) VALUES (1, ?)", vector);

        Object[][] expected = { row(vector(2f, 4f)), row(vector(2f, 4f)) };
        assertRows(execute("SELECT f(value, [1.0, 2.0]) FROM %s"), expected);
        assertRows(execute("SELECT f([1.0, 2.0], value) FROM %s"), expected);
    }

    @Test
    public void token()
    {
        createTable(KEYSPACE, "CREATE TABLE %s (pk vector<int, 2> primary key)");
        execute("INSERT INTO %s (pk) VALUES (?)", vector(1, 2));
        long tokenColumn = execute("SELECT token(pk) as t FROM %s").one().getLong("t");
        long tokenTerminal = execute("SELECT token([1, 2]) as t FROM %s").one().getLong("t");
        Assert.assertEquals(tokenColumn, tokenTerminal);
    }

    @Test
    public void udf() throws Throwable
    {
        createTable(KEYSPACE, "CREATE TABLE %s (pk int primary key, value vector<int, 2>)");
        Vector<Integer> vector = vector(1, 2);
        execute("INSERT INTO %s (pk, value) VALUES (0, ?)", vector);

        // identity function
        String f = createFunction(KEYSPACE,
                                  "",
                                  "CREATE FUNCTION %s (x vector<int, 2>) " +
                                  "CALLED ON NULL INPUT " +
                                  "RETURNS vector<int, 2> " +
                                  "LANGUAGE java " +
                                  "AS 'return x;'");
        assertRows(execute(format("SELECT %s(value) FROM %%s", f)), row(vector));
        assertRows(execute(format("SELECT %s([2, 3]) FROM %%s", f)), row(vector(2, 3)));
        assertRows(execute(format("SELECT %s(null) FROM %%s", f)), row((Vector<Integer>) null));

        // identitiy function with nested type
        f = createFunction(KEYSPACE,
                           "",
                           "CREATE FUNCTION %s (x list<vector<int, 2>>) " +
                           "CALLED ON NULL INPUT " +
                           "RETURNS list<vector<int, 2>> " +
                           "LANGUAGE java " +
                           "AS 'return x;'");
        assertRows(execute(format("SELECT %s([value]) FROM %%s", f)), row(list(vector)));
        assertRows(execute(format("SELECT %s([[2, 3]]) FROM %%s", f)), row(list(vector(2, 3))));
        assertRows(execute(format("SELECT %s(null) FROM %%s", f)), row((Vector<Integer>) null));

        // identitiy function with elements of variable length
        f = createFunction(KEYSPACE,
                           "",
                           "CREATE FUNCTION %s (x vector<text, 2>) " +
                           "CALLED ON NULL INPUT " +
                           "RETURNS vector<text, 2> " +
                           "LANGUAGE java " +
                           "AS 'return x;'");
        assertRows(execute(format("SELECT %s(['abc', 'defghij']) FROM %%s", f)), row(vector("abc", "defghij")));
        assertRows(execute(format("SELECT %s(null) FROM %%s", f)), row((Vector<Integer>) null));

        // function accessing vector argument elements
        f = createFunction(KEYSPACE,
                           "",
                           "CREATE FUNCTION %s (x vector<int, 2>, i int) " +
                           "CALLED ON NULL INPUT " +
                           "RETURNS int " +
                           "LANGUAGE java " +
                           "AS 'return x == null ? null : x.get(i);'");
        assertRows(execute(format("SELECT %s(value, 0), %<s(value, 1) FROM %%s", f)), row(1, 2));
        assertRows(execute(format("SELECT %s([2, 3], 0), %<s([2, 3], 1) FROM %%s", f)), row(2, 3));
        assertRows(execute(format("SELECT %s(null, 0) FROM %%s", f)), row((Integer) null));

        // function accessing vector argument dimensions
        f = createFunction(KEYSPACE,
                           "",
                           "CREATE FUNCTION %s (x vector<int, 2>) " +
                           "CALLED ON NULL INPUT " +
                           "RETURNS int " +
                           "LANGUAGE java " +
                           "AS 'return x == null ? 0 : x.size();'");
        assertRows(execute(format("SELECT %s(value) FROM %%s", f)), row(2));
        assertRows(execute(format("SELECT %s([2, 3]) FROM %%s", f)), row(2));
        assertRows(execute(format("SELECT %s(null) FROM %%s", f)), row(0));

        // build vector with elements of fixed length
        f = createFunction(KEYSPACE,
                           "",
                           "CREATE FUNCTION %s () " +
                           "CALLED ON NULL INPUT " +
                           "RETURNS vector<double, 3> " +
                           "LANGUAGE java " +
                           "AS 'return Arrays.asList(1.3, 2.2, 3.1);'");
        assertRows(execute(format("SELECT %s() FROM %%s", f)), row(vector(1.3, 2.2, 3.1)));

        // build vector with elements of variable length
        f = createFunction(KEYSPACE,
                           "",
                           "CREATE FUNCTION %s () " +
                           "CALLED ON NULL INPUT " +
                           "RETURNS vector<text, 3> " +
                           "LANGUAGE java " +
                           "AS 'return Arrays.asList(\"a\", \"bc\", \"def\");'");
        assertRows(execute(format("SELECT %s() FROM %%s", f)), row(vector("a", "bc", "def")));

        // concat vectors, just to put it all together
        f = createFunction(KEYSPACE,
                           "",
                           "CREATE FUNCTION %s (x vector<int, 2>, y vector<int, 2>) " +
                           "CALLED ON NULL INPUT " +
                           "RETURNS vector<int, 4> " +
                           "LANGUAGE java " +
                           "AS '" +
                           "if (x == null || y == null) return null;" +
                           "List<Integer> l = new ArrayList<Integer>(x); " +
                           "l.addAll(y); " +
                           "return l;'");
        assertRows(execute(format("SELECT %s(value, [3, 4]) FROM %%s", f)), row(vector(1, 2, 3, 4)));
        assertRows(execute(format("SELECT %s([2, 3], value) FROM %%s", f)), row(vector(2, 3, 1, 2)));
        assertRows(execute(format("SELECT %s(null, null) FROM %%s", f)), row((Vector<Integer>) null));

        // Test wrong arguments on function call
        assertInvalidThrowMessage("cannot be passed as argument 0 of function " + f,
                                  InvalidRequestException.class,
                                  format("SELECT %s((int) 0, [3, 4]) FROM %%s", f));
        assertInvalidThrowMessage("cannot be passed as argument 1 of function " + f,
                                  InvalidRequestException.class,
                                  format("SELECT %s([1, 2], (int) 0) FROM %%s", f));
        assertInvalidThrowMessage("Invalid number of arguments in call to function " + f,
                                  InvalidRequestException.class,
                                  format("SELECT %s([1, 2]) FROM %%s", f));
        assertInvalidThrowMessage("Invalid number of arguments in call to function " + f,
                                  InvalidRequestException.class,
                                  format("SELECT %s([1, 2], [3, 4], [5, 6]) FROM %%s", f));
        assertInvalidThrowMessage("Unable to create a vector selector of type vector<int, 2> from 3 elements",
                                  InvalidRequestException.class,
                                  format("SELECT %s([1, 2, 3], [4, 5, 6]) FROM %%s", f));

        // Test wrong types on function creation
        assertInvalidThrowMessage("vectors may only have positive dimensions; given 0",
                                  InvalidRequestException.class,
                                  "CREATE FUNCTION %s (x vector<int, 0>) " +
                                  "CALLED ON NULL INPUT " +
                                  "RETURNS vector<int, 2> " +
                                  "LANGUAGE java " +
                                  "AS 'return x;'");
        assertInvalidThrowMessage("vectors may only have positive dimensions; given 0",
                                  InvalidRequestException.class,
                                  "CREATE FUNCTION %s (x vector<int, 2>) " +
                                  "CALLED ON NULL INPUT " +
                                  "RETURNS vector<int, 0> " +
                                  "LANGUAGE java " +
                                  "AS 'return x;'");

        // function reading and writing a udt vector field
        String udt = createType("CREATE TYPE %s (v vector<int,2>)");
        alterTable("ALTER TABLE %s ADD udt " + udt);
        execute("INSERT INTO %s (pk, udt) VALUES (0, ?)", userType("v", vector));
        f = createFunction(KEYSPACE,
                           "",
                           "CREATE FUNCTION %s (udt " + udt + ") " +
                           "CALLED ON NULL INPUT " +
                           "RETURNS " + udt + ' ' +
                           "LANGUAGE java " +
                           "AS '" +
                           "if (udt == null) return null;" +
                           "List<Integer> v = new ArrayList<Integer>(udt.getVector(\"v\", Integer.class));" +
                           "v.set(0, 7);" +
                           "return udt.setVector(\"v\", v);'");
        assertRows(execute(format("SELECT %s(udt) FROM %%s", f)), row(userType("v", vector(7, 2))));
        assertRows(execute(format("SELECT %s({v: [10, 20]}) FROM %%s", f)), row(userType("v", vector(7, 20))));
        assertRows(execute(format("SELECT %s(null) FROM %%s", f)), row((Object) null));

        // make sure the function referencing the UDT is dropped before dropping the UDT at cleanup
        execute("DROP FUNCTION " + f);
    }
}
