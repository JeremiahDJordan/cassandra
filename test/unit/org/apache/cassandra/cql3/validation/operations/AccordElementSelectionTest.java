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

import com.datastax.driver.core.BoundStatement;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Elements of collections in transactions on tables with {@code transactional_mode = 'full'}.
 */
public class AccordElementSelectionTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Test
    public void testInvalidIndexOrKey()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, l list<int>, fl frozen<list<int>>, m map<tinyint, int>, fm frozen<map<tinyint, int>>, t map<int, int>, s set<int>) WITH transactional_mode = 'full'");
        exec(new SimpleStatement(formatQuery("INSERT INTO %s (k, v, l, fl, m, fm, t, s) VALUES (0, 0, [1, 2], [1, 2], {1 : 1}, {1 : 1}, {1 : 1}, {1})")));

        String isNull = transaction("LET x = (SELECT * FROM %%1$s WHERE k = 0); IF x.%s[?] IS NULL THEN UPDATE %%1$s SET v = 1 WHERE k = 0; END IF");
        String equal = transaction("LET x = (SELECT * FROM %%1$s WHERE k = 0); IF x.%s[?] = 1 THEN UPDATE %%1$s SET v = 1 WHERE k = 0; END IF");
        String conditionalUpdate = "UPDATE %%1$s SET v = 1 WHERE k = 0 IF %s[?] = 1";
        for (String condition : new String[]{ isNull, equal, conditionalUpdate })
        {
            for (String list : new String[]{ "l", "fl" })
                assertInvalidIndexOrKey(String.format(condition, list), "null", "unset", "empty");
            for (String map : new String[]{ "m", "fm", "t" })
                assertInvalidIndexOrKey(String.format(condition, map), "null", "unset");
        }
        assertInvalidIndexOrKey(String.format(isNull, "s"), "null", "unset");

        assertInvalidIndexOrKey(transaction("UPDATE %1$s SET l[?] = 3 WHERE k = 0;"), "null", "unset", "empty");
        assertInvalidIndexOrKey(transaction("DELETE l[?] FROM %1$s WHERE k = 0;"), "null", "unset", "empty");

        String nullKey = "Invalid null value for element selection";
        assertInvalid(nullKey, new SimpleStatement(formatQuery(transaction("LET x = (SELECT * FROM %1$s WHERE k = 0); UPDATE %1$s SET m[null] = x.v WHERE k = 0;"))));
        // the reference that is returned
        assertInvalid(nullKey, new SimpleStatement(formatQuery(transaction("LET x = (SELECT * FROM %1$s WHERE k = 0); SELECT x.l[null]; UPDATE %1$s SET v = 1 WHERE k = 0;"))));

        String negative = "Invalid negative list index -1";
        assertInvalid(negative, new SimpleStatement(formatQuery(transaction("LET x = (SELECT * FROM %1$s WHERE k = 0); SELECT x.l[-1];"))));
        assertInvalid(negative, sessionNet().prepare(formatQuery(String.format(isNull, "fl"))).bind(-1));

        // an empty key of a type with an empty value
        BoundStatement bound = sessionNet().prepare(formatQuery("UPDATE %s SET v = 1 WHERE k = 0 IF t[?] = 1")).bind();
        bound.setBytesUnsafe(0, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        assertRowsNet(exec(bound), row(false, map(1, 1)));

        // no transaction was executed, or blocks the key
        assertRowsNet(exec(new SimpleStatement(formatQuery("SELECT v, l FROM %s WHERE k = 0"))), row(0, list(1, 2)));
    }

    @Test
    public void testValueOfMissingElement()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, l list<int>, fl frozen<list<int>>) WITH transactional_mode = 'full'");
        exec(new SimpleStatement(formatQuery("INSERT INTO %s (k, v, l, fl) VALUES (0, 0, [1, 2], [1, 2])")));

        for (String list : new String[]{ "l", "fl" })
        {
            assertRowsNet(exec(new SimpleStatement(formatQuery(transaction("LET x = (SELECT * FROM %1$s WHERE k = 0); SELECT x." + list + "[9];")))), row((Object) null));
            exec(new SimpleStatement(formatQuery("UPDATE %s SET v = 1 WHERE k = 0")));
            exec(new SimpleStatement(formatQuery(transaction("LET x = (SELECT * FROM %1$s WHERE k = 0); UPDATE %1$s SET v = x." + list + "[9] WHERE k = 0;"))));
            assertRowsNet(exec(new SimpleStatement(formatQuery("SELECT v FROM %s WHERE k = 0"))), row((Object) null));
        }
    }

    @Test
    public void testPreparedStatementsWithIndexOrKey()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, l list<int>, m map<int, int>) WITH transactional_mode = 'full'");
        exec(new SimpleStatement(formatQuery("INSERT INTO %s (k, v, l, m) VALUES (0, 9, [1, 2], {1 : 10})")));
        String let = "LET x = (SELECT * FROM %1$s WHERE k = 0); ";

        assertRowsNet(execPrepared(let + "SELECT x.l[?], x.m[?];", 1, 1), row(2, 10));

        execPrepared(let + "UPDATE %1$s SET l[?] = x.v, m[?] = x.v WHERE k = ?;", 0, 5, 0);
        assertRowsNet(exec(new SimpleStatement(formatQuery("SELECT l, m FROM %s"))), row(list(9, 2), map(1, 10, 5, 9)));

        execPrepared(let + "UPDATE %1$s SET v = x.m[?] WHERE k = ?;", 1, 0);
        assertRowsNet(exec(new SimpleStatement(formatQuery("SELECT v FROM %s"))), row(10));

        execPrepared(let + "UPDATE %1$s SET v = x.l[?] WHERE k = ?;", 1, 0);
        assertRowsNet(exec(new SimpleStatement(formatQuery("SELECT v FROM %s"))), row(2));

        assertInvalidIndexOrKey(transaction(let + "UPDATE %1$s SET m[?] = x.v WHERE k = 0;"), "null", "unset");
    }

    @Test
    public void testEmptyElement() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a text)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, l list<text>, fl frozen<list<text>>, m map<int, text>, fm frozen<map<int, text>>, u " + type + ", fu frozen<" + type + ">) WITH transactional_mode = 'full'");
        exec(new SimpleStatement(formatQuery("INSERT INTO %s (k, l, fl, m, fm, u, fu) VALUES (0, [''], [''], {1 : ''}, {1 : ''}, {a : ''}, {a : ''})")));

        int v = 0;
        for (String element : new String[]{ "l[0]", "fl[0]", "m[1]", "fm[1]", "u.a", "fu.a" })
        {
            for (String condition : new String[]{ " IS NOT NULL", " = ''" })
            {
                exec(new SimpleStatement(formatQuery(transaction("LET x = (SELECT * FROM %1$s WHERE k = 0); IF x." + element + condition + " THEN UPDATE %1$s SET v = " + ++v + " WHERE k = 0; END IF"))));
                assertRowsNet(exec(new SimpleStatement(formatQuery("SELECT v FROM %s WHERE k = 0"))), row(v));
            }
        }
    }

    @Test
    public void testInvalidReferences() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int)");
        createTable("CREATE TABLE %s (k int, c frozen<list<int>>, d frozen<list<int>>, v int, l list<int>, u frozen<" + type + ">, PRIMARY KEY (k, c, d)) WITH CLUSTERING ORDER BY (c ASC, d DESC) AND transactional_mode = 'full'");

        for (String reference : new String[]{ "x.c[0]", "x.d[0]", "x.d[?]", "x.k[0]" })
            assertInvalidReference("cannot be selected in a transaction", reference);
        for (String reference : new String[]{ "x.v[0]", "x.v[?]", "x.u[0]" })
            assertInvalidReference("is not a collection", reference);
        for (String reference : new String[]{ "x.v.a", "x.l.a" })
            assertInvalidReference("is not a user type", reference);
        assertInvalidReference("has no field b", "x.u.b");
    }

    private void assertInvalidReference(String message, String reference)
    {
        for (String statement : new String[]{ "SELECT %s;",
                                              "IF %s IS NULL THEN DELETE FROM %%1$s WHERE k = 0; END IF",
                                              "IF %s = 1 THEN DELETE FROM %%1$s WHERE k = 0; END IF",
                                              "UPDATE %%1$s SET v = %s WHERE k = 0 AND c = [1] AND d = [1];" })
            assertInvalidPreparation(message, String.format(statement, reference));
    }

    @Test
    public void testReferencesOfCompatibleTypes() throws Throwable
    {
        String type = createType("CREATE TYPE %s (a int)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, a ascii, tu timeuuid, l list<int>, b blob, t text, vi varint, i uuid, fl frozen<list<int>>, ml map<int, blob>, u frozen<" + type + ">, u2 frozen<" + type + ">, tp frozen<tuple<int, int>>, tp2 frozen<tuple<int, int>>) WITH transactional_mode = 'full'");
        exec(new SimpleStatement(formatQuery("INSERT INTO %s (k, v, fl, u, tp) VALUES (0, 1, [1, 2], {a : 3}, (4, 5))")));

        for (String assignment : new String[]{ "b = x.v", "t = x.a", "vi = x.v", "i = x.tu", "fl = x.l", "ml[0] = x.v", "b = x.l[0]" })
            assertInvalidPreparation("Invalid reference type", "UPDATE %1$s SET " + assignment + " WHERE k = 0;");

        // a frozen collection can be written to one that isn't frozen
        execPrepared("LET x = (SELECT * FROM %1$s WHERE k = 0); UPDATE %1$s SET l = x.fl WHERE k = 0;");
        assertRowsNet(exec(new SimpleStatement(formatQuery("SELECT v, l FROM %s WHERE k = 0"))), row(1, list(1, 2)));

        execPrepared("LET x = (SELECT * FROM %1$s WHERE k = 0); UPDATE %1$s SET u2 = x.u, tp2 = x.tp WHERE k = 0;");
        assertRowsNet(exec(new SimpleStatement(formatQuery("SELECT to_json(u2), to_json(tp2) FROM %s WHERE k = 0"))), row("{\"a\": 3}", "[4, 5]"));
    }

    private void assertInvalidPreparation(String message, String statement)
    {
        String query = formatQuery(transaction("LET x = (SELECT * FROM %1$s WHERE k = 0 LIMIT 1); " + statement));
        assertThatThrownBy(() -> sessionNet().prepare(query)).as(statement).isInstanceOf(InvalidQueryException.class).hasMessageContaining(message);
    }

    private ResultSet execPrepared(String statement, Object... values)
    {
        return exec(sessionNet().prepare(formatQuery(transaction(statement))).bind(values));
    }

    private void assertInvalidIndexOrKey(String statement, String... values)
    {
        for (String value : values)
        {
            BoundStatement bound = sessionNet().prepare(formatQuery(statement)).bind();
            if (value.equals("null"))
                bound.setToNull(0);
            else if (value.equals("empty"))
                bound.setBytesUnsafe(0, ByteBufferUtil.EMPTY_BYTE_BUFFER);
            assertInvalid("Invalid " + value + " value for ", bound);
        }
    }

    private void assertInvalid(String message, Statement statement)
    {
        assertThatThrownBy(() -> exec(statement)).as(message).isInstanceOf(InvalidQueryException.class).hasMessageContaining(message);
    }

    private static String transaction(String statements)
    {
        return "BEGIN TRANSACTION " + statements + " COMMIT TRANSACTION";
    }

    private ResultSet exec(Statement statement)
    {
        statement.setConsistencyLevel(ConsistencyLevel.QUORUM);
        statement.setSerialConsistencyLevel(ConsistencyLevel.SERIAL);
        return sessionNet().execute(statement);
    }
}
