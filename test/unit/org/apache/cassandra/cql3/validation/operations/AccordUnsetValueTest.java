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

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unset values in updates of tables with {@code transactional_mode = 'full'}.
 */
public class AccordUnsetValueTest extends CQLTester
{
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Test
    public void testUnsetValueLeavesColumn()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, b tinyint, t text, l list<int>, s set<int>, m map<int, int>) WITH transactional_mode = 'full'");
        exec(new SimpleStatement(formatQuery("INSERT INTO %s (k, v, b, t, l, s, m) VALUES (0, 1, 1, 'a', [1, 2], {1}, {1 : 1})")));

        for (String assignment : new String[]{ "v = v + ?", "b = b + ?", "b = b - ?", "t = t + ?", "l = ?", "l[0] = ?", "l = l + ?", "l = ? + l", "l = l - ?", "s = ?", "s = s + ?", "m[1] = ?" })
        {
            assertUnchanged("UPDATE %s SET " + assignment + " WHERE k = 0 IF EXISTS");
            assertUnchanged("BEGIN TRANSACTION UPDATE %s SET " + assignment + " WHERE k = 0; COMMIT TRANSACTION");
        }
        assertUnchanged("BEGIN TRANSACTION INSERT INTO %s (k, l) VALUES (0, ?); COMMIT TRANSACTION");
        assertUnchanged("BEGIN TRANSACTION LET x = (SELECT * FROM %1$s WHERE k = 0); UPDATE %1$s SET v = x.v, l[0] = ? WHERE k = 0; COMMIT TRANSACTION");
    }

    @Test
    public void testUnsetValueInCondition()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, t text, l list<text>) WITH transactional_mode = 'full'");
        exec(new SimpleStatement(formatQuery("INSERT INTO %s (k, v, t, l) VALUES (0, 0, '', [''])")));

        for (String reference : new String[]{ "x.t", "x.l[0]" })
        {
            Statement statement = sessionNet().prepare(formatQuery("BEGIN TRANSACTION LET x = (SELECT * FROM %1$s WHERE k = 0); IF " + reference + " = ? THEN UPDATE %1$s SET v = 1 WHERE k = 0; END IF COMMIT TRANSACTION")).bind();
            assertThatThrownBy(() -> exec(statement)).as(reference).isInstanceOf(InvalidQueryException.class).hasMessageContaining("Invalid 'unset' value in condition");
        }
    }

    private void assertUnchanged(String statement)
    {
        exec(sessionNet().prepare(formatQuery(statement)).bind());
        assertRowsNet(exec(new SimpleStatement(formatQuery("SELECT v, b, t, l, s, m FROM %s WHERE k = 0"))),
                      row(1, (byte) 1, "a", list(1, 2), set(1), map(1, 1)));
    }

    private ResultSet exec(Statement statement)
    {
        statement.setConsistencyLevel(ConsistencyLevel.QUORUM);
        statement.setSerialConsistencyLevel(ConsistencyLevel.SERIAL);
        return sessionNet().execute(statement);
    }
}
