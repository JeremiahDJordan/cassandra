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

package org.apache.cassandra.cql3;

import java.util.Arrays;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import com.google.common.collect.ImmutableMap;

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.CBUtil;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.apache.cassandra.utils.ByteBufferUtil.bytes;

/**
 * Values that a client sends with their names, in another order than the markers of the statement
 */
public class NamedValuesTest extends CQLTester
{
    @Test
    public void testPrimaryKeyAndColumns()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, w int, PRIMARY KEY (k, c))");
        executeNamed("INSERT INTO %s (k, c, v, w) VALUES (:k, :c, :v, :w)", ImmutableMap.of("w", 4, "v", 3, "c", 2, "k", 1));
        assertRowsNet(executeNet("SELECT k, c, v, w FROM %s"), row(1, 2, 3, 4));

        assertRowsNet(executeNamed("SELECT v FROM %s WHERE k = :k AND c = :c", ImmutableMap.of("c", 2, "k", 1)), row(3));
        assertRowsNet(executeNamed("SELECT v FROM %s WHERE k = :k AND c > :low AND c < :high", ImmutableMap.of("high", 3, "low", 1, "k", 1)), row(3));

        executeNamed("UPDATE %s SET v = :v, w = :w WHERE k = :k AND c = :c", ImmutableMap.of("c", 2, "k", 1, "w", 6, "v", 5));
        assertRowsNet(executeNet("SELECT k, c, v, w FROM %s"), row(1, 2, 5, 6));

        executeNamed("DELETE FROM %s WHERE k = :k AND c = :c", ImmutableMap.of("c", 2, "k", 1));
        assertRowsNet(executeNet("SELECT k, c, v, w FROM %s"));
    }

    @Test
    public void testCollections()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a list<int>, b list<int>, m map<int, int>)");
        executeNamed("UPDATE %s SET a = :a, b = :b, m[:key] = :value WHERE k = :k",
                     ImmutableMap.of("k", 0, "value", 4, "key", 3, "b", Arrays.asList(2), "a", Arrays.asList(1)));
        assertRowsNet(executeNet("SELECT k, a, b, m FROM %s"), row(0, Arrays.asList(1), Arrays.asList(2), ImmutableMap.of(3, 4)));

        executeNamed("UPDATE %s SET a = a + :a, b = b + :b, m[:key] = :value WHERE k = :k IF EXISTS",
                     ImmutableMap.of("k", 0, "value", 5, "key", 3, "b", Arrays.asList(20), "a", Arrays.asList(10)));
        assertRowsNet(executeNet("SELECT k, a, b, m FROM %s"), row(0, Arrays.asList(1, 10), Arrays.asList(2, 20), ImmutableMap.of(3, 5)));
    }

    @Test
    public void testConditions()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        executeNet("INSERT INTO %s (k, v, w) VALUES (0, 1, 2)");
        executeNamed("UPDATE %s SET v = :new WHERE k = :k IF v = :v AND w = :w", ImmutableMap.of("w", 2, "v", 1, "k", 0, "new", 3));
        assertRowsNet(executeNet("SELECT k, v, w FROM %s"), row(0, 3, 2));
    }

    @Test
    public void testNameUsedTwice()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, w int, PRIMARY KEY (k, c))");
        executeNamed("INSERT INTO %s (k, c, v, w) VALUES (:k, :c, :v, :v)", ImmutableMap.of("v", 3, "c", 2, "k", 1));
        assertRowsNet(executeNet("SELECT k, c, v, w FROM %s"), row(1, 2, 3, 3));
    }

    // the driver sends the values of prepared statements by position
    @Test
    public void testPreparedStatement()
    {
        createTable("CREATE TABLE %s (k int, c int, v int, w int, x int, PRIMARY KEY (k, c))");
        String update = "UPDATE %s SET v = :v, w = :v, x = :x WHERE k = :k AND c = :c";
        executePrepared(update, ImmutableMap.of("k", 1, "c", 2, "v", 3, "x", 4));
        assertRowsNet(executeNet("SELECT k, c, v, w, x FROM %s"), row(1, 2, 3, 3, 4));

        Assertions.assertThatThrownBy(() -> executePrepared(update, ImmutableMap.of("k", 1, "c", 2, "unknown", 3, "x", 4)))
                  .isInstanceOf(InvalidRequestException.class);
    }

    private void executePrepared(String query, ImmutableMap<String, Integer> values)
    {
        ClientState state = ClientState.forInternalCalls();
        QueryHandler.Prepared prepared = QueryProcessor.instance.getPrepared(QueryProcessor.instance.prepare(formatQuery(query), state).statementId);
        QueryOptions options = optionsWithNames(values);
        options.prepare(prepared.statement.getBindVariables());
        QueryProcessor.instance.processPrepared(prepared.statement, new QueryState(state), options, Dispatcher.RequestTime.forImmediateExecution());
    }

    private static QueryOptions optionsWithNames(ImmutableMap<String, Integer> values)
    {
        ByteBuf body = Unpooled.buffer();
        CBUtil.writeConsistencyLevel(ConsistencyLevel.ONE, body);
        // values, with names
        body.writeByte(0x01 | 0x40);
        body.writeShort(values.size());
        values.forEach((name, value) -> {
            CBUtil.writeAsciiString(name, body);
            CBUtil.writeValue(bytes(value), body);
        });
        return QueryOptions.codec.decode(body, ProtocolVersion.V4);
    }

    private ResultSet executeNamed(String query, ImmutableMap<String, Object> values)
    {
        return sessionNet().execute(new SimpleStatement(formatQuery(query), values));
    }
}
