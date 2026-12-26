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

package org.apache.cassandra.db.virtual;

import java.time.Instant;
import java.util.Date;
import java.util.List;

import com.datastax.driver.core.Row;

import org.junit.Test;

import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.FBUtilities;

import ch.qos.logback.classic.spi.LoggingEvent;

import static org.apache.cassandra.config.CassandraRelevantProperties.LOGS_VIRTUAL_TABLE_MAX_ROWS;
import static org.apache.cassandra.db.virtual.LogMessagesTable.LOGS_VIRTUAL_TABLE_DEFAULT_ROWS;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class LogMessagesTableTest extends AbstractLoggerVirtualTableTest<LoggingEvent>
{
    @Test
    public void testMultipleLogsInSameMillisecond()
    {
        registerTable();
        List<LoggingEvent> loggingEvents = getLoggingEvents(10, Instant.now(), 5);
        loggingEvents.forEach(table::add);

        // 2 partitions, 5 rows in each
        assertEquals(2, numberOfPartitions());
    }

    @Test
    public void testLimitedCapacity()
    {
        registerTable(100);

        int numberOfRows = 1000;
        List<LoggingEvent> loggingEvents = getLoggingEvents(numberOfRows);
        loggingEvents.forEach(table::add);

        // even we inserted 1000 rows, only 100 are present as its capacity is bounded
        assertEquals(100, numberOfPartitions());

        // the first record in the table will be the last one which we inserted
        LoggingEvent firstEvent = loggingEvents.get(999);
        assertRowsNet(executeNet(query("select timestamp from %s limit 1")),
                      new Object[]{ new Date(firstEvent.getTimeStamp()) });

        // the last record in the table will be 900th we inserted
        List<Row> all = executeNet(query("select timestamp from %s")).all();
        assertEquals(100, all.size());
        Row row = all.get(all.size() - 1);
        Date timestamp = row.getTimestamp(0);
        assertEquals(loggingEvents.get(900).getTimeStamp(), timestamp.getTime());
    }

    @Test
    public void testTokenRestrictions()
    {
        registerTable();
        List<LoggingEvent> loggingEvents = getLoggingEvents(10);
        loggingEvents.forEach(table::add);
        long third = loggingEvents.get(2).getTimeStamp();
        long fifth = loggingEvents.get(4).getTimeStamp();
        long eighth = loggingEvents.get(7).getTimeStamp();

        // the latest messages come first in both directions
        for (int pageSize : new int[]{ 2, 100 })
        {
            assertTimestamps(pageSize, "token(timestamp) > token(" + fifth + ')', loggingEvents, 9, 8, 7, 6, 5);
            assertTimestamps(pageSize, "token(timestamp) <= token(" + fifth + ')', loggingEvents, 4, 3, 2, 1, 0);
            assertTimestamps(pageSize, "token(timestamp) >= token(" + third + ") and token(timestamp) < token(" + eighth + ')', loggingEvents, 6, 5, 4, 3, 2);
            assertTimestamps(pageSize, "token(timestamp) > token(" + eighth + ") and token(timestamp) < token(" + third + ')', loggingEvents);
            assertTimestamps(pageSize, "timestamp in (" + third + ", " + eighth + ") and token(timestamp) > token(" + fifth + ')', loggingEvents, 7);
        }
    }

    @Test
    public void testTokenRestrictionInQueryText()
    {
        registerTable();

        assertQueryText("token(timestamp) > token(1)", "token(timestamp) > ");
        assertQueryText("token(timestamp) >= token(1)", "token(timestamp) >= ");
        assertQueryText("token(timestamp) < token(1)", "token(timestamp) < ");
        assertQueryText("token(timestamp) <= token(1)", "token(timestamp) <= ");
    }

    private void assertTimestamps(int pageSize, String restrictions, List<LoggingEvent> loggingEvents, int... indexes)
    {
        Object[][] rows = new Object[indexes.length][];
        for (int i = 0; i < indexes.length; i++)
            rows[i] = row(new Date(loggingEvents.get(indexes[i]).getTimeStamp()));
        assertRowsNet(executeNetWithPaging(query("select timestamp from %s where " + restrictions), pageSize), rows);
    }

    private void assertQueryText(String restriction, String expected)
    {
        SelectStatement statement = (SelectStatement) QueryProcessor.getStatement(query("select timestamp from %s where " + restriction),
                                                                                  ClientState.forInternalCalls());
        String cql = ((ReadCommand) statement.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds())).toUnredactedCQLString();
        assertTrue(cql, cql.contains(expected));
    }

    @Test
    public void testResolvingBufferSize()
    {
        LOGS_VIRTUAL_TABLE_MAX_ROWS.setInt(-1);
        assertEquals(LOGS_VIRTUAL_TABLE_DEFAULT_ROWS, resolveBufferSize());

        LOGS_VIRTUAL_TABLE_MAX_ROWS.setInt(0);
        assertEquals(LOGS_VIRTUAL_TABLE_DEFAULT_ROWS, resolveBufferSize());

        LOGS_VIRTUAL_TABLE_MAX_ROWS.setInt(1000001);
        assertEquals(LOGS_VIRTUAL_TABLE_DEFAULT_ROWS, resolveBufferSize());

        LOGS_VIRTUAL_TABLE_MAX_ROWS.setInt(999);
        assertEquals(999, resolveBufferSize());

        LOGS_VIRTUAL_TABLE_MAX_ROWS.setInt(50001);
        assertEquals(50001, resolveBufferSize());
    }

    private int resolveBufferSize()
    {
        return AbstractLoggerVirtualTable.resolveBufferSize(LOGS_VIRTUAL_TABLE_MAX_ROWS.getInt(),
                                                            LogMessagesTable.LOGS_VIRTUAL_TABLE_MAX_ROWS,
                                                            LOGS_VIRTUAL_TABLE_DEFAULT_ROWS);
    }

    @Override
    protected void registerTable(int maxSize)
    {
        registerVirtualTable(new LogMessagesTable(keyspace, maxSize));
    }

    @Override
    protected void registerTable()
    {
        registerTable(1000);
    }

    @Override
    protected String getMessage(long timestamp)
    {
        return "message " + timestamp;
    }
}
