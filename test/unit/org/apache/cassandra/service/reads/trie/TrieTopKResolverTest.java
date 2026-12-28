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

package org.apache.cassandra.service.reads.trie;

import java.util.ArrayList;
import java.util.List;

import com.google.common.collect.Iterables;
import org.junit.AfterClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class TrieTopKResolverTest extends CQLTester
{
    private static final WithProperties PROPERTIES = new WithProperties().set(CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE,
                                                                              StorageCompatibilityMode.NONE.name());

    private final List<TrieDataResolver.ReplicaResponse> responses = new ArrayList<>();
    private String query;
    private PartitionRangeReadCommand command;

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        PROPERTIES.close();
    }

    @Test
    public void testOutdatedVersionsThatRankFirst() throws Throwable
    {
        for (boolean isVector : new boolean[]{ false, true })
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, b " + (isVector ? "vector<float, 2>" : "int") + ')');
            createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'"
                        + (isVector ? " WITH OPTIONS = {'similarity_function': 'euclidean'}" : ""));
            startRead("SELECT pk FROM %s ORDER BY b " + (isVector ? "ANN OF [0, 0] " : "") + "LIMIT 2");
            String insert = "INSERT INTO %s (pk, b) VALUES (%d, " + (isVector ? "[%d, 0]" : "%d") + ") USING TIMESTAMP %d";
            addResponse(String.format(insert, "%s", 1, 1, 1), String.format(insert, "%s", 2, 2, 1));
            addResponse(String.format(insert, "%s", 1, 11, 2), String.format(insert, "%s", 2, 12, 2));
            addResponse(String.format(insert, "%s", 3, 3, 1), String.format(insert, "%s", 4, 4, 1));
            assertRows(resolve(), row(3), row(4));
        }
    }

    @Test
    public void testNormalizedOrdering() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, name text)");
        createIndex("CREATE INDEX ON %s(name) USING 'sai' WITH OPTIONS = {'case_sensitive':'false', 'ascii':'true'}");
        startRead("SELECT name FROM %s ORDER BY NORMALIZED(name) LIMIT 2");
        addResponse("INSERT INTO %s (pk, name) VALUES (1, 'Álpha') USING TIMESTAMP 1",
                    "INSERT INTO %s (pk, name) VALUES (2, 'Zulu') USING TIMESTAMP 1");
        assertRows(resolve(), row("Álpha"), row("Zulu"));

        startRead("SELECT name FROM %s ORDER BY NORMALIZED(name) LIMIT 2");
        addResponse("INSERT INTO %s (pk, name) VALUES (1, 'Álpha') USING TIMESTAMP 1",
                    "INSERT INTO %s (pk, name) VALUES (2, 'Zulu') USING TIMESTAMP 1");
        addResponse("INSERT INTO %s (pk, name) VALUES (1, 'Écho') USING TIMESTAMP 2",
                    "INSERT INTO %s (pk, name) VALUES (3, 'bravo') USING TIMESTAMP 1");
        assertRows(resolve(), row("bravo"), row("Écho"));
    }

    @Test
    public void testStaticRowOfReplicaWithoutTheFirstRow() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, b int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        startRead("SELECT pk, ck, s, b FROM %s ORDER BY b LIMIT 1");
        addResponse("INSERT INTO %s (pk, ck, s, b) VALUES (1, 1, 'old', 1) USING TIMESTAMP 1");
        addResponse("INSERT INTO %s (pk, ck, s, b) VALUES (1, 2, 'new', 2) USING TIMESTAMP 2");
        addResponse("INSERT INTO %s (pk, ck, s, b) VALUES (2, 1, 'other', 3) USING TIMESTAMP 1");
        assertRows(resolve(), row(1, 1, "new", 1));
    }

    @Test
    public void testSizeOfSelectedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s text static, v text, m map<int, text>, b int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE CUSTOM INDEX ON %s(b) USING 'StorageAttachedIndex'");
        startRead("SELECT * FROM %s ORDER BY b LIMIT 2");
        String[] selected = { "INSERT INTO %s (pk, ck, s, v, m, b) VALUES (1, 1, 'static', 'short', {1: 'a', 2: 'bc'}, 1) USING TIMESTAMP 1",
                              "INSERT INTO %s (pk, ck, v, b) VALUES (2, 1, 'also short', 2) USING TIMESTAMP 1" };
        addResponse(selected);
        long expected = responses.get(0).response.logicalLiveDataSize;

        responses.clear();
        String longRow = "INSERT INTO %%s (pk, ck, v, b) VALUES (%d, 2, '" + "x".repeat(1000) + "', %d) USING TIMESTAMP 1";
        addResponse(selected[0], String.format(longRow, 1, 11));
        addResponse(selected[1], String.format(longRow, 3, 12));
        TrieReadResult result = TrieTopKResolver.resolve(command, ConsistencyLevel.ONE, Dispatcher.RequestTime.forImmediateExecution(), responses);
        try
        {
            assertEquals(2, Iterables.getOnlyElement(result.segments()).rowCount);
            assertEquals(expected, Iterables.getOnlyElement(result.segments()).logicalLiveDataSize);
        }
        finally
        {
            result.release();
        }
    }

    @Test
    public void testOrderByScore()
    {
        float[] scores = { 0.5f, Float.NaN, -1f, 0.5f, 0f, -0f, Float.POSITIVE_INFINITY, -2f, Float.NEGATIVE_INFINITY };
        assertArrayEquals(new int[]{ 1, 6, 0, 3, 4, 5, 2, 7, 8 }, TrieTopKResolver.orderByScore(scores));
    }

    private void startRead(String query)
    {
        this.query = formatQuery(query);
        command = (PartitionRangeReadCommand) parseReadCommand(query);
        responses.clear();
    }

    /// Adds the response of a replica that only has the given writes.
    private void addResponse(String... writes) throws Throwable
    {
        execute("TRUNCATE %s");
        for (String write : writes)
            execute(write);
        InetAddressAndPort endpoint = InetAddressAndPort.getByName("127.0.0." + (responses.size() + 1));
        try (ReadExecutionController controller = command.executionController())
        {
            responses.add(new TrieDataResolver.ReplicaResponse(Replica.fullReplica(endpoint, ReplicaUtils.FULL_RANGE),
                                                               TrieLocalReadExecutor.executeData(command, getCurrentColumnFamilyStore(), controller)));
        }
    }

    private UntypedResultSet resolve()
    {
        TrieReadResult result = TrieTopKResolver.resolve(command, ConsistencyLevel.ONE, Dispatcher.RequestTime.forImmediateExecution(), responses);
        SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(query, ClientState.forInternalCalls());
        try (PartitionIterator partitions = result.toPartitionIterator())
        {
            return UntypedResultSet.create(select.process(partitions, command.nowInSec(), true, ClientState.forInternalCalls()));
        }
    }
}
