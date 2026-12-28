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
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaUtils;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.StorageCompatibilityMode;

public class TrieTopKResolverTest extends CQLTester
{
    private static final String SAVED_STORAGE_COMPAT_MODE = CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.getString();

    static
    {
        CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(StorageCompatibilityMode.NONE.name());
    }

    private final List<TrieDataResolver.ReplicaResponse> responses = new ArrayList<>();
    private String query;
    private PartitionRangeReadCommand command;

    @AfterClass
    public static void restoreStorageCompatMode()
    {
        if (SAVED_STORAGE_COMPAT_MODE != null)
            CassandraRelevantProperties.TEST_STORAGE_COMPATIBILITY_MODE.setString(SAVED_STORAGE_COMPAT_MODE);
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
