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

package org.apache.cassandra.index.sai.cql;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;

import com.datastax.driver.core.Row;
import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.messages.ResultMessage;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Queries that are ordered by an index, with a limit on the size of a page.
 */
public class TopKPageWeightTest extends SAITester
{
    private static final int ROWS = 40;

    @After
    public void restoreGuardrail()
    {
        Guardrails.instance.setPageWeightThreshold(null, null);
    }

    private List<Integer> foundRows(String query) throws Throwable
    {
        List<Integer> keys = new ArrayList<>();
        for (Row row : executeNet(query))
            keys.add(row.getInt("k"));
        return keys;
    }

    /**
     * Reads this node alone, as a query at NODE_LOCAL does.
     */
    private List<Integer> foundRowsOfNode(String query)
    {
        ClientState client = ClientState.forExternalCalls(InetSocketAddress.createUnresolved("127.0.0.1", 123));
        client.login(AuthenticatedUser.ANONYMOUS_USER);
        ResultMessage result = QueryProcessor.parseStatement(formatQuery(query), client).executeLocally(new QueryState(client), QueryOptions.DEFAULT);
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : UntypedResultSet.create(((ResultMessage.Rows) result).result))
            keys.add(row.getInt("k"));
        return keys;
    }

    @Test
    public void testBestRowsAreReturned() throws Throwable
    {
        testBestRowsAreReturned("");
    }

    @Test
    public void testBestRowsOfTrieReads() throws Throwable
    {
        boolean isEnabled = DatabaseDescriptor.isTrieReadPathEnabled();
        DatabaseDescriptor.setTrieReadPathEnabled(true);
        try
        {
            testBestRowsAreReturned(" WITH memtable = 'trie'");
        }
        finally
        {
            DatabaseDescriptor.setTrieReadPathEnabled(isEnabled);
        }
    }

    private void testBestRowsAreReturned(String options) throws Throwable
    {
        createTable("CREATE TABLE %s (p int, k int, n int, body text, v vector<float, 2>, PRIMARY KEY (p, k))" + options);
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        for (int i = 0; i < ROWS; i++)
        {
            int best = (i * 7 + 13) % ROWS;
            execute("INSERT INTO %s (p, k, n, body, v) VALUES (?, ?, ?, ?, ?)", i % 2 == 0 ? 0 : i, i, best, "word" + " other".repeat(best), vector(1f, (float) best));
        }

        beforeAndAfterFlush(() -> {
            for (String order : new String[]{ "v ANN OF [1, 0]", "n", "body BM25 OF 'word'" })
            {
                for (String partition : new String[]{ "", " WHERE p = 0" })
                {
                    String query = "SELECT k, body FROM %s" + partition + " ORDER BY " + order + " LIMIT 15";
                    Guardrails.instance.setPageWeightThreshold(null, null);
                    List<Integer> all = foundRows(query);
                    assertThat(all).as(query).hasSize(15);
                    for (int bytes : new int[]{ 1, 300, 1000 })
                    {
                        Guardrails.instance.setPageWeightThreshold(null, bytes + "B");
                        List<Integer> found = foundRows(query);
                        assertThat(found).as("%s, %s bytes", query, bytes).isEqualTo(all.subList(0, found.size()));
                        assertThat(found).as("%s, %s bytes", query, bytes).hasSizeBetween(bytes == 1 ? 1 : 2, bytes == 1 ? 1 : 14);
                        if (partition.isEmpty())
                            assertThat(foundRowsOfNode(query)).as("%s, %s bytes", query, bytes).isEqualTo(found);
                    }
                }
            }
        });
    }
}
