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

import org.junit.Test;

import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_DEFERRED_GRAPH_INSERT_ENABLED;
import static org.junit.Assert.fail;

/**
 * The insert of a vector into the memtable graph fails. If inserts are deferred, searches of the memtable still find its
 * rows. The flush builds the index from the rows.
 */
public class VectorFailedGraphInsertTest extends SAITester
{
    @Test
    public void testSkipList() throws Throwable
    {
        test("skiplist");
    }

    @Test
    public void testTrie() throws Throwable
    {
        test("trie");
    }

    private void test(String memtable) throws Throwable
    {
        Injection failure = Injections.newCustom("graph_insert_fails_" + memtable)
                                      .add(InvokePointBuilder.newInvokePoint()
                                                             .onClass("io.github.jbellis.jvector.graph.GraphIndexBuilder")
                                                             .onMethod("addGraphNode"))
                                      .add(ActionBuilder.newActionBuilder().actions().doThrow(RuntimeException.class, "\"Injected graph insert failure\""))
                                      .build();
        Injections.inject(failure);
        failure.disable();
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, 2>, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + "'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        disableCompaction();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, [50, 50])");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, [90, 90])");

        failure.enable();
        assertWriteFails("INSERT INTO %s (pk, ck, v) VALUES (0, 2, [1, 1])");
        assertWriteFails("INSERT INTO %s (pk, ck, v) VALUES (0, 1, [3, 3])");
        failure.disable();
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 3, [1, 1])");

        if (SAI_VECTOR_DEFERRED_GRAPH_INSERT_ENABLED.getBoolean())
            assertRowsFound();
        flush();
        assertRowsFound();

        // the vector is the only one of its memtable
        failure.enable();
        assertWriteFails("INSERT INTO %s (pk, ck, v) VALUES (2, 4, [-10, -10])");
        failure.disable();
        flush();
        assertRows(execute("SELECT ck FROM %s ORDER BY v ANN OF [-10, -10] LIMIT 1"), row(4));
    }

    private void assertRowsFound()
    {
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s ORDER BY v ANN OF [1, 1] LIMIT 2"), row(2), row(3));
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s ORDER BY v ANN OF [1, 1] LIMIT 3"), row(2), row(3), row(1));
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s ORDER BY v ANN OF [1, 1] LIMIT 10"), row(2), row(3), row(1), row(0));
    }

    private void assertWriteFails(String query)
    {
        try
        {
            execute(query);
        }
        catch (WriteFailureException expected)
        {
            return;
        }
        fail("expected the injected failure");
    }
}
