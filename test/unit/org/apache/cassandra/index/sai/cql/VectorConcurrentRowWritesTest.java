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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.utils.PrimaryKey;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Concurrent writes and deletions of the same rows: the memtable index has each row under the vector the table has for it
 * and under no other, and a write that returned is found.
 */
public class VectorConcurrentRowWritesTest extends SAITester
{
    private static final int WRITERS = 8;
    private static final int WRITES = 400;
    private static final int SHARED_ROWS = 4;
    private static final int VECTORS = 50;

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
        createTable("CREATE TABLE %s (pk int, ck int, v vector<float, 2>, PRIMARY KEY (pk, ck)) WITH memtable = '" + memtable + "'");
        String index = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        disableCompaction();

        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<Thread> threads = new ArrayList<>();
        for (int w = 0; w < WRITERS; w++)
        {
            int writer = w;
            Thread thread = new Thread(() -> {
                try
                {
                    write(writer);
                }
                catch (Throwable t)
                {
                    failure.compareAndSet(null, t);
                }
            });
            threads.add(thread);
            thread.start();
        }
        for (Thread thread : threads)
            thread.join();
        assertNull(failure.get());

        Map<Integer, Set<Integer>> rowsByVector = new HashMap<>();
        for (UntypedResultSet.Row row : execute("SELECT ck, v FROM %s WHERE pk = 0"))
            if (row.has("v"))
                rowsByVector.computeIfAbsent(row.getVector("v", FloatType.instance, 2).get(0).intValue(), x -> new HashSet<>()).add(row.getInt("ck"));

        CassandraOnHeapGraph<PrimaryKey> graph = ((VectorMemtableIndex) getIndexContext(index).getLiveMemtables()
                                                                                              .get(getCurrentColumnFamilyStore().getCurrentMemtable())).getGraph();
        assertEquals("vectors not in the graph", graph.size(), graph.graphSize());
        for (int x = 0; x < 1000 * (WRITERS + 1); x++)
            assertEquals("rows of vector " + x, rowsByVector.getOrDefault(x, Set.of()).size(), graph.keysOf(VectorType.getInstance(FloatType.instance, 2).decompose(List.of((float) x, 0f))).size());

        assertRowsFound(rowsByVector);
        flush();
        assertRowsFound(rowsByVector);
    }

    // overwrites and deletes the shared rows, and writes a row of its own
    private void write(int writer)
    {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        for (int i = 0; i < WRITES; i++)
        {
            int ck = random.nextInt(SHARED_ROWS);
            int kind = random.nextInt(8);
            if (kind == 0)
                execute("DELETE FROM %s WHERE pk = 0 AND ck = ?", ck);
            else if (kind == 1)
                execute("DELETE v FROM %s WHERE pk = 0 AND ck = ?", ck);
            else
                execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", ck, vector((float) random.nextInt(VECTORS), 0f));

            int own = SHARED_ROWS + writer;
            float x = 1000f * (writer + 1) + i;
            execute("INSERT INTO %s (pk, ck, v) VALUES (0, ?, ?)", own, vector(x, 0f));
            UntypedResultSet nearest = execute("SELECT ck FROM %s ORDER BY v ANN OF ? LIMIT 1", vector(x, 0f));
            assertEquals("the row just written", own, nearest.one().getInt("ck"));
        }
    }

    private void assertRowsFound(Map<Integer, Set<Integer>> rowsByVector)
    {
        int rows = rowsByVector.values().stream().mapToInt(Set::size).sum();
        List<Integer> expected = new ArrayList<>();
        rowsByVector.values().forEach(expected::addAll);
        List<Integer> found = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT ck FROM %s ORDER BY v ANN OF [0, 0] LIMIT " + (rows + 10)))
            found.add(row.getInt("ck"));
        expected.sort(null);
        found.sort(null);
        assertEquals(expected, found);
        for (Map.Entry<Integer, Set<Integer>> entry : rowsByVector.entrySet())
        {
            Set<Integer> nearest = new HashSet<>();
            for (UntypedResultSet.Row row : execute("SELECT ck FROM %s ORDER BY v ANN OF ? LIMIT " + entry.getValue().size(), vector((float) entry.getKey(), 0f)))
                nearest.add(row.getInt("ck"));
            assertEquals("rows of vector " + entry.getKey(), entry.getValue(), nearest);
        }
    }
}
