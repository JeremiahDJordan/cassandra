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
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.SAITester;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

/**
 * Several writers write the same new keys of a skip-list memtable at the same time, each with its own vector. Each row
 * must be among the nearest rows of the vector it has, in the memtable and after the flush.
 */
public class VectorConcurrentFirstWritesTest extends SAITester
{
    private static final int KEYS = 500;
    private static final int WRITERS = 3;

    @Test
    public void testSkipListMemtable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, n int, val vector<float, 2>) WITH memtable = 'skiplist'");
        createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'euclidean'}");
        disableCompaction();

        CyclicBarrier barrier = new CyclicBarrier(WRITERS);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<Thread> threads = new ArrayList<>();
        for (int w = 0; w < WRITERS; w++)
        {
            int writer = w;
            Thread thread = new Thread(() -> {
                try
                {
                    for (int k = 0; k < KEYS; k++)
                    {
                        barrier.await();
                        execute("INSERT INTO %s (pk, n, val) VALUES (?, ?, ?)", k, writer, vector(10f * k, 1000f * writer));
                    }
                }
                catch (Throwable t)
                {
                    failure.compareAndSet(null, t);
                    barrier.reset();
                }
            });
            threads.add(thread);
            thread.start();
        }
        for (Thread thread : threads)
            thread.join();
        assertNull(failure.get());

        assertAmongNearestOfOwnVector("in the memtable");
        flush();
        assertAmongNearestOfOwnVector("after the flush");
    }

    /**
     * A row indexed under the vector of another writer is at least 1000 away from its own, behind the 100 nearest rows.
     */
    private void assertAmongNearestOfOwnVector(String when)
    {
        int wrong = 0;
        String example = null;
        for (int k = 0; k < KEYS; k++)
        {
            String vector = vectorLiteral(k, writerOf(k));
            List<Integer> nearest = new ArrayList<>();
            for (UntypedResultSet.Row row : execute("SELECT pk FROM %s ORDER BY val ANN OF " + vector + " LIMIT 100"))
                nearest.add(row.getInt("pk"));
            if (!nearest.contains(k))
            {
                wrong++;
                if (example == null)
                    example = "row " + k + " with vector " + vector;
            }
        }
        assertEquals("rows not among the 100 nearest rows of their own vector " + when + ", e.g. " + example, 0, wrong);
    }

    private int writerOf(int k)
    {
        return execute("SELECT n FROM %s WHERE pk = ?", k).one().getInt("n");
    }

    private static String vectorLiteral(int k, int writer)
    {
        return "[" + (10f * k) + ", " + (1000f * writer) + ']';
    }
}
