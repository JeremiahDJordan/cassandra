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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

public class VectorConcurrentWritesTest extends VectorTester
{
    private static final int WRITERS = 8;
    private static final int ROUNDS = 500;

    /**
     * In each round the writers add the first rows of a memtable at the same time.
     */
    @Test
    public void testFirstRowsOfMemtable() throws Exception
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, c int, v vector<float, 2>)");
        createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        CyclicBarrier start = new CyclicBarrier(WRITERS);
        ExecutorService executor = Executors.newFixedThreadPool(WRITERS);
        try
        {
            for (int round = 0; round < ROUNDS; round++)
            {
                List<Future<?>> writes = new ArrayList<>();
                for (int writer = 0; writer < WRITERS; writer++)
                {
                    int k = writer;
                    writes.add(executor.submit(() -> {
                        start.await(1, TimeUnit.MINUTES);
                        return execute("INSERT INTO %s (k, c, v) VALUES (?, ?, [1, 1])", k, k);
                    }));
                }
                for (Future<?> write : writes)
                    write.get(1, TimeUnit.MINUTES);

                // the restriction selects one row, so the query gets its key from the index of c first
                for (int k = 0; k < WRITERS; k++)
                    assertRows(execute("SELECT k FROM %s WHERE c = ? ORDER BY v ANN OF [1, 1] LIMIT 10", k), row(k));
                truncate(false);
            }
        }
        finally
        {
            executor.shutdownNow();
        }
    }
}
