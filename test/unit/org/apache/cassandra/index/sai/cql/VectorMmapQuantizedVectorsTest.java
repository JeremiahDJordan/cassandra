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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Searches with the quantized vectors in memory mapped files.
 */
public class VectorMmapQuantizedVectorsTest extends VectorTester
{
    private static final int DIMENSION = 16;
    /** So few dimensions get a byte each. */
    private static final int COMPRESSED_SIZE = DIMENSION;
    private static final int ROWS = 2 * CassandraOnHeapGraph.MIN_PQ_ROWS;

    private WithProperties properties;
    private String index;

    @Before
    public void mapQuantizedVectors()
    {
        restoreProperties();
        properties = new WithProperties().set(CassandraRelevantProperties.SAI_VECTOR_MMAP_QUANTIZED_VECTORS, true);
    }

    @After
    public void restoreProperties()
    {
        if (properties != null)
            properties.close();
        properties = null;
    }

    private void createTableWithSSTables(int sstables)
    {
        createTableWithSSTables(sstables, "cosine");
    }

    private void createTableWithSSTables(int sstables, String similarity)
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, n int, v vector<float, " + DIMENSION + ">)");
        index = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': '" + similarity + "'}");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        disableCompaction();
        for (int i = 0; i < sstables * ROWS; i++)
        {
            execute("INSERT INTO %s (pk, n, v) VALUES (?, ?, ?)", i, i % 4, randomVectorBoxed(DIMENSION));
            if (i % ROWS == ROWS - 1)
                flush();
        }
    }

    private ColumnQueryMetrics.VectorIndexMetrics metrics()
    {
        return (ColumnQueryMetrics.VectorIndexMetrics) getIndexContext(index).getColumnQueryMetrics();
    }

    private List<Integer> search(String where, Object vector)
    {
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT pk FROM %s " + where + " ORDER BY v ANN OF ? LIMIT 20", vector))
            keys.add(row.getInt("pk"));
        return keys;
    }

    @Test
    public void testSameResultsAsOnHeap()
    {
        for (String similarity : new String[]{ "cosine", "dot_product", "euclidean" })
        {
            mapQuantizedVectors();
            createTableWithSSTables(2, similarity);
            long mapped = metrics().quantizationMappedBytes.sum();
            long withCodebooks = metrics().quantizationMemoryBytes.sum();
            assertThat(mapped).isPositive().isEqualTo(2L * ROWS * COMPRESSED_SIZE);

            List<Object> queries = new ArrayList<>();
            for (int i = 0; i < 20; i++)
                queries.add(randomVectorBoxed(DIMENSION));
            List<List<Integer>> results = searchInGraphAndWithoutIt(queries);

            properties.set(CassandraRelevantProperties.SAI_VECTOR_MMAP_QUANTIZED_VECTORS, false);
            reloadSSTableIndex();
            assertEquals(0, metrics().quantizationMappedBytes.sum());
            assertThat(metrics().quantizationMemoryBytes.sum()).isGreaterThanOrEqualTo(withCodebooks + mapped);
            assertEquals(results, searchInGraphAndWithoutIt(queries));
        }
    }

    private List<List<Integer>> searchInGraphAndWithoutIt(List<Object> queries)
    {
        long before = metrics().bruteForceNodesVisited.getCount();
        List<List<Integer>> results = new ArrayList<>();
        for (Object query : queries)
        {
            results.add(search("", query));
            // the rows of the filter are searched for in the graph, or their quantized vectors are all compared if that seems cheaper
            setMaxBruteForceRows(0);
            results.add(search("WHERE n = 1", query));
            setMaxBruteForceRows(Integer.MAX_VALUE);
            results.add(search("WHERE n = 1", query));
        }
        assertThat(metrics().bruteForceNodesVisited.getCount()).isGreaterThan(before);
        for (List<Integer> keys : results)
            assertThat(keys).hasSize(20);
        return results;
    }

    @Test
    public void testSearchesWhileSSTablesAreReplaced() throws Exception
    {
        createTableWithSSTables(3);
        assertThat(metrics().quantizationMappedBytes.sum()).isPositive();
        List<Object> queries = new ArrayList<>();
        for (int i = 0; i < 50; i++)
            queries.add(randomVectorBoxed(DIMENSION));
        AtomicBoolean isDone = new AtomicBoolean();
        ExecutorService readers = Executors.newFixedThreadPool(3);
        try
        {
            List<Future<Integer>> searches = new ArrayList<>();
            for (int i = 0; i < 3; i++)
            {
                searches.add(readers.submit(() -> {
                    int count = 0;
                    for (; !isDone.get(); count++)
                        assertEquals(20, search("", queries.get(count % queries.size())).size());
                    return count;
                }));
            }
            for (int i = 0; i < 3; i++)
            {
                for (int key = 0; key < ROWS; key++)
                    execute("INSERT INTO %s (pk, n, v) VALUES (?, ?, ?)", key, 1, randomVectorBoxed(DIMENSION));
                flush();
                compact();
            }
            isDone.set(true);
            for (Future<Integer> search : searches)
                assertTrue(search.get(1, TimeUnit.MINUTES) > 0);
        }
        finally
        {
            isDone.set(true);
            readers.shutdown();
        }
        truncate(false);
        assertEquals(0, metrics().quantizationMappedBytes.sum());
        assertEquals(0, metrics().quantizationMemoryBytes.sum());
    }
}
