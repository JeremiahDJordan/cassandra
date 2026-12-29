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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.JVectorVersionUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Searches of segments whose graph has NVQ vectors.
 */
public class VectorNvqTest extends VectorTester
{
    private static final int DIMENSION = 16;
    private static final int ENOUGH_FOR_PQ = CassandraOnHeapGraph.MIN_PQ_ROWS + 100;

    private final Random random = new Random(42);
    private boolean previousEnableNvq;
    private boolean previousFlushEnableNvq;

    @Before
    public void enableNvq()
    {
        previousEnableNvq = JVectorVersionUtil.ENABLE_NVQ;
        previousFlushEnableNvq = JVectorVersionUtil.FLUSH_ENABLE_NVQ;
        SAIUtil.setEnableNVQ(true);
        SAIUtil.setEnableFlushNVQ(true);
        // search the graph, never brute force
        setMaxBruteForceRows(0);
    }

    @After
    public void restoreNvq()
    {
        SAIUtil.setEnableNVQ(previousEnableNvq);
        SAIUtil.setEnableFlushNVQ(previousFlushEnableNvq);
    }

    /**
     * Vectors close to each other and far from zero, each in several rows: a search tells them apart only if NVQ
     * centers on their mean.
     */
    @Test
    public void testCompactionOfRowsSharingVectors()
    {
        createVectorTable(VectorSimilarityFunction.EUCLIDEAN);
        List<float[]> vectors = new ArrayList<>();
        for (int i = 0; i < ENOUGH_FOR_PQ; i++)
        {
            float[] v = new float[DIMENSION];
            for (int d = 0; d < DIMENSION; d++)
                v[d] = (d % 2 == 0 ? 100 : -100) + 0.1f * (float) random.nextGaussian();
            vectors.add(v);
        }
        int pk = 0;
        for (int sstable = 0; sstable < 2; sstable++)
        {
            for (int copy = 0; copy < 2; copy++)
                for (float[] v : vectors)
                    insert(pk++, v);
            flush();
        }
        compact();

        int found = 0;
        for (int i = 0; i < 100; i++)
        {
            float[] query = vectors.get(i);
            if (Arrays.equals(query, nearest(query)))
                found++;
        }
        assertTrue("Found " + found + " of 100 vectors", found >= 95);
    }

    private void createVectorTable(VectorSimilarityFunction similarity)
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, " + DIMENSION + ">)");
        createVectorIndex("%s", "v", Map.of("similarity_function", similarity.name().toLowerCase()), true);
        disableCompaction();
    }

    private void insert(int pk, float[] v)
    {
        execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, vector(v));
    }

    private UntypedResultSet search(float[] query, int limit)
    {
        return execute("SELECT v FROM %s ORDER BY v ANN OF ? LIMIT " + limit + " WITH ann_options = {'rerank_k': 1000}",
                       vector(query));
    }

    private float[] nearest(float[] query)
    {
        UntypedResultSet result = search(query, 1);
        assertEquals(1, result.size());
        List<Float> v = result.one().getVector("v", FloatType.instance, DIMENSION);
        float[] nearest = new float[DIMENSION];
        for (int d = 0; d < DIMENSION; d++)
            nearest[d] = v.get(d);
        return nearest;
    }
}
