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
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.JVectorVersionUtil;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Searches of segments whose graph has NVQ vectors.
 */
public class VectorNvqTest extends VectorTester
{
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();
    private static final int DIMENSION = 32;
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

    /**
     * Vectors with a half that is the same number in each dimension once NVQ took the mean off, which is zero here.
     */
    @Test
    public void testConstantHalf()
    {
        for (VectorSimilarityFunction similarity : VectorSimilarityFunction.values())
        {
            testConstantHalf(similarity, 50);
            testConstantHalf(similarity, ENOUGH_FOR_PQ);
        }
    }

    private void testConstantHalf(VectorSimilarityFunction similarity, int count)
    {
        createVectorTable(similarity);
        List<float[]> vectors = new ArrayList<>();
        int pk = 0;
        for (int sstable = 0; sstable < 2; sstable++)
        {
            for (int i = 0; i < count / 2; i++)
            {
                float constant = (float) random.nextGaussian();
                float[] v = new float[DIMENSION];
                float[] opposite = new float[DIMENSION];
                for (int d = 0; d < DIMENSION; d++)
                {
                    v[d] = d < DIMENSION / 2 ? constant : (float) random.nextGaussian();
                    opposite[d] = -v[d];
                }
                vectors.add(v);
                vectors.add(opposite);
                insert(pk++, v);
                insert(pk++, opposite);
            }
            flush();
        }
        assertFindsNearest(similarity, vectors);
        compact();
        assertFindsNearest(similarity, vectors);
    }

    /**
     * Constant vectors, one of them the mean of all, and two pairs whose distance is tiny compared with their length.
     */
    @Test
    public void testLargeConstants()
    {
        createVectorTable(VectorSimilarityFunction.EUCLIDEAN);
        List<float[]> vectors = new ArrayList<>();
        for (float constant : new float[]{ 10_000_000, 9_999_999, 0, -10_000_000, -9_999_999 })
        {
            float[] v = new float[DIMENSION];
            Arrays.fill(v, constant);
            vectors.add(v);
            insert(vectors.size(), v);
        }
        flush();
        for (float[] v : vectors)
            assertArrayEquals(v, nearest(v), 0);
    }

    @Test
    public void testNotForVectorsItMakesLarger()
    {
        // 4 bytes, 28 for each of the two halves and one for each dimension, instead of 4 for each dimension
        assertFalse(JVectorVersionUtil.shouldWriteNVQ(20, Version.LATEST));
        assertTrue(JVectorVersionUtil.shouldWriteNVQ(21, Version.LATEST));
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

    private void assertFindsNearest(VectorSimilarityFunction similarity, List<float[]> vectors)
    {
        int queries = 50;
        int found = 0;
        for (int i = 0; i < queries; i++)
        {
            float[] query = vectors.get(random.nextInt(vectors.size()));
            float best = Float.NEGATIVE_INFINITY;
            for (float[] v : vectors)
                best = Math.max(best, score(similarity, query, v));
            if (score(similarity, query, nearest(query)) >= best * 0.99f)
                found++;
        }
        assertTrue(similarity + " of " + vectors.size() + " vectors: found " + found + " of " + queries, found >= queries * 0.95);
    }

    private static float score(VectorSimilarityFunction similarity, float[] a, float[] b)
    {
        return similarity.compare(vts.createFloatVector(a), vts.createFloatVector(b));
    }
}
