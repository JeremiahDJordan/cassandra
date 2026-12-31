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
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v3.V3OnDiskFormat;
import org.apache.cassandra.index.sai.disk.vector.JVectorVersionUtil;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assume.assumeFalse;

/**
 * The rows found in an sstable spare comparing the full vectors of many rows of the next ones, but of few of the nearest.
 */
public class VectorRerankFloorTest extends VectorTester
{
    private static final int DIMENSION = 32;
    private static final int QUERIES = 100;

    private final List<float[]> population = new ArrayList<>();
    private String index;

    @Test
    public void testCompressedVectorsInSeveralSSTables()
    {
        int sstables = 10;
        int rerankK = 200;
        createCompressedTable();
        for (int i = 0; i < sstables; i++)
        {
            for (int j = 0; j < 1200; j++)
                insert(near(new float[DIMENSION], 1));
            flush();
        }

        ColumnQueryMetrics.VectorIndexMetrics metrics = (ColumnQueryMetrics.VectorIndexMetrics) getIndexContext(index).getColumnQueryMetrics();
        for (int limit : new int[]{ 1, 10 })
        {
            long before = metrics.annNodesReranked.getCount();
            assertThat(recall(limit, " WITH ann_options = {'rerank_k': " + rerankK + '}', () -> near(new float[DIMENSION], 1))).as("LIMIT %s", limit).isGreaterThanOrEqualTo(0.97);
            // graphs with fused vectors have no floor
            if (V3OnDiskFormat.ENABLE_RERANK_FLOOR && !hasFusedVectors())
                assertThat((metrics.annNodesReranked.getCount() - before) / QUERIES).as("LIMIT %s", limit).isLessThan(sstables * rerankK * 9 / 10);
        }
    }

    /**
     * The first search of an sstable is for its share of the LIMIT only, and the one with most of the nearest rows is searched further.
     */
    @Test
    public void testMostOfTheNearestInOneSSTable()
    {
        // graphs with fused vectors find fewer of these rows, with or without a floor
        assumeFalse(hasFusedVectors());
        createCompressedTable();
        float[] topic = near(new float[DIMENSION], 1);
        for (int i = 0; i < 3000; i++)
            insert(near(topic, 0.6));
        flush();
        for (int i = 0; i < 5; i++)
        {
            for (int j = 0; j < 2000; j++)
                insert(j % 100 == 0 ? near(topic, 0.55) : near(new float[DIMENSION], 1));
            flush();
        }

        assertThat(recall(100, "", () -> near(topic, 0.5))).isGreaterThanOrEqualTo(0.85);
    }

    /**
     * The first search of an sstable compares its candidates whatever the sign of their scores is, so it doesn't have to be continued.
     */
    @Test
    public void testNegativeScores()
    {
        createCompressedTable();
        for (int i = 0; i < 3000; i++)
        {
            float[] vector = near(new float[DIMENSION], 1);
            vector[0] += 10;
            insert(vector);
        }
        flush();

        ColumnQueryMetrics.VectorIndexMetrics metrics = (ColumnQueryMetrics.VectorIndexMetrics) getIndexContext(index).getColumnQueryMetrics();
        float[] query = new float[DIMENSION];
        query[0] = -1;
        long before = metrics.annGraphResumes.getCount();
        assertThat(execute("SELECT pk FROM %s ORDER BY val ANN OF ? LIMIT 10", vector(query))).hasSize(10);
        assertThat(metrics.annGraphResumes.getCount()).isEqualTo(before);
    }

    private static boolean hasFusedVectors()
    {
        return JVectorVersionUtil.shouldWriteFused(Version.current(KEYSPACE));
    }

    private void createCompressedTable()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, val vector<float, " + DIMENSION + ">)");
        index = createIndex("CREATE CUSTOM INDEX ON %s(val) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function': 'dot_product', 'source_model': 'cohere_v3'}");
        disableCompaction();
    }

    private void insert(float[] vector)
    {
        execute("INSERT INTO %s (pk, val) VALUES (?, ?)", population.size(), vector(vector));
        population.add(vector);
    }

    /**
     * @return a unit vector, the farther from the center the larger the distance is
     */
    private static float[] near(float[] center, double distance)
    {
        float[] vector = new float[DIMENSION];
        for (int i = 0; i < DIMENSION; i++)
            vector[i] = (float) (center[i] + distance * getRandom().getRandom().nextGaussian() / Math.sqrt(DIMENSION));
        normalize(vector);
        return vector;
    }

    private double recall(int limit, String options, Supplier<float[]> queries)
    {
        int found = 0;
        for (int i = 0; i < QUERIES; i++)
        {
            float[] query = queries.get();
            Set<Integer> nearest = nearest(query, limit);
            UntypedResultSet rows = execute("SELECT pk FROM %s ORDER BY val ANN OF ? LIMIT " + limit + options, vector(query));
            assertThat(rows).hasSize(limit);
            for (UntypedResultSet.Row row : rows)
            {
                if (nearest.contains(row.getInt("pk")))
                    found++;
            }
        }
        return (double) found / (QUERIES * limit);
    }

    private Set<Integer> nearest(float[] query, int limit)
    {
        List<Integer> keys = new ArrayList<>();
        for (int i = 0; i < population.size(); i++)
            keys.add(i);
        double[] products = new double[keys.size()];
        for (int key : keys)
        {
            for (int i = 0; i < DIMENSION; i++)
                products[key] += query[i] * population.get(key)[i];
        }
        keys.sort(Collections.reverseOrder(Comparator.comparingDouble(key -> products[key])));
        return new HashSet<>(keys.subList(0, limit));
    }
}
