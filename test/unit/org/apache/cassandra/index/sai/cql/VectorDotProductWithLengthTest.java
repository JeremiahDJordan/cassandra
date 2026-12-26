/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.cql;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.JVectorVersionUtil;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

@RunWith(Parameterized.class)
public class VectorDotProductWithLengthTest extends VectorTester
{
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();
    private static final int SHORT_VECTORS_PK = 100_000;
    private static final int LONG_VECTORS_PK = 200_000;

    @Parameterized.Parameter
    public Version version;

    @Parameterized.Parameter(1)
    public boolean fused;

    @Parameterized.Parameters(name = "{0} fused={1}")
    public static Collection<Object[]> data()
    {
        // we are testing unit vector detection which was introduced in jvector format 4; EB is the last version
        // without it. FA always has FusedPQ on.
        return Version.ALL.stream()
                          .filter(v -> v.onOrAfter(Version.JVECTOR_EARLIEST))
                          .filter(v -> v.onDiskFormat().jvectorFileFormatVersion() >= 4 || v.equals(Version.EB))
                          .flatMap(v -> Stream.of(false, true).map(fused -> new Object[]{ v, fused }))
                          .filter(p -> (boolean) p[1] ? JVectorVersionUtil.versionSupportsFused((Version) p[0]) : !p[0].equals(Version.FA))
                          .collect(Collectors.toList());
    }

    @Before
    public void setVersion()
    {
        SAIUtil.setCurrentVersion(version);
        SAIUtil.setEnableFused(fused);
    }

    @After
    public void resetFused()
    {
        SAIUtil.setEnableFused(false);
    }

    // This tests our detection of unit-length vectors used with dot product and PQ.
    // We want to switch to cosine similarity for PQ-based comparisons in those cases to preserve the angular semantics
    // (since PQ compression does not preserve unit length of the compressed results),
    // but if someone actually wants dot-product-with-length semantics (which this test does)
    // then switching to cosine is incorrect.
    @Test
    public void testTrueDotproduct()
    {
        // setup
        createTable("CREATE TABLE %s (pk int, v vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'dot_product'}");
        var vectors = new ArrayList<float[]>();
        for (int i = 0; i < 2000; i++) { // 2000 is enough for PQ to run
            var v = create2DVector();
            vectors.add(v);
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, vector(v));
        }
        flush();

        // check that results are consistent with dot product similarity knn
        double recall = 0;
        int ITERS = 10;
        for (int i = 0; i < ITERS; i++) {
            var q = create2DVector();
            var result = execute("SELECT pk, v FROM %s ORDER BY v ANN OF ? LIMIT 20", vector(q));
            var ann = result.stream().map(row -> {
                var vList = row.getVector("v", FloatType.instance, 2);
                return new float[] { vList.get(0), vList.get(1)};
            }).collect(Collectors.toList());
            recall += computeRecall(vectors, q, ann, VectorSimilarityFunction.DOT_PRODUCT);
        }
        recall /= ITERS;
        assert recall >= 0.9 : recall;
    }

    // Dot products of non-unit vectors can be below -1, so their similarity scores, (1 + dot) / 2, are negative.
    // A query whose nearest vectors all score below 0 must still return LIMIT rows, best first, from the memtable and
    // from disk. Recall is not checked: for a query pointing away from every vector, the best matches are the vectors
    // with the smallest projection, which graph search over dot products reaches poorly whatever the scores' sign.
    @Test
    public void testNegativeScores() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, v vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'dot_product'}");
        var R = getRandom();
        for (int i = 0; i < 2000; i++) { // 2000 is enough for PQ to run
            // x >= 10, so every dot product with the query below is at most -10
            var v = new float[] { R.nextFloatBetween(10, 100), R.nextFloatBetween(-100, 100) };
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, vector(v));
        }
        var q = vts.createFloatVector(new float[] { -1, 0 });

        beforeAndAfterFlush(() -> {
            var result = execute("SELECT pk, v FROM %s ORDER BY v ANN OF ? LIMIT 20", vector(new float[] { -1, 0 }));
            assertEquals(20, result.size());
            float previous = Float.POSITIVE_INFINITY;
            for (var row : result)
            {
                var vList = row.getVector("v", FloatType.instance, 2);
                float score = VectorSimilarityFunction.DOT_PRODUCT.compare(q, vts.createFloatVector(new float[] { vList.get(0), vList.get(1) }));
                assertTrue("score " + score + " should be negative", score < 0);
                assertTrue("results should be best first", score <= previous);
                previous = score;
            }
        });
    }

    // Long vectors at a wider angle to the query have a larger dot product than the many short vectors pointing
    // along it, so they are the top results. Compaction reuses the PQ of the largest segment, here one of unit-length
    // vectors, while the compacted segment also holds vectors that are not unit length.
    @Test
    public void testLongVectorsAtWiderAngleAfterCompactionWithUnitLengthPQ()
    {
        createTable("CREATE TABLE %s (pk int, v vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'dot_product'}");
        disableCompaction();
        int unitVectors = 2 * CassandraOnHeapGraph.MIN_PQ_ROWS;
        for (int i = 0; i < unitVectors; i++)
        {
            double angle = 2 * Math.PI * i / unitVectors;
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, vector((float) Math.cos(angle), (float) Math.sin(angle)));
        }
        flush();
        // short vectors within one degree of the query direction [1, 1], dot product below 0.6
        for (int i = 0; i < CassandraOnHeapGraph.MIN_PQ_ROWS; i++)
        {
            double angle = Math.toRadians(44 + 2.0 * i / CassandraOnHeapGraph.MIN_PQ_ROWS);
            double length = 0.3 + 0.1 * i / CassandraOnHeapGraph.MIN_PQ_ROWS;
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", SHORT_VECTORS_PK + i, vector((float) (length * Math.cos(angle)), (float) (length * Math.sin(angle))));
        }
        // long vectors 14.5 to 18.4 degrees away from the query direction, dot product from 1.5 to 1.59
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", LONG_VECTORS_PK + i, vector(1.0f, 0.5f + 0.01f * i));
        flush();
        assertLongVectorsFound();

        compact();
        assertLongVectorsFound();
    }

    // Every vector has the same dot product with a zero query vector.
    @Test
    public void testZeroQueryVectorWithUnitLengthVectors()
    {
        createTable("CREATE TABLE %s (pk int, v vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'dot_product'}");
        insertUnitVectors(0, 0, 360);
        flush();

        assertRowCount(execute("SELECT pk FROM %s ORDER BY v ANN OF [0.0, 0.0] LIMIT 5"), 5);
    }

    // Without reranking, unit vectors from a segment without the unit-length flag, a segment at the tested version
    // and the memtable rank by their dot product with queries longer and shorter than unit length.
    @Test
    public void testReranklessRankingAcrossSources()
    {
        createTable("CREATE TABLE %s (pk int, v vector<float, 2>, PRIMARY KEY(pk))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'dot_product'}");
        disableCompaction();
        SAIUtil.setCurrentVersion(Version.EB);
        insertUnitVectors(0, 49, 51);
        flush();
        SAIUtil.setCurrentVersion(version);
        int xAxisPk = 100_000;
        insertUnitVectors(xAxisPk, 17, 19);
        flush();
        execute("INSERT INTO %s (pk, v) VALUES (-1, [0.6, 0.8])");

        // dot products: 1.26 to 1.31 at 49 to 51 degrees, 1.89 to 1.91 at 17 to 19 degrees, 1.2 for the memtable
        var rows = execute("SELECT pk FROM %s ORDER BY v ANN OF [2.0, 0.0] LIMIT 5 WITH ann_options = {'rerank_k': 0}");
        assertRowCount(rows, 5);
        for (var row : rows)
            assertTrue(row.getInt("pk") >= xAxisPk);

        // dot products: 0.189 to 0.194 at 49 to 51 degrees, 0.073 to 0.081 at 17 to 19 degrees, 0.2 for the memtable
        rows = execute("SELECT pk FROM %s ORDER BY v ANN OF [0.0, 0.25] LIMIT 5 WITH ann_options = {'rerank_k': 0}");
        assertRowCount(rows, 5);
        for (var row : rows)
            assertTrue(row.getInt("pk") < xAxisPk);
    }

    // The first segment, which holds a vector that is not unit length, ranks by dot product; the second, of unit
    // vectors, ranks by cosine and holds the best match, whose compressed vector ranks it second in that segment.
    @Test
    public void testRerankAcrossSegmentsWithAndWithoutUnitLengthFlag()
    {
        setMaxBruteForceRows(0);
        createTable("CREATE TABLE %s (pk int, c int, v vector<float, 2>, PRIMARY KEY(pk, c))");
        disableCompaction();
        int c = 0;
        for (float[] center : new float[][]{ { 0.8f, 0.6f }, { -0.893029f, -0.45f }, { -0.835165f, 0.55f } })
        {
            double centerAngle = Math.atan2(center[1], center[0]);
            for (int i = 0; i < CassandraOnHeapGraph.MIN_PQ_ROWS / 3 + 1; i++)
            {
                double angle = centerAngle + Math.toRadians(0.0001 * i);
                execute("INSERT INTO %s (pk, c, v) VALUES (0, ?, ?)", c++, vector((float) Math.cos(angle), (float) Math.sin(angle)));
            }
        }
        execute("INSERT INTO %s (pk, c, v) VALUES (0, ?, [0.5, 0.0])", c++);
        SegmentBuilder.updateLastValidSegmentRowId(c - 1);
        // with the first segment's codebook, [0.8, -0.45] and [0.8, 0.55]
        execute("INSERT INTO %s (pk, c, v) VALUES (0, ?, [0.79, -0.613107])", c);
        execute("INSERT INTO %s (pk, c, v) VALUES (0, ?, [0.85, 0.526783])", c + 1);
        flush();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'dot_product'}");

        assertRows(execute("SELECT c FROM %s ORDER BY v ANN OF [1.1, 0.0] LIMIT 1"), row(c + 1));
    }

    // The codebook of the first segment has a centroid at or near zero in each dimension, which is the nearest one to all
    // components of the vectors in the second segment.
    @Test
    public void testUnitVectorsCompressedToZero()
    {
        setMaxBruteForceRows(0);
        for (float zero : new float[]{ 0, 1e-24f })
        {
            createTable("CREATE TABLE %s (pk int, v vector<float, 4>, PRIMARY KEY(pk))");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'dot_product'}");
            disableCompaction();
            for (int i = 0; i < CassandraOnHeapGraph.MIN_PQ_ROWS; i++)
            {
                double angle = 0.4 + 0.7 * i / CassandraOnHeapGraph.MIN_PQ_ROWS;
                float x = (float) Math.cos(angle);
                float y = (float) Math.sin(angle);
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, i % 2 == 0 ? vector(x, y, zero, zero) : vector(zero, zero, x, y));
            }
            flush();
            int firstPk = 100_000;
            for (int i = 0; i < 50; i++)
            {
                double angle = 0.01 * i;
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", firstPk + i, vector((float) -Math.cos(angle), 0f, (float) -Math.sin(angle), 0f));
            }
            flush();

            // the dot products with the first segment are negative
            String query = "SELECT pk FROM %s ORDER BY v ANN OF [-1.0, -0.1, -0.1, -0.1] LIMIT 1 WITH ann_options = {'rerank_k': ";
            assertRows(execute(query + "100}"), row(firstPk + 10));
            assertTrue(execute(query + "0}").one().getInt("pk") >= firstPk);
            // up to 0.45 with the first segment, and at least 0.52 with the second
            query = "SELECT pk FROM %s ORDER BY v ANN OF [-0.6, 0.8, 0.0, 0.0] LIMIT 1 WITH ann_options = {'rerank_k': ";
            assertTrue(execute(query + "100}").one().getInt("pk") >= firstPk);
        }
    }

    // Compression changes the length of unit vectors, so among many near the query the order by dot product of the
    // compressed vectors is wrong.
    @Test
    public void testManyUnitVectorsNearTheQuery()
    {
        // earlier versions don't record that the vectors are of unit length
        assumeTrue(version.onOrAfter(Version.EC));
        assertManyUnitVectorsNearTheQuery(false);
        // the nodes of the upper layers are compared in another way
        if (fused)
            assertManyUnitVectorsNearTheQuery(true);
    }

    private void assertManyUnitVectorsNearTheQuery(boolean hasHierarchy)
    {
        createTable("CREATE TABLE %s (pk int, v vector<float, 32>, PRIMARY KEY(pk))");
        String index = createVectorIndex("%s", "v", Map.of("similarity_function", "dot_product", "source_model", "cohere_v3"), hasHierarchy);
        disableCompaction();
        float[] topic = unitVectorNear(new float[32]);
        var vectors = new ArrayList<float[]>();
        for (int i = 0; i < 3000; i++)
        {
            vectors.add(unitVectorNear(topic));
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, vector(vectors.get(i)));
        }
        flush();
        for (var sstable : getIndexContext(index).getView().getIndexes())
        {
            var graph = ((V2VectorIndexSearcher) sstable.getSegments().get(0).getIndexSearcher()).graph;
            assertEquals(VectorCompression.CompressionType.PRODUCT_QUANTIZATION, graph.getCompression().type);
            // they are in the graph if they are fused
            assertEquals(fused, graph.getCompressedVectors() == null);
        }

        assertRecall(vectors, topic, "", 0.9);
        assertRecall(vectors, topic, " WITH ann_options = {'rerank_k': 0}", 0.6);
    }

    private void assertRecall(List<float[]> vectors, float[] topic, String options, double expected)
    {
        double recall = 0;
        int queries = 50;
        for (int i = 0; i < queries; i++)
        {
            float[] query = unitVectorNear(topic);
            UntypedResultSet rows = execute("SELECT pk FROM %s ORDER BY v ANN OF ? LIMIT 100" + options, vector(query));
            assertRowCount(rows, 100);
            var ann = rows.stream().map(row -> vectors.get(row.getInt("pk"))).collect(Collectors.toList());
            recall += computeRecall(vectors, query, ann, VectorSimilarityFunction.DOT_PRODUCT);
        }
        assertTrue("Recall is " + recall / queries + options, recall / queries >= expected);
    }

    private static float[] unitVectorNear(float[] center)
    {
        float[] vector = new float[center.length];
        for (int i = 0; i < vector.length; i++)
            vector[i] = (float) (center[i] + 0.3 * getRandom().getRandom().nextGaussian() / Math.sqrt(vector.length));
        normalize(vector);
        return vector;
    }

    private void insertUnitVectors(int firstPk, double fromDegrees, double toDegrees)
    {
        for (int i = 0; i < CassandraOnHeapGraph.MIN_PQ_ROWS; i++)
        {
            double angle = Math.toRadians(fromDegrees + (toDegrees - fromDegrees) * i / CassandraOnHeapGraph.MIN_PQ_ROWS);
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", firstPk + i, vector((float) Math.cos(angle), (float) Math.sin(angle)));
        }
    }

    private void assertLongVectorsFound()
    {
        assertRows(execute("SELECT pk FROM %s ORDER BY v ANN OF [1.0, 1.0] LIMIT 5"),
                   row(LONG_VECTORS_PK + 9),
                   row(LONG_VECTORS_PK + 8),
                   row(LONG_VECTORS_PK + 7),
                   row(LONG_VECTORS_PK + 6),
                   row(LONG_VECTORS_PK + 5));
    }

    private static float[] create2DVector() {
        var R = getRandom();
        // these need to NOT be unit vectors to test the difference between DP and cosine
        return new float[] { R.nextFloatBetween(-100, 100), R.nextFloatBetween(-100, 100) };
    }
}
