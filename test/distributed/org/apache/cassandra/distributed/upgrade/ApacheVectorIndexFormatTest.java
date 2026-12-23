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


package org.apache.cassandra.distributed.upgrade;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;

import org.junit.Test;

import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_TEST_LAST_VALID_SEGMENTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_ENABLE_NVQ;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The vector indexes of {@link ApacheIndexFormatTest}.
 */
public class ApacheVectorIndexFormatTest extends ApacheIndexFormatTestBase
{
    private static final String VECTORS = "vectors";
    private static final int VECTOR_ROWS = 6000;
    private static final int VECTOR_DIMENSION = 16;
    private static final int VECTOR_SEGMENT_ROWS = 1500;

    @Test
    public void testVectorIndexes() throws Throwable
    {
        Random random = new Random(42);
        float[][] vectors = new float[VECTOR_ROWS][VECTOR_DIMENSION];
        // vectors of other lengths than 1, for the dot product
        float[][] products = new float[VECTOR_ROWS][VECTOR_DIMENSION];
        for (int pk = 0; pk < VECTOR_ROWS; pk++)
        {
            for (int d = 0; d < VECTOR_DIMENSION; d++)
            {
                vectors[pk][d] = random.nextFloat();
                products[pk][d] = 1 + 4 * random.nextFloat();
            }
            // rows sharing a vector
            if (pk % 10 == 5)
                vectors[pk] = vectors[pk - 1];
        }

        // segments of more and fewer vectors than Apache compresses (1024), and NVQ enabled for our formats
        try (WithProperties properties = new WithProperties().set(SAI_TEST_LAST_VALID_SEGMENTS, VECTOR_SEGMENT_ROWS)
                                                             .set(SAI_VECTOR_ENABLE_NVQ, true))
        {
            Path files = writeInApacheFormat(ApacheVectorIndexFormatTest::createVectorSchema, node -> {
                for (int pk = 0; pk < VECTOR_ROWS; pk++)
                {
                    String s = pk % 2 == 0 ? "'a'" : "'b'";
                    // a live row without vectors
                    if (pk % 10 == 7)
                        node.executeInternal(withKeyspace("INSERT INTO %s.vectors (pk, s) VALUES (" + pk + ", " + s + ')'));
                    else
                        node.executeInternal(withKeyspace("INSERT INTO %s.vectors (pk, s, v, p) VALUES (" + pk + ", " + s + ", " +
                                                          vectorLiteral(vectors[pk]) + ", " + vectorLiteral(products[pk]) + ')'));
                    // a row without live data, which Apache's row ids leave out
                    if (pk % 10 == 3)
                        node.executeInternal(withKeyspace("DELETE FROM %s.vectors WHERE pk = " + pk));
                    // the files Apache loads are those of a compaction of two sstables
                    if (pk == VECTOR_ROWS / 2)
                        node.flush(KEYSPACE);
                }
                node.flush(KEYSPACE);
                node.forceCompact(KEYSPACE, VECTORS);
                // the files of the compacted sstables are gone before the table's files are copied
                node.runOnInstance(() -> LifecycleTransaction.waitForDeletions());
            }, VECTORS);

            loadOnApache(files, ApacheVectorIndexFormatTest::createVectorSchema, (cluster, node, tableDirs) -> {
                for (int pk = 0; pk < VECTOR_ROWS; pk += 97)
                {
                    String query = vectorLiteral(vectors[pk]);
                    // each live row with a vector is its own nearest neighbour, or that of the row sharing its vector
                    Object[][] rows = node.executeInternal(withKeyspace("SELECT pk FROM %s.vectors ORDER BY v ANN OF " + query + " LIMIT 10"));
                    assertThat(pks(rows)).hasSize(10).doesNotHaveDuplicates().noneMatch(key -> (int) key % 10 == 3 || (int) key % 10 == 7);
                    if (pk % 10 != 3 && pk % 10 != 7)
                        assertThat(rows[0][0]).as("nearest to the vector of %d", pk).isIn(pk, pk % 10 == 4 ? pk + 1 : pk % 10 == 5 ? pk - 1 : pk);
                    // both rows sharing a vector
                    if (pk % 10 == 4 || pk % 10 == 5)
                        assertThat(pks(rows)).contains(pk, pk % 10 == 4 ? pk + 1 : pk - 1);

                    rows = node.executeInternal(withKeyspace("SELECT pk FROM %s.vectors WHERE s = 'a' ORDER BY v ANN OF " + query + " LIMIT 10"));
                    assertThat(pks(rows)).hasSize(10).doesNotHaveDuplicates().allMatch(key -> (int) key % 2 == 0);
                    if (pk % 2 == 0)
                        assertThat(rows[0][0]).as("nearest even row to the vector of %d", pk).isEqualTo(pk);

                    // the first row by dot product is among the ten that are
                    float[] product = products[pk];
                    rows = node.executeInternal(withKeyspace("SELECT pk FROM %s.vectors ORDER BY p ANN OF " + vectorLiteral(product) + " LIMIT 10"));
                    List<Integer> candidates = new ArrayList<>();
                    for (int key = 0; key < VECTOR_ROWS; key++)
                    {
                        if (key % 10 != 3 && key % 10 != 7)
                            candidates.add(key);
                    }
                    candidates.sort((x, y) -> Float.compare(dot(products[y], product), dot(products[x], product)));
                    List<Object> best = new ArrayList<>(candidates.subList(0, Math.min(10, candidates.size())));
                    assertThat(pks(rows)).hasSize(10).doesNotHaveDuplicates().noneMatch(key -> (int) key % 10 == 3 || (int) key % 10 == 7);
                    assertThat(rows[0][0]).as("first by dot product with the vector of %d", pk).isIn(best);
                }
            }, VECTORS);
        }
    }

    private static void createVectorSchema(Consumer<String> schemaChange)
    {
        schemaChange.accept(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
        schemaChange.accept(withKeyspace("CREATE TABLE %s.vectors (pk int PRIMARY KEY, s text, v vector<float, " + VECTOR_DIMENSION + ">, " +
                                         "p vector<float, " + VECTOR_DIMENSION + ">)"));
        schemaChange.accept(withKeyspace("CREATE INDEX vectors_s ON %s.vectors (s) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX vectors_v ON %s.vectors (v) USING 'sai'"));
        schemaChange.accept(withKeyspace("CREATE INDEX vectors_p ON %s.vectors (p) USING 'sai' WITH OPTIONS = {'similarity_function': 'dot_product'}"));
    }

    private static float dot(float[] x, float[] y)
    {
        float product = 0;
        for (int d = 0; d < x.length; d++)
            product += x[d] * y[d];
        return product;
    }

    private static String vectorLiteral(float[] vector)
    {
        StringBuilder literal = new StringBuilder("[");
        for (int d = 0; d < vector.length; d++)
            literal.append(d == 0 ? "" : ", ").append(vector[d]);
        return literal.append(']').toString();
    }
}
