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
package org.apache.cassandra.index.sai.disk.vector;

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.graph.similarity.SearchScoreProvider;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;

import static org.assertj.core.api.Assertions.assertThat;

public class RerankCandidatesTest
{
    @Test
    public void testCandidatesAtCutoff() throws Exception
    {
        var vectors = new ConcurrentVectorValues(2);
        var types = VectorizationProvider.getInstance().getVectorTypeSupport();
        List<Integer> candidates = new ArrayList<>();
        List<Integer> compared = new ArrayList<>();
        try (var builder = new GraphIndexBuilder(vectors, VectorSimilarityFunction.COSINE, 8, 16, 1.2f, 1.4f, false))
        {
            for (int i = 0; i < 5; i++)
            {
                var vector = types.createFloatVector(new float[]{ i, 1 });
                vectors.add(i, vector);
                builder.addGraphNode(i, vector);
            }
            try (GraphSearcher searcher = new GraphSearcher(builder.getGraph())
            {
                @Override
                public void searchOneLayer(SearchScoreProvider scores, int k, float threshold, int level, Bits accept)
                {
                    super.searchOneLayer(scores, k, threshold, level, accept);
                    if (level == 0)
                    {
                        assertThat(compared).isEmpty();
                        approximateResults().foreach((node, score) -> candidates.add(node));
                    }
                }
            })
            {
                ScoreFunction.ApproximateScoreFunction approximate = node -> node / 4f;
                ScoreFunction.ExactScoreFunction exact = node -> {
                    compared.add(node);
                    return 1;
                };
                searcher.search(new DefaultSearchScoreProvider(approximate, exact), 2, 5, 0, 0.5f, Bits.ALL);
                assertThat(candidates).containsExactlyInAnyOrder(0, 1, 2, 3, 4);
                assertThat(compared).containsExactlyInAnyOrder(2, 3, 4);
                compared.clear();
                candidates.clear();
                searcher.resume(1, 5);
                assertThat(candidates).contains(0, 1);
                assertThat(compared).containsExactlyInAnyOrder(0, 1);
            }
        }
    }
}
