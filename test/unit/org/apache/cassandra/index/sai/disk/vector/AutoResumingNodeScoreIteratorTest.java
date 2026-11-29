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

import org.junit.Test;
import org.mockito.Mockito;

import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.SearchResult;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class AutoResumingNodeScoreIteratorTest
{
    @Test
    public void testResumeStopsAtTimeout()
    {
        GraphSearcher searcher = Mockito.mock(GraphSearcher.class);
        QueryContext context = Mockito.mock(QueryContext.class);
        Mockito.doThrow(new AbortedOperationException()).when(context).checkpoint();
        SearchResult first = new SearchResult(new SearchResult.NodeScore[]{ new SearchResult.NodeScore(1, 0.5f) }, 1, 1, 1, 1, 0f);
        AutoResumingNodeScoreIterator iterator = new AutoResumingNodeScoreIterator(searcher,
                                                                                   Mockito.mock(GraphSearcherAccessManager.class),
                                                                                   first,
                                                                                   context,
                                                                                   Mockito.mock(ColumnQueryMetrics.VectorIndexMetrics.class),
                                                                                   visited -> {},
                                                                                   10,
                                                                                   10,
                                                                                   true,
                                                                                   "test");

        assertThat(iterator.next().node).isEqualTo(1);
        assertThatThrownBy(iterator::hasNext).isInstanceOf(AbortedOperationException.class);
        Mockito.verify(searcher, Mockito.never()).resume(Mockito.anyInt(), Mockito.anyInt());
    }
}
