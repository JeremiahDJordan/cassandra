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

import java.util.PriorityQueue;

/**
 * Keeps an ANN query from comparing the full vectors of as many rows in each segment as an index with a single segment compares in all.
 * The segments are searched one after the other. A row isn't reranked in the first search of a segment if enough rows with a higher
 * approximate score were reranked in the segments before. Enough are as many as an index with a single segment would rerank, and at least
 * twice the LIMIT and {@link #MIN_ROWS}.
 * <p>
 * This is an approximation. The rows that are counted can turn out to be deleted, replaced, or refused by another restriction.
 */
public class RerankFloor
{
    /** The approximate scores of fewer rows say too little about the exact ones. */
    private static final int MIN_ROWS = 20;

    private final int rows;
    private final PriorityQueue<Float> best = new PriorityQueue<>();

    /**
     * @param limit the number of rows that the query wants
     * @param rerankK how many rows an index with a single segment would rerank for it
     */
    public RerankFloor(int limit, int rerankK)
    {
        this.rows = (int) Math.min(Integer.MAX_VALUE, Math.max(MIN_ROWS, Math.max(2L * limit, rerankK)));
    }

    /**
     * @return the approximate score that a row needs to be reranked, 0 as long as there is no floor
     */
    public float get()
    {
        return best.size() < rows ? 0 : best.peek();
    }

    /**
     * @param score the approximate score of a row that was reranked
     */
    public void add(float score)
    {
        if (best.size() == rows)
        {
            if (score <= best.peek())
                return;
            best.poll();
        }
        best.add(score);
    }
}
