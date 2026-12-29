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

package org.apache.cassandra.index.json.query;

import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.EscapedPaths;
import org.apache.cassandra.index.json.text.TextQuery;

/**
 * The order of a sorted query by a path, the score of a text search or the similarity to a vector.
 * For a path or a text search, ties are broken by the token and the primary key.
 */
public final class SortOrder
{
    public static final int MAX_CANDIDATES = 1000;

    @Nullable
    private final String path;
    private final boolean isDescending;
    @Nullable
    private final TextQuery search;
    @Nullable
    private final float[] vector;
    private final int candidates;

    /**
     * @param path in the form of {@link EscapedPaths}
     */
    public SortOrder(String path, boolean isDescending)
    {
        this(path, isDescending, null, null, 0);
    }

    /**
     * The order by the score of a search.
     */
    SortOrder(TextQuery search)
    {
        this(null, false, search, null, 0);
    }

    /**
     * The order by the similarity to a vector.
     *
     * @param candidates see {@link #candidates}
     */
    SortOrder(float[] vector, int candidates)
    {
        this(null, false, null, vector, candidates);
    }

    private SortOrder(@Nullable String path, boolean isDescending, @Nullable TextQuery search, @Nullable float[] vector, int candidates)
    {
        this.path = path;
        this.isDescending = isDescending;
        this.search = search;
        this.vector = vector;
        this.candidates = candidates;
    }

    /**
     * @return whether the order is that of a path, and not of a score
     */
    public boolean isByPath()
    {
        return path != null;
    }

    /**
     * @return the search whose score is the order, or {@code null} for another order
     */
    @Nullable
    public TextQuery search()
    {
        return search;
    }

    /**
     * @return the vector whose similarity is the order, or {@code null} for another order. Must not be changed
     */
    @Nullable
    public float[] vector()
    {
        return vector;
    }

    /**
     * The rerank_k option of the ANN search.
     *
     * @return 0 if the query leaves it to the node
     */
    public int candidates()
    {
        return candidates;
    }

    /**
     * @return the path in the form of {@link EscapedPaths}
     */
    public String path()
    {
        if (path == null)
            throw new IllegalStateException("A search has no path to sort by");
        return path;
    }

    /**
     * @return whether the sort keys are descending. Those of a score are ascending
     */
    public boolean isDescending()
    {
        return isDescending;
    }
}
