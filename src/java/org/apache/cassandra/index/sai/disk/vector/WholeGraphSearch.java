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

import org.apache.cassandra.index.sai.plan.Orderer;

import static java.lang.Math.min;

/**
 * Decides whether an ANN collector of the keys matching the WHERE clause of a query stops taking keys to search its
 * whole graph, leaving the rows that don't match the keys to the post-filter of the query, and sizes that search.
 */
public final class WholeGraphSearch
{
    // a row read and post-filtered after a search of the whole graph costs about as much as this many key lookups
    private static final int LOOKUPS_PER_POST_FILTERED_ROW = 16;
    // so that the matching rows of a few wide partitions don't pass for the selectivity of the keys
    private static final int MIN_MATCHING_PARTITIONS = 128;

    private WholeGraphSearch()
    {
    }

    /**
     * Whether looking up the keys still to come costs more than the extra rows a search of the whole graph reads, about
     * limit / selectivity rows.
     *
     * @param matchingPartitions the partitions with rows matched by the keys so far, counted up to the minimum
     * @param lookupsLeft the number of keys still to come that the collector looks up
     * @param selectivity the share of the rows covered so far that the keys match
     */
    public static boolean pays(int matchingPartitions, double lookupsLeft, double selectivity, int limit)
    {
        return matchingPartitions >= MIN_MATCHING_PARTITIONS
               && lookupsLeft * selectivity > (double) limit * LOOKUPS_PER_POST_FILTERED_ROW;
    }

    /**
     * Whether the collector still counts the partitions of the rows it matches.
     */
    public static boolean countsPartitions(int matchingPartitions)
    {
        return matchingPartitions < MIN_MATCHING_PARTITIONS;
    }

    /**
     * @return the limit of a search of the whole graph that finds about {@code limit} rows of the given selectivity,
     * but no more than an explicit rerank_k, which the search needs to be at least its limit
     */
    public static int searchLimit(Orderer orderer, int limit, double selectivity, int graphSize)
    {
        int searchLimit = (int) min(Math.ceil(limit / selectivity), graphSize);
        Integer explicitRerankK = orderer.explicitRerankK();
        return explicitRerankK != null && explicitRerankK > 0 ? min(searchLimit, explicitRerankK) : searchLimit;
    }
}
