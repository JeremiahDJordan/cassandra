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

package org.apache.cassandra.index.sai.plan;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;

/**
 * The candidates of a top-K query that pass its {@link KeyFilter}, which are tested in batches before their rows are read.
 */
public final class FilteredCandidates
{
    private static final int MIN_BATCH_SIZE = 16;
    private static final int MAX_BATCH_SIZE = 1024;

    private final IntFunction<PrimaryKeyWithSortKey> candidates;
    @Nullable
    private final KeyFilter filter;
    private final int limit;
    /** Rather too few, as the filter expects rather too many rows. */
    private final double candidatesPerMatch;
    private final ArrayDeque<PrimaryKeyWithSortKey> retained = new ArrayDeque<>();
    private int retainedCount;

    /**
     * @param candidates in the order of the query, {@code null} after the last one. Each call tells how many candidates
     * are needed at least, with the one that it gives.
     * @param filter {@code null} to let all candidates through
     */
    FilteredCandidates(IntFunction<PrimaryKeyWithSortKey> candidates, @Nullable KeyFilter filter, long tableRows, int limit)
    {
        this.candidates = candidates;
        this.filter = filter;
        this.limit = limit;
        this.candidatesPerMatch = filter == null ? 1 : Math.max(1, (double) tableRows / Math.max(1, filter.expectedRows()));
    }

    /**
     * @param needed how many candidates are needed at least, with this one
     * @return the next candidate, or {@code null} if there are no more
     */
    @Nullable
    public PrimaryKeyWithSortKey next(int needed)
    {
        if (filter == null)
            return candidates.apply(needed);

        while (retained.isEmpty())
        {
            // As many as are likely to have the rows that are missing. Rows that are read can still turn out not to match.
            double missing = Math.max(1, limit - retainedCount);
            int count = (int) Math.min(MAX_BATCH_SIZE, Math.max(MIN_BATCH_SIZE, missing * candidatesPerMatch));
            List<PrimaryKeyWithSortKey> batch = new ArrayList<>(count);
            PrimaryKeyWithSortKey candidate;
            while (batch.size() < count && (candidate = candidates.apply(count - batch.size())) != null)
                batch.add(candidate);
            if (batch.isEmpty())
                return null;
            retained.addAll(filter.retain(batch));
            retainedCount += retained.size();
        }
        return retained.poll();
    }
}
