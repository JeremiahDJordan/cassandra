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
package org.apache.cassandra.index.json.text;

import java.io.IOException;
import javax.annotation.Nullable;

/**
 * One segment, on disk or in memory, that can rank its rows for a search.
 */
public interface RankedSegment
{
    /**
     * @param filter {@code null} to take every row
     * @param after {@code null} for the first page
     * @param worst shared with the other segments of the search
     * @return the best rows, at most {@code limit}, without those that can't be in the answer any more
     */
    ScoredRows best(int limit, @Nullable RowFilter filter, @Nullable After after, WorstScore worst, SearchLimit work)
    throws IOException;
}
