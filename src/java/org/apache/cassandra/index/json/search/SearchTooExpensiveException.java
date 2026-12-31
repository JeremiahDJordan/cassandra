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

package org.apache.cassandra.index.json.search;

import com.codahale.metrics.Counter;

import org.apache.cassandra.exceptions.RequestFailureReason;

/**
 * A search would take more work on a node than one search may.
 */
public class SearchTooExpensiveException extends RefusedSearchException
{
    private final boolean isLate;

    public SearchTooExpensiveException(String message)
    {
        this(message, false);
    }

    /**
     * @param isLate whether the search has taken most of its time, and not all of the work that it may take
     */
    SearchTooExpensiveException(String message, boolean isLate)
    {
        super(message);
        this.isLate = isLate;
    }

    @Override
    public RequestFailureReason getReason()
    {
        return RequestFailureReason.INDEX_SEARCH_TOO_EXPENSIVE;
    }

    @Override
    protected Counter metric()
    {
        return isLate ? JsonSearchMetrics.endedLate : JsonSearchMetrics.endedByLimit;
    }
}
