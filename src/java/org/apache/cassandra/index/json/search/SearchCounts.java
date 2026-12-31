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

/**
 * What a search on this node has done until its end. A sorted query has one for each request to the node.
 */
public final class SearchCounts
{
    public final long elapsedNanos;
    public final int sstables;
    /** Also those that were deleted since the index had them, and those that were read ahead. */
    public final long rowsRead;
    public final long rowsFound;
    /** The work of the search, see {@link PageLimit}. */
    public final long steps;
    public final boolean isTimedOut;

    public SearchCounts(long elapsedNanos, int sstables, long rowsRead, long rowsFound, long steps, boolean isTimedOut)
    {
        this.elapsedNanos = elapsedNanos;
        this.sstables = sstables;
        this.rowsRead = rowsRead;
        this.rowsFound = rowsFound;
        this.steps = steps;
        this.isTimedOut = isTimedOut;
    }
}
