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
package org.apache.cassandra.service.reads.sorted;

import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;

/**
 * The rows of a search that knows their places already, each as a partition of its own. They come in order, but a row that moved during the search can come later. As many
 * as were asked for are the first ones.
 */
public interface PlacedRows extends UnfilteredPartitionIterator
{
    /**
     * @return that of the last row that was given
     */
    SortedPlace place();

    /**
     * @return how many rows were read beside those that were given
     */
    long rowsLeftOut();

    /**
     * Called after the last row that the answer gives, for {@link org.apache.cassandra.db.SortedReadCommand#wantsTotal}.
     *
     * @return how many rows match, with those that aren't given: one number for token ranges, or one for each named partition
     */
    default long[] totals()
    {
        throw new UnsupportedOperationException();
    }
}
