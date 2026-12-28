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

import java.io.IOException;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.SortedEntries;

/**
 * Sets how a node searches in few rows.
 */
public final class NarrowSearches
{
    private NarrowSearches()
    {
    }

    /**
     * It reads the rows as soon as a word matches.
     */
    public static void readRows()
    {
        NarrowSearch.maxWords = 0;
    }

    public static void maxWords(int words)
    {
        NarrowSearch.maxWords = words;
    }

    public static void reset()
    {
        NarrowSearch.maxWords = Integer.MAX_VALUE;
    }

    /**
     * @return the rows nearest to a vector if few are left in the partitions by the filter, else {@code null}
     */
    @Nullable
    public static SortedEntries nearestOfFewRows(AbstractJsonIndex index, PartitionRangeReadCommand command, List<AbstractBounds<PartitionPosition>> partitions) throws IOException
    {
        return new NarrowSearch(index, command, AbstractJsonIndex.expression(command), new PageLimit(Long.MAX_VALUE, 0)).nearestOfFewRows(partitions, null, command.limits().count());
    }
}
