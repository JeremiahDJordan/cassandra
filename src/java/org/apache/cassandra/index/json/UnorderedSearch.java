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
package org.apache.cassandra.index.json;

import java.io.Closeable;
import java.io.IOException;
import java.util.OptionalLong;
import javax.annotation.Nullable;

import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.index.json.search.PageLimit;

/**
 * A query without an order in one view of an index. For one thread.
 */
public interface UnorderedSearch extends Closeable
{
    /**
     * Called once at most.
     *
     * @param ofCount work of a count before the rows, if that takes less for both, {@code null} if nobody asks for {@link #count} later
     * @return the rows that may match, in the order of their keys
     */
    UnfilteredPartitionIterator rows(@Nullable PageLimit ofCount) throws IOException;

    /**
     * Doesn't change what {@link #rows} gives.
     *
     * @param work of the count alone
     * @return the exact number of rows that match, empty if only all rows tell
     */
    OptionalLong count(PageLimit work);

    @Override
    void close();
}
