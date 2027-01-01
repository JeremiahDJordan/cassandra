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

import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.IndexMetadata;

/**
 * The order of a sorted read, by which each replica and the coordinator give a row the same place.
 */
public interface SortedOrder
{
    /**
     * @return where the row is, by the values that it has at the given time, or {@code null} if this order leaves it out
     */
    @Nullable
    SortedPlace place(RowKey key, Row row, long nowInSec);

    /**
     * @throws RuntimeException if no row can have this place
     */
    void validate(SortedPlace place);

    /**
     * @return the index by which the rows are ordered
     */
    IndexMetadata index();

    default Comparator<SortedPlace> comparator()
    {
        return SortedPlace.comparator(false);
    }

    /**
     * @param ranges of the rows that the node is asked for
     * @return the order for the request to this node, which can have more of what the index has found out on the node
     */
    default SortedOrder forReplica(InetAddressAndPort node, List<AbstractBounds<PartitionPosition>> ranges)
    {
        return this;
    }

    /**
     * Writes what the replicas need for this order beside the query. They read it with {@code Index.QueryPlan#sortedOrder}.
     */
    default void serialize(DataOutputPlus out) throws IOException
    {
    }

    /**
     * @return 0 if the query says it all
     */
    default int serializedSize()
    {
        return 0;
    }

    /**
     * @return how many of the slots for {@link RankedReads} a search takes, 0 if it runs as other reads do
     */
    default int slots()
    {
        return 0;
    }

    /**
     * @return whether the search of the index is a read of the table by itself, so that its rows are in the metrics and limits already
     */
    default boolean countsRows()
    {
        return false;
    }

    /**
     * @return the row as the client gets it
     */
    default FilteredPartition result(SortedPlace place, FilteredPartition row)
    {
        return row;
    }
}
