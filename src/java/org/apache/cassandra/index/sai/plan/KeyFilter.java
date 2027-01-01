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

import java.util.List;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.CassandraException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.Closeable;

/**
 * The custom expression of a top-K query, on another index of the table. That index gives the keys of the rows that may match, and the expression tests each row that is read.
 */
public interface KeyFilter extends Closeable
{
    /**
     * An index that can filter the rows of a top-K query.
     */
    interface Source
    {
        /**
         * @param ranges of the query, sorted and without overlaps
         * @param isInRanges whether an SSTable in them can have rows that this node is asked for
         * @param nowInSec the time of the query
         * @return {@code null} if the expression lets all rows with the indexed column through
         */
        @Nullable
        KeyFilter keyFilter(RowFilter.CustomExpression expression, List<AbstractBounds<PartitionPosition>> ranges, Predicate<SSTableReader> isInRanges, PrimaryKey.Factory keys, long nowInSec, QueryContext context);

        /**
         * @return the failure of a query with this filter, as the client gets it
         */
        CassandraException explainFailure(ReadFailureException failure, ReadCommand command);

        /**
         * @return the rows, whose failures are explained as well
         */
        PartitionIterator explainFailures(PartitionIterator rows, ReadCommand command);
    }

    /**
     * @return about how many rows match, rather too many
     */
    long expectedRows();

    /**
     * To be called once. The iterator is closed with the filter.
     *
     * @return the keys of the rows that may match
     */
    KeyRangeIterator keys();

    /**
     * @param keys of rows, in any order
     * @return those whose rows may match, in the same order
     */
    <T extends PrimaryKey> List<T> retain(List<T> keys);

    @Override
    void close();
}
