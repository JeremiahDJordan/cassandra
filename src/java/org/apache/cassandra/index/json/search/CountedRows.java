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

import java.io.Closeable;

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.schema.TableMetadata;

/**
 * The rows that a replica finds for a request. Together they are one read for the metrics and limits of the table. As in other searches of an index, a row that was read and
 * doesn't match isn't one of them.
 */
final class CountedRows implements Closeable
{
    private final UnfilteredPartitionIterator counted;
    private UnfilteredRowIterator next;

    /**
     * @param command for which the rows are read
     */
    CountedRows(ReadCommand command)
    {
        counted = command.countAsRead(new AbstractUnfilteredPartitionIterator()
        {
            @Override
            public TableMetadata metadata()
            {
                return command.metadata();
            }

            @Override
            public boolean hasNext()
            {
                return next != null;
            }

            @Override
            public UnfilteredRowIterator next()
            {
                UnfilteredRowIterator partition = next;
                next = null;
                return partition;
            }
        });
    }

    void count(ImmutableBTreePartition partition)
    {
        count(partition.unfilteredIterator());
    }

    /**
     * @param partition of a hit, whose read has the markers of a deleted range around the row as well, for each row of the range again
     */
    void countHit(ImmutableBTreePartition partition)
    {
        count(Transformation.apply(partition.unfilteredIterator(), new Transformation<>()
        {
            @Override
            protected RangeTombstoneMarker applyToMarker(RangeTombstoneMarker marker)
            {
                return null;
            }
        }));
    }

    private void count(UnfilteredRowIterator partition)
    {
        next = partition;
        try (UnfilteredRowIterator rows = counted.next())
        {
            while (rows.hasNext())
                rows.next();
        }
    }

    @Override
    public void close()
    {
        counted.close();
    }
}
