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

package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.plan.KeyFilter;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.service.reads.sorted.RowKey;

/**
 * The filter of a JSON expression in the plan of a search for the nearest vectors.
 */
final class JsonKeyFilter implements KeyFilter
{
    private final FilteredKeys filtered;
    private final PrimaryKey.Factory factory;
    private final ClusteringComparator comparator;
    /** Negative before it is asked for, as the estimate can read many rows. */
    private long expectedRows = -1;

    JsonKeyFilter(FilteredKeys filtered, PrimaryKey.Factory factory, ClusteringComparator comparator)
    {
        this.filtered = filtered;
        this.factory = factory;
        this.comparator = comparator;
    }

    @Override
    public long expectedRows()
    {
        if (expectedRows < 0)
        {
            try
            {
                // an estimate of 0 doesn't mean that there are none
                expectedRows = Math.max(1, filtered.expected());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
        return expectedRows;
    }

    @Override
    public KeyRangeIterator keys()
    {
        return new Keys(expectedRows());
    }

    @Override
    public <T extends PrimaryKey> List<T> retain(List<T> keys)
    {
        List<RowKey> rows = new ArrayList<>(keys.size());
        for (T key : keys)
            rows.add(RowKey.of(key.partitionKey(), key.clustering(), comparator));
        // several sstables can have the same row
        List<RowKey> sorted = new ArrayList<>(new TreeSet<>(rows));
        Set<RowKey> matching;
        try
        {
            matching = new HashSet<>(filtered.retain(sorted));
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        List<T> retained = new ArrayList<>(matching.size());
        for (int i = 0; i < rows.size(); i++)
        {
            if (matching.contains(rows.get(i)))
                retained.add(keys.get(i));
        }
        return retained;
    }

    @Override
    public void close()
    {
        filtered.close();
    }

    private final class Keys extends KeyRangeIterator
    {
        /** After a skip to it. */
        private PrimaryKey skipped;

        private Keys(long expected)
        {
            super(factory.createTokenOnly(DatabaseDescriptor.getPartitioner().getMinimumToken()), factory.createTokenOnly(DatabaseDescriptor.getPartitioner().getMaximumToken()), expected);
        }

        @Override
        protected void performSkipTo(PrimaryKey nextKey)
        {
            skipped = nextKey;
        }

        @Override
        protected PrimaryKey computeNext()
        {
            try
            {
                for (RowKey key = filtered.next(); key != null; key = filtered.next())
                {
                    PrimaryKey next = factory.create(key.partitionKey, key.clustering(comparator));
                    if (skipped == null || next.compareTo(skipped) >= 0)
                        return next;
                }
                return endOfData();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public void close()
        {
        }
    }
}
