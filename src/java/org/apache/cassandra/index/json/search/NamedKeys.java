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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.json.AbstractJsonIndex;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.service.reads.sorted.RowKey;

/**
 * The keys that a filter names, whose rows are read, among those that an index finds for the rest of the filter. A statement has at most 64 KB, so it can't
 * name more than some thousand keys.
 */
final class NamedKeys implements RowKey.Source
{
    private final PartitionRangeReadCommand command;
    private final JsonExpression expression;
    private final SearchLimit work;
    private final FilteredKeys others;
    /** Ascending. */
    private final List<RowKey> named;
    private int position;
    @Nullable
    private RowKey nextOther;
    private boolean areOthersOver;

    private NamedKeys(PartitionRangeReadCommand command, JsonExpression expression, SearchLimit work, FilteredKeys others, List<RowKey> named)
    {
        this.command = command;
        this.expression = expression;
        this.work = work;
        this.others = others;
        this.named = named;
    }

    /**
     * @param ranges sorted and without overlaps
     * @param replicated as for {@link AbstractJsonIndex#statistics}
     * @return the keys of the rows on this node that the filter may keep. One that the filter names is there only if its row matches, or if the rest of the
     * filter finds it
     */
    static RowKey.Source filteredKeys(AbstractJsonIndex index, PartitionRangeReadCommand command, JsonExpression expression,
                                     List<AbstractBounds<PartitionPosition>> ranges, @Nullable ReplicatedRanges replicated, SearchLimit work)
    {
        Set<ByteBuffer> ids = new LinkedHashSet<>();
        JsonExpression rest = expression.withoutNamedKeys(ids);
        if (rest == expression)
            return index.filteredKeys(expression, ranges, replicated, work);

        List<RowKey> named = new ArrayList<>(ids.size());
        for (ByteBuffer id : ids)
        {
            DecoratedKey key = command.metadata().partitioner.decorateKey(id.duplicate());
            if (RowKey.rangeOf(ranges, key) >= 0)
                named.add(RowKey.of(key));
        }
        Collections.sort(named);
        return new NamedKeys(command, expression, work, index.filteredKeys(rest, ranges, replicated, work), named);
    }

    /**
     * Those that the filter names aren't among them, as they can't make a proof out of an estimate.
     */
    @Override
    public long expected() throws IOException
    {
        return others.expected();
    }

    @Nullable
    @Override
    public RowKey next() throws IOException
    {
        while (true)
        {
            if (nextOther == null && !areOthersOver)
            {
                nextOther = others.next();
                areOthersOver = nextOther == null;
            }
            RowKey nextNamed = position < named.size() ? named.get(position) : null;
            if (nextNamed == null || (nextOther != null && nextOther.compareTo(nextNamed) <= 0))
            {
                RowKey key = nextOther;
                nextOther = null;
                if (key != null && key.equals(nextNamed))
                    position++;
                return key;
            }
            position++;
            if (isMatch(nextNamed))
                return nextNamed;
        }
    }

    private boolean isMatch(RowKey key)
    {
        work.spend(SearchSteps.ROW_READ);
        ImmutableBTreePartition partition = work.read(ReplicaSearch.readByKey(command, key));
        Row row = partition.getRow(key.clustering(command.metadata().comparator));
        return row != null && expression.isSatisfiedBy(key.partitionKey, row, command.nowInSec(), null, work);
    }

    @Override
    public void close()
    {
        others.close();
    }
}
