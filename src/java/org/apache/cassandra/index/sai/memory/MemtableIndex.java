/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.memory;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.vector.VectorMemtableIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.utils.MemtableOrdering;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.OpOrder;

public interface MemtableIndex extends MemtableOrdering
{
    Memtable getMemtable();

    long writeCount();

    long estimatedOnHeapMemoryUsed();

    long estimatedOffHeapMemoryUsed();

    boolean isEmpty();

    // Returns the minimum indexed term in the combined memory indexes.
    // This can be null if the indexed memtable was empty. Users of the
    // {@code MemtableIndex} requiring a non-null minimum term should
    // use the {@link MemtableIndex#isEmpty} method.
    // Note: Individual index shards can return null here if the index
    // didn't receive any terms within the token range of the shard
    @Nullable
    ByteBuffer getMinTerm();

    // Returns the maximum indexed term in the combined memory indexes.
    // This can be null if the indexed memtable was empty. Users of the
    // {@code MemtableIndex} requiring a non-null maximum term should
    // use the {@link MemtableIndex#isEmpty} method.
    // Note: Individual index shards can return null here if the index
    // didn't receive any terms within the token range of the shard
    @Nullable
    ByteBuffer getMaxTerm();

    void index(DecoratedKey key, Clustering clustering, ByteBuffer value, Memtable memtable, OpOrder.Group opGroup);

    /**
     * Indexes the value of the given row, warning the client if it isn't (fully) indexed and is live in that row.
     */
    default void index(DecoratedKey key, Clustering clustering, ByteBuffer value, Memtable memtable, OpOrder.Group opGroup, Row row)
    {
        index(key, clustering, value, memtable, opGroup);
    }

    void update(DecoratedKey key, Clustering clustering, ByteBuffer oldValue, ByteBuffer newValue, Memtable memtable, OpOrder.Group opGroup);
    void update(DecoratedKey key, Clustering clustering, Iterator<ByteBuffer> oldValues, Iterator<ByteBuffer> newValues, Memtable memtable, OpOrder.Group opGroup);

    /**
     * Updates the value of the given new row, warning the client if the new value isn't (fully) indexed and is live in
     * that row.
     */
    default void update(DecoratedKey key, Clustering clustering, ByteBuffer oldValue, ByteBuffer newValue, Memtable memtable, OpOrder.Group opGroup, Row newRow)
    {
        update(key, clustering, oldValue, newValue, memtable, opGroup);
    }

    /**
     * Updates the values of the given new row, warning the client if a new value isn't (fully) indexed and is live in
     * that row.
     */
    default void update(DecoratedKey key, Clustering clustering, Iterator<ByteBuffer> oldValues, Iterator<ByteBuffer> newValues, Memtable memtable, OpOrder.Group opGroup, Row newRow)
    {
        update(key, clustering, oldValues, newValues, memtable, opGroup);
    }

    /** Removes a value the memtable no longer holds for a row (see {@link IndexContext#removeRowData}); not a write. */
    default void remove(DecoratedKey key, Clustering clustering, ByteBuffer oldValue, Memtable memtable, OpOrder.Group opGroup)
    {
        update(key, clustering, oldValue, null, memtable, opGroup);
    }

    /** Removes values the memtable no longer holds for a row (see {@link IndexContext#removeRowData}); not a write. */
    default void remove(DecoratedKey key, Clustering clustering, Iterator<ByteBuffer> oldValues, Memtable memtable, OpOrder.Group opGroup)
    {
        update(key, clustering, oldValues, Collections.emptyIterator(), memtable, opGroup);
    }

    KeyRangeIterator search(QueryContext queryContext, Expression expression, AbstractBounds<PartitionPosition> keyRange);

    /**
     * Estimates the number of rows that would be returned by this index given the predicate.
     * The estimate is intended for query plan optimization and is
     * not guaranteed to be very accurate, but should be usually at the right
     * level of magnitude. Being off by +/-50% is not a bug.
     *
     * @param expression predicate to match
     * @return an approximate number of the matching rows
     */
    long estimateMatchingRowsCount(Expression expression);

    Iterator<Pair<ByteComparable.Preencoded, List<MemoryIndex.PkWithFrequency>>> iterator(DecoratedKey min, DecoratedKey max);

    static MemtableIndex createIndex(IndexContext indexContext, Memtable mt, Version version)
    {
        if (indexContext.isVector())
            return new VectorMemtableIndex(indexContext, mt, version);
        if (CompactTextMemtableIndex.isEligible(indexContext, version))
            return new CompactTextMemtableIndex(indexContext, mt, version);
        return new TrieMemtableIndex(indexContext, mt, version);
    }

    /**
     * @return the SAI version this memtable index was created with, which it keeps for its whole life, also when the
     * version selected for the keyspace or the version of the table changes
     */
    Version version();

    /**
     * @return the primary key factory of {@link #version()}
     */
    PrimaryKey.Factory keyFactory();

    /**
     * @return num of rows in the memtable index
     */
    int getRowCount();

    /**
     * Approximate total count of terms in the memtable index.
     * The count is approximate because some deletions are not accounted for in the current implementation.
     *
     * @return total count of terms for indexes rows.
     */
    long getApproximateTermCount();

    /**
     * Whether a partition or range deletion was applied to this memtable.
     */
    boolean hasCoveringDeletions();

    void markCoveringDeletion();
}
