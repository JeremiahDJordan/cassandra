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
package org.apache.cassandra.index.sai.iterators;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.QueryView;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.Throwables;

/**
 * KeyRangeTermIterator wraps KeyRangeUnionIterator with code that tracks and releases the referenced indexes,
 * and adds timeout checkpoints around expensive operations.
 */
public class KeyRangeTermIterator extends KeyRangeIterator
{
    private static final Logger logger = LoggerFactory.getLogger(KeyRangeTermIterator.class);

    private final QueryContext context;

    private final KeyRangeIterator union;
    private final Set<SSTableIndex> referencedIndexes;

    private KeyRangeTermIterator(KeyRangeIterator union, Set<SSTableIndex> referencedIndexes, QueryContext queryContext)
    {
        super(union.getMinimum(), union.getMaximum(), union.getMaxKeys());

        this.union = union;
        this.referencedIndexes = referencedIndexes;
        this.context = queryContext;

        for (SSTableIndex index : referencedIndexes)
        {
            boolean success = index.reference();
            // Won't happen, because the indexes we get here must be already referenced by the query view
            assert success : "Failed to reference the index " + index;
        }
    }


    public static KeyRangeTermIterator build(final Expression e, QueryView view, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, boolean defer)
    {
        return build(e, view, keyRange, queryContext, defer, true);
    }

    /**
     * @param allowSubtraction whether a negative expression may get its keys by subtracting the keys of the rows that
     *                         match the negated expression from all the keys (see
     *                         {@link org.apache.cassandra.index.sai.IndexContext#canSubtractMatches})
     */
    @SuppressWarnings("resource")
    public static KeyRangeTermIterator build(final Expression e, QueryView view, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, boolean defer, boolean allowSubtraction)
    {
        KeyRangeIterator rangeIterator = buildRangeIterator(e.searchedRanges(), view, keyRange, queryContext, defer, allowSubtraction);
        return new KeyRangeTermIterator(rangeIterator, view.sstableIndexes, queryContext);
    }

    private static KeyRangeIterator buildRangeIterator(List<Expression> ranges, QueryView view, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, boolean defer, boolean allowSubtraction)
    {
        if (ranges.size() == 1)
            return buildRangeIterator(ranges.get(0), view, keyRange, queryContext, defer, allowSubtraction);

        List<KeyRangeIterator> iterators = new ArrayList<>(ranges.size());
        try
        {
            for (Expression range : ranges)
                iterators.add(buildRangeIterator(range, view, keyRange, queryContext, defer, allowSubtraction));
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(iterators);
            throw t;
        }
        return KeyRangeUnionIterator.build(iterators);
    }

    private static boolean hasApacheIndex(QueryView view)
    {
        for (SSTableIndex index : view.sstableIndexes)
            if (index.getVersion().isApache())
                return true;
        return false;
    }

    private static KeyRangeIterator buildRangeIterator(final Expression e, QueryView view, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, boolean defer, boolean allowSubtraction)
    {
        final List<KeyRangeIterator> tokens = new ArrayList<>(1 + view.sstableIndexes.size());

        // A negation subtracts, per source, the keys matching the negated expression; a row that doesn't match is
        // still found through a source holding a fragment of it that doesn't match. Apache-written indexes leave out
        // fragments without live data, so with one of them no source subtracts: the coordinator filters the rows.
        boolean subtractMatches = allowSubtraction && e.getOp().isNonEquality() && !hasApacheIndex(view);
        if (subtractMatches && (e.getOp() == Expression.Op.IS_NULL || e.getOp() == Expression.Op.NOT_MATCH)
            && view.mayHaveDeletions())
            subtractMatches = false;

        // The iterator of a memtable covers all tokens of its shards until it is used. Without matches it's left out, so
        // that sstables whose keys don't overlap aren't merged because of it.
        KeyRangeIterator memtableIterator = e.context.searchMemtable(queryContext, view.memtableIndexes, e, keyRange, subtractMatches);
        if (hasKeys(memtableIterator))
            tokens.add(memtableIterator);

        for (final SSTableIndex index : view.sstableIndexes)
        {
            KeyRangeIterator keyIterator = null;
            try
            {
                queryContext.checkpoint();
                queryContext.addSstablesHit(1);
                assert !index.isReleased();

                keyIterator = index.search(e, keyRange, queryContext, defer, subtractMatches);

                if (keyIterator == null || !keyIterator.hasNext())
                {
                    FileUtils.closeQuietly(keyIterator);
                    continue;
                }

                tokens.add(keyIterator);
            }
            catch (Throwable e1)
            {
                if (logger.isDebugEnabled() && !(e1 instanceof AbortedOperationException))
                    logger.debug(String.format("Failed search an index %s, skipping.", index.getSSTable()), e1);

                // Close the iterators that were successfully opened before the error, and the one being opened
                FileUtils.closeQuietly(tokens);
                FileUtils.closeQuietly(keyIterator);

                throw Throwables.cleaned(e1);
            }
        }

        return KeyRangeUnionIterator.build(tokens);
    }

    /**
     * Returns whether the iterator has a key, and closes it if it has none or fails. An iterator that can be probed isn't
     * read for this, as it's only created for a term that the index has, and an intersection may never read it.
     */
    public static boolean hasKeys(@Nullable KeyRangeIterator iterator)
    {
        boolean hasKeys = false;
        try
        {
            hasKeys = iterator != null && iterator.getMaxKeys() > 0 && (iterator.supportsContains() || iterator.hasNext());
        }
        finally
        {
            if (!hasKeys)
                FileUtils.closeQuietly(iterator);
        }
        return hasKeys;
    }

    @Override
    public int mergedIterators()
    {
        return union.mergedIterators();
    }

    protected PrimaryKey computeNext()
    {
        try
        {
            return union.hasNext() ? union.next() : endOfData();
        }
        finally
        {
            context.checkpoint();
        }
    }

    protected void performSkipTo(PrimaryKey nextKey)
    {
        try
        {
            union.skipTo(nextKey);
        }
        finally
        {
            context.checkpoint();
        }
    }

    @Override
    public boolean supportsContains()
    {
        return union.supportsContains();
    }

    @Override
    public boolean canProbeKey(PrimaryKey key)
    {
        return union.canProbeKey(key);
    }

    @Override
    public void containsKeys(PrimaryKey[] keys, int count, boolean[] matches)
    {
        try
        {
            union.containsKeys(keys, count, matches);
        }
        finally
        {
            context.checkpoint();
        }
    }

    public void close()
    {
        FileUtils.closeQuietly(union);
        referencedIndexes.forEach(KeyRangeTermIterator::releaseQuietly);
    }

    private static void releaseQuietly(SSTableIndex index)
    {
        try
        {
            index.release();
        }
        catch (Throwable e)
        {
            logger.error(String.format("Failed to release index %s", index.getSSTable()), e);
        }
    }
}
