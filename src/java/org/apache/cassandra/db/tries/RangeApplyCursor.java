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

package org.apache.cassandra.db.tries;

import java.util.function.BiFunction;
import java.util.function.Predicate;

import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// A cursor applying a range to a data cursor. The cursor will present the content of the data trie modified by any
/// applicable/covering range of the range trie.
///
/// This is very similar to a normal merge cursor but, because it only presents content from the data trie, it does not
/// need to walk the range trie unless it matches positions from the data cursor and thus skips the range cursor
/// whenever the data one ends up ahead.
class RangeApplyCursor<T, S extends RangeState<S>> implements Cursor<T>
{
    final BiFunction<S, T, T> resolver;
    final RangeCursor<S> range;
    final Cursor<T> data;

    @Override
    public void close()
    {
        try
        {
            range.close();
        }
        finally
        {
            data.close();
        }
    }

    boolean atRange;

    RangeApplyCursor(BiFunction<S, T, T> resolver, RangeCursor<S> range, Cursor<T> data)
    {
        this.resolver = resolver;
        this.range = range;
        this.data = data;
        assert Cursor.compare(data.encodedPosition(), range.encodedPosition()) == 0;
        atRange = true;
    }

    @Override
    public long encodedPosition()
    {
        return data.encodedPosition();
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        assert range.byteComparableVersion() == data.byteComparableVersion() :
            "Merging cursors with different byteComparableVersions: " +
            range.byteComparableVersion() + " vs " + data.byteComparableVersion();
        return range.byteComparableVersion();
    }

    @Override
    public long advance()
    {
        long dataPosition = data.advance();
        if (atRange)
            return skipRangeToDataPosition(dataPosition);
        else
            return maybeSkipRange(dataPosition);
    }

    @Override
    public long skipTo(long encodedSkipPosition)
    {
        long dataPosition = data.skipTo(encodedSkipPosition);
        if (atRange) // if both cursors were at the same position, always advance the range cursor to catch up.
            return skipRangeToDataPosition(dataPosition);
        else // otherwise skip range to the new data position only if it advances past the range's current position.
            return maybeSkipRange(dataPosition);
    }

    @Override
    public long advanceMultiple(TransitionsReceiver receiver)
    {
        // While we are on a shared position, we must descend one byte at a time to maintain the cursor ordering.
        if (atRange)
            return skipRangeToDataPosition(data.advance());
        else // atData only
            return maybeSkipRange(data.advanceMultiple(receiver));
    }

    long maybeSkipRange(long dataPosition)
    {
        long rangePosition = range.encodedPosition();
        long cmp = Cursor.compare(dataPosition, rangePosition);
        // If data position is at or before the range position, we are good.
        if (cmp <= 0)
            return setAtRangeAndReturnPosition(cmp == 0, dataPosition);

        // Range cursor is before data cursor. Skip it ahead so that we are positioned on data.
        return skipRangeToDataPosition(dataPosition);
    }

    long skipRangeToDataPosition(long dataPosition)
    {
        long rangePosition = range.skipTo(dataPosition);
        return setAtRangeAndReturnPosition(Cursor.compare(rangePosition, dataPosition) == 0,
                                           dataPosition);
    }

    private long setAtRangeAndReturnPosition(boolean atRange, long dataPosition)
    {
        this.atRange = atRange;
        return dataPosition;
    }

    @Override
    public T content()
    {
        T content = data.content();
        if (content == null)
            return null;

        S applicableRange = atRange ? range.state() : range.precedingState();

        if (applicableRange == null)
            return content;

        return resolver.apply(applicableRange, content);
    }

    @Override
    public Cursor<T> tailCursor(Direction direction)
    {
        if (atRange)
            return new RangeApplyCursor<>(resolver, range.tailCursor(direction), data.tailCursor(direction));
        else
        {
            RangeCursor<S> r = range.precedingStateCursor(direction);
            return r == null ? data.tailCursor(direction) : new RangeApplyCursor<>(resolver, r, data.tailCursor(direction));
        }
    }

    static class DeletionAwareLiveBranch<T, D extends RangeState<D>> extends RangeApplyCursor<T, D> implements DeletionAwareCursor<T, D>
    {
        DeletionAwareLiveBranch(BiFunction<D, T, T> resolver, RangeCursor<D> range, Cursor<T> data)
        {
            super(resolver, range, data);
        }

        @Override
        public RangeCursor<D> deletionBranchCursor(Direction direction)
        {
            return null;
        }

        @Override
        public DeletionAwareCursor<T, D> tailCursor(Direction direction)
        {
            if (atRange)
            {
                return new DeletionAwareLiveBranch<>(resolver, range.tailCursor(direction), data.tailCursor(direction));
            }
            else
            {
                RangeCursor<D> r = range.precedingStateCursor(direction);
                if (r == null)
                    r = RangeCursor.empty(direction, byteComparableVersion());
                return new DeletionAwareLiveBranch<>(resolver, r, data.tailCursor(direction));
            }
        }
    }

    /// Deletion-aware range-apply cursor that skips entire subtrees of an older source whenever `range` is strictly
    /// ahead with a covering state satisfying `shouldSkipCovering` (for example, when a newer source's covering
    /// deletion timestamp is `>= olderSource.maxTimestamp()`).
    ///
    /// Always driven from `data` (never iterating `range` ahead of `data`), so sparse live data over millions of
    /// disjoint tombstones in `range` skips via `range.skipTo(dataPosition)`, while millions of shadowed live rows in
    /// `data` under a covering range deletion skip via `data.skipTo(rangePosition)`.
    static class SkippingDeletionAware<T, D extends RangeState<D>> extends RangeApplyCursor<T, D> implements DeletionAwareCursor<T, D>
    {
        private final DeletionAwareCursor<T, D> daData;
        private final Predicate<? super D> shouldSkipCovering;

        SkippingDeletionAware(BiFunction<D, T, T> resolver,
                              Predicate<? super D> shouldSkipCovering,
                              RangeCursor<D> range,
                              DeletionAwareCursor<T, D> data)
        {
            super(resolver, range, data);
            this.daData = data;
            this.shouldSkipCovering = shouldSkipCovering;
        }

        @Override
        public long advanceMultiple(TransitionsReceiver receiver)
        {
            return advance();
        }

        @Override
        long maybeSkipRange(long dataPosition)
        {
            return skipCovered(super.maybeSkipRange(dataPosition));
        }

        @Override
        long skipRangeToDataPosition(long dataPosition)
        {
            return skipCovered(super.skipRangeToDataPosition(dataPosition));
        }

        private long skipCovered(long dataPosition)
        {
            while (!Cursor.isExhausted(dataPosition) && !atRange && Cursor.depth(dataPosition) > 0)
            {
                D covering = range.precedingState();
                if (covering == null || !shouldSkipCovering.test(covering))
                    return dataPosition;

                long rangePosition = range.encodedPosition();
                dataPosition = data.skipTo(rangePosition);
                if (Cursor.isExhausted(dataPosition))
                {
                    atRange = Cursor.isExhausted(rangePosition);
                    return dataPosition;
                }
                long cmp = Cursor.compare(dataPosition, rangePosition);
                if (cmp == 0)
                {
                    atRange = true;
                    return dataPosition;
                }
                if (cmp > 0)
                {
                    rangePosition = range.skipTo(dataPosition);
                    atRange = Cursor.compare(rangePosition, dataPosition) == 0;
                }
                else
                {
                    return dataPosition;
                }
            }
            return dataPosition;
        }

        @Override
        public RangeCursor<D> deletionBranchCursor(Direction direction)
        {
            return daData.deletionBranchCursor(direction);
        }

        @Override
        public DeletionAwareCursor<T, D> tailCursor(Direction direction)
        {
            if (atRange)
            {
                RangeCursor<D> rangeTail = range.tailCursor(direction);
                try
                {
                    return new SkippingDeletionAware<>(resolver, shouldSkipCovering, rangeTail, daData.tailCursor(direction));
                }
                catch (Throwable t)
                {
                    rangeTail.close();
                    throw t;
                }
            }
            RangeCursor<D> r = range.precedingStateCursor(direction);
            if (r == null)
                return daData.tailCursor(direction);
            try
            {
                return new SkippingDeletionAware<>(resolver, shouldSkipCovering, r, daData.tailCursor(direction));
            }
            catch (Throwable t)
            {
                r.close();
                throw t;
            }
        }
    }
}
