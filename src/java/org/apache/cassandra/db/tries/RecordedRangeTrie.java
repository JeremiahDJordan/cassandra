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

package org.apache.cassandra.db.tries;

import java.util.Arrays;

import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// The positions and states of a forward walk of a small range trie, for walking it again without the cost of the cursors it
/// comes from, such as a merge. It can be reused after [#clear], which invalidates the cursors over it.
@SuppressWarnings("unchecked")
public final class RecordedRangeTrie<S extends RangeState<S>> implements RangeTrie<S>
{
    /// Longer walks are not recorded, so that the arrays, which are kept when this is reused, take at most half a MiB: each
    /// position is a long and a reference, for each of the two directions.
    private static final int MAX_LENGTH = 1 << 14;

    private final ByteComparable.Version byteComparableVersion;
    private long[] positions = new long[64];
    private Object[] states = new Object[64];
    private int length;
    private boolean isComplete;

    /// The reverse walk, last position first. Filled when it's asked for.
    private long[] reversePositions = new long[64];
    private Object[] reverseStates = new Object[64];
    private int reverseLength;
    /// The nodes on the path of the position that [#recordReverse] is at.
    private long[] descentPositions = new long[64];

    public RecordedRangeTrie(ByteComparable.Version byteComparableVersion)
    {
        this.byteComparableVersion = byteComparableVersion;
    }

    public void clear()
    {
        Arrays.fill(states, 0, length, null);
        Arrays.fill(reverseStates, 0, reverseLength, null);
        length = 0;
        reverseLength = 0;
        isComplete = true;
    }

    /// Adds the position that `cursor` is at, which must be the one after the last one added, up to the exhausted one.
    public void add(RangeCursor<S> cursor, long encodedPosition)
    {
        if (!isComplete)
            return;
        if (length == MAX_LENGTH)
        {
            isComplete = false;
            return;
        }
        if (length == positions.length)
        {
            positions = Arrays.copyOf(positions, length * 2);
            states = Arrays.copyOf(states, length * 2);
        }
        positions[length] = encodedPosition;
        states[length] = Cursor.isExhausted(encodedPosition) ? null : cursor.state();
        ++length;
    }

    /// Whether this has the whole walk. If not, no cursor can be taken.
    public boolean isComplete()
    {
        return isComplete;
    }

    @Override
    public RangeCursor<S> makeCursor(Direction direction)
    {
        assert isComplete && length > 0;
        if (direction.isForward())
            return new RecordedCursor(positions, states, 0, 1);

        if (reverseLength == 0)
            recordReverse();
        return new RecordedCursor(reversePositions, reverseStates, reverseLength - 1, -1);
    }

    /// Fills the positions of the reverse walk, last one first. A reverse walk has every node on the descent path, with the
    /// state that a forward one has on the return path, and on the return path only the nodes with content that a forward
    /// walk has on the descent path.
    private void recordReverse()
    {
        S covering = null;
        addReverse(Cursor.EXHAUSTED_POSITION_REVERSE, covering);
        int openNodes = 0;
        for (int i = 0; i < length; ++i)
        {
            long position = positions[i];
            boolean isExhausted = Cursor.isExhausted(position);
            boolean isOnReturnPath = !isExhausted && Cursor.isOnReturnPath(position);
            // The nodes the walk leaves by going to this position.
            int depth = isExhausted ? 0 : isOnReturnPath ? Cursor.depth(position) + 1 : Cursor.depth(position);
            while (openNodes > depth)
                addReverse(descentPositions[--openNodes], covering);
            if (isExhausted)
                break;

            S state = (S) states[i];
            boolean isBoundary = state != null && state.isBoundary();
            long reversed = (position & ~(Cursor.FLAGS_MASK | Cursor.ON_RETURN_PATH_BIT)) ^ Cursor.TRANSITION_MASK;
            long withContent = isBoundary ? reversed | Cursor.MAY_HAVE_CONTENT_BIT : reversed;
            if (isOnReturnPath)
            {
                addReverse(withContent, state);
                openNodes = depth - 1;
            }
            else
            {
                if (isBoundary)
                    addReverse(withContent | Cursor.ON_RETURN_PATH_BIT, state);
                if (openNodes == descentPositions.length)
                    descentPositions = Arrays.copyOf(descentPositions, openNodes * 2);
                descentPositions[openNodes++] = reversed;
            }
            covering = isBoundary ? state.succedingState(Direction.FORWARD) : state;
        }
    }

    private void addReverse(long encodedPosition, S state)
    {
        if (reverseLength == reversePositions.length)
        {
            reversePositions = Arrays.copyOf(reversePositions, reverseLength * 2);
            reverseStates = Arrays.copyOf(reverseStates, reverseLength * 2);
        }
        reversePositions[reverseLength] = encodedPosition;
        reverseStates[reverseLength] = state;
        ++reverseLength;
    }

    private final class RecordedCursor implements RangeCursor<S>
    {
        private final long[] positions;
        private final Object[] states;
        private final int step;
        private int index;

        private RecordedCursor(long[] positions, Object[] states, int index, int step)
        {
            this.positions = positions;
            this.states = states;
            this.index = index;
            this.step = step;
        }

        @Override
        public long encodedPosition()
        {
            return positions[index];
        }

        @Override
        public S state()
        {
            return (S) states[index];
        }

        @Override
        public long advance()
        {
            index += step;
            return positions[index];
        }

        @Override
        public long skipTo(long encodedSkipPosition)
        {
            long position;
            do
            {
                position = advance();
            }
            while (Cursor.compare(position, encodedSkipPosition) < 0);
            return position;
        }

        @Override
        public ByteComparable.Version byteComparableVersion()
        {
            return byteComparableVersion;
        }

        @Override
        public RangeCursor<S> tailCursor(Direction direction)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public void close()
        {
        }
    }
}
