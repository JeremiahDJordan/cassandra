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

import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Cursor over a single key that also has content for some of its prefixes.
final class PathCursor<T, D extends RangeState<D>> implements DeletionAwareCursor<T, D>
{
    private final ByteComparable.Version byteComparableVersion;
    private final byte[] key;
    /// The lengths of the prefixes with content in ascending order, the last of which is that of the key.
    private final int[] lengths;
    private final T[] contents;
    /// How much of the key leads to the root of this cursor.
    private final int start;

    /// How much of the key leads to the current position, and the first content that is not before it.
    private int length;
    private int next;
    private long position;

    PathCursor(Direction direction, byte[] key, ByteComparable.Version byteComparableVersion, int[] lengths, T[] contents)
    {
        this(direction, key, byteComparableVersion, lengths, contents, 0, 0);
    }

    private PathCursor(Direction direction, byte[] key, ByteComparable.Version byteComparableVersion, int[] lengths, T[] contents, int start, int next)
    {
        assert lengths.length == contents.length && lengths[lengths.length - 1] == key.length;
        this.byteComparableVersion = byteComparableVersion;
        this.key = key;
        this.lengths = lengths;
        this.contents = contents;
        this.start = start;
        this.length = start;
        this.next = next;
        this.position = withContentFlag(Cursor.rootPosition(direction));
    }

    private boolean hasContent()
    {
        return next < lengths.length && lengths[next] == length;
    }

    private long withContentFlag(long position)
    {
        return hasContent() ? position | MAY_HAVE_CONTENT_BIT : position;
    }

    @Override
    public long advance()
    {
        return advanceTo(length + 1);
    }

    @Override
    public long advanceMultiple(TransitionsReceiver receiver)
    {
        int target = hasContent() ? next + 1 : next;
        if (target >= lengths.length)
            return advanceTo(key.length + 1);
        for (int i = length; i < lengths[target] - 1 && receiver != null; i++)
            receiver.addPathByte(key[i] & 0xFF);
        return advanceTo(lengths[target]);
    }

    private long advanceTo(int newLength)
    {
        if (hasContent())
            ++next;
        if (newLength > key.length)
        {
            next = lengths.length;
            return position = Cursor.exhaustedPosition(position);
        }
        length = newLength;
        return position = withContentFlag(Cursor.encode(length - start, key[length - 1] & 0xFF, Cursor.direction(position)));
    }

    @Override
    public long skipTo(long encodedSkipPosition)
    {
        if (length < key.length
            && Cursor.compare(encodedSkipPosition, Cursor.encode(length + 1 - start, key[length] & 0xFF, Cursor.direction(position))) <= 0)
            return advance();
        return advanceTo(key.length + 1);
    }

    @Override
    public T content()
    {
        return hasContent() ? contents[next] : null;
    }

    @Override
    public long encodedPosition()
    {
        return position;
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return byteComparableVersion;
    }

    @Override
    public RangeCursor<D> deletionBranchCursor(Direction direction)
    {
        return null;
    }

    @Override
    public PathCursor<T, D> tailCursor(Direction direction)
    {
        return new PathCursor<>(direction, key, byteComparableVersion, lengths, contents, length, next);
    }

    @Override
    public void close()
    {
        // nothing to release
    }
}
