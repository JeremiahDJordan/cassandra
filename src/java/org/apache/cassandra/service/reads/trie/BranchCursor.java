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

package org.apache.cassandra.service.reads.trie;

import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// The branch of a trie at one path, such as a row of a partition. This gives the same as an intersection with the branch,
/// without the content on the way to it, but goes there directly.
final class BranchCursor<T> implements Cursor<T>
{
    private final Cursor<T> source;
    private final byte[] path;
    private final boolean hasBranch;
    /// How much of the path was walked. Once it is all of it, `source` is at the position of this cursor.
    private int walked;
    private long position = Cursor.rootPosition(Direction.FORWARD);

    /// @param fresh a forward cursor at the root of the trie, which is closed with this one, or if this fails
    /// @param path the path of the branch, which is not empty
    BranchCursor(Cursor<T> fresh, byte[] path)
    {
        fresh.assertFresh();
        this.source = fresh;
        this.path = path;
        try
        {
            this.hasBranch = fresh.descendAlong(ByteSource.preencoded(path));
        }
        catch (Throwable t)
        {
            Throwables.close(t, fresh);
            throw t;
        }
    }

    @Override
    public long encodedPosition()
    {
        return position;
    }

    @Override
    public T content()
    {
        return walked == path.length && !Cursor.isExhausted(position) ? source.content() : null;
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return source.byteComparableVersion();
    }

    @Override
    public long advance()
    {
        if (walked == path.length)
            return setPosition(source.advance());
        if (!hasBranch)
            return exhausted();
        ++walked;
        return position = walked == path.length ? source.encodedPosition()
                                                : Cursor.encode(walked, path[walked - 1] & 0xFF, Direction.FORWARD);
    }

    @Override
    public long advanceMultiple(TransitionsReceiver receiver)
    {
        if (walked == path.length)
            return setPosition(source.advanceMultiple(receiver));
        if (!hasBranch)
            return exhausted();
        for (; walked < path.length - 1; ++walked)
        {
            if (receiver != null)
                receiver.addPathByte(path[walked] & 0xFF);
        }
        return advance();
    }

    @Override
    public long skipTo(long encodedSkipPosition)
    {
        if (Cursor.depth(encodedSkipPosition) > path.length)
            return setPosition(source.skipTo(encodedSkipPosition));
        // All of the branch is before any position that can be skipped to from in it.
        if (walked == path.length || Cursor.compare(encodedSkipPosition, Cursor.encode(walked + 1, path[walked] & 0xFF, Direction.FORWARD)) > 0)
            return exhausted();
        return advance();
    }

    private long setPosition(long next)
    {
        return Cursor.depth(next) > path.length ? position = next : exhausted();
    }

    private long exhausted()
    {
        return position = Cursor.exhaustedPosition(Direction.FORWARD);
    }

    @Override
    public Cursor<T> tailCursor(Direction direction)
    {
        assert walked == path.length;
        return source.tailCursor(direction);
    }

    @Override
    public void close()
    {
        source.close();
    }
}
