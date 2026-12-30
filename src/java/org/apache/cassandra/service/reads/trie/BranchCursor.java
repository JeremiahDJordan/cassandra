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

import java.util.Arrays;

import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// The branches of a trie at given paths, such as the requested rows of a partition. This gives the same as an intersection
/// with the branches, without the content on the way to them, but goes from one to the next directly.
final class BranchCursor<T> implements Cursor<T>
{
    private final Cursor<T> source;
    private final byte[][] paths;
    /// The index of the branch that `source` is in or below, or the number of paths if there are no more branches.
    private int branch = -1;
    /// The last result of [#nextBranch].
    private int lastVisited = -1;
    /// How much of the path of the branch was walked. Once it is all of it, `source` is at the position of this cursor.
    private int walked;
    private long position = Cursor.rootPosition(Direction.FORWARD);

    /// @param fresh a forward cursor at the root of the trie, which is closed with this one, or if this fails
    /// @param paths the paths of the branches in ascending order, none of which is empty or a prefix of another
    BranchCursor(Cursor<T> fresh, byte[]... paths)
    {
        fresh.assertFresh();
        this.source = fresh;
        this.paths = paths;
        try
        {
            findBranch(0, 0, false);
        }
        catch (Throwable t)
        {
            Throwables.close(t, fresh);
            throw t;
        }
    }

    /// Moves `source` to the first branch from `next` on that the trie has.
    ///
    /// @param shared how much of the path of the current branch `source` has in common with it
    /// @param isBeyond whether `source` is one transition further, at one that is greater than that of the current branch
    private void findBranch(int next, int shared, boolean isBeyond)
    {
        int last = branch;
        for (; next < paths.length; next++)
        {
            byte[] path = paths[next];
            int common = last >= 0 ? Arrays.mismatch(paths[last], path) : 0;
            if (common > shared)
                continue;

            long expected = Cursor.encode(common + 1, path[common] & 0xFF, Direction.FORWARD);
            long found = source.encodedPosition();
            if (common < shared || !isBeyond || Cursor.compare(found, expected) < 0)
                found = source.skipTo(expected);
            for (last = next; Cursor.compare(found, expected) == 0; found = source.skipTo(expected))
            {
                if (++common == path.length)
                {
                    branch = next;
                    return;
                }
                expected = Cursor.encode(common + 1, path[common] & 0xFF, Direction.FORWARD);
            }
            if (Cursor.isExhausted(found))
                break;
            shared = Cursor.depth(found) - 1;
            isBeyond = true;
        }
        branch = paths.length;
    }

    /// Goes to the next branch that the trie has, and returns the index of its path, or -1 if there is none.
    int nextBranch()
    {
        // A walk over the last branch can have ended in the next one.
        if (branch == lastVisited)
            leaveBranch(branch + 1, paths[branch].length, false);
        if (branch == paths.length)
            return -1;
        walkTo(paths[branch].length);
        return lastVisited = branch;
    }

    @Override
    public long encodedPosition()
    {
        return position;
    }

    @Override
    public T content()
    {
        return isInBranch() ? source.content() : null;
    }

    private boolean isInBranch()
    {
        return branch < paths.length && walked == paths[branch].length;
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return source.byteComparableVersion();
    }

    @Override
    public long advance()
    {
        if (branch == paths.length)
            return exhausted();
        if (isInBranch())
            return setPosition(source.advance());
        return walkTo(walked + 1);
    }

    @Override
    public long advanceMultiple(TransitionsReceiver receiver)
    {
        if (branch == paths.length)
            return exhausted();
        if (isInBranch())
            return setPosition(source.advanceMultiple(receiver));
        for (; walked < paths[branch].length - 1; ++walked)
        {
            if (receiver != null)
                receiver.addPathByte(paths[branch][walked] & 0xFF);
        }
        return walkTo(walked + 1);
    }

    @Override
    public long skipTo(long encodedSkipPosition)
    {
        if (branch == paths.length)
            return exhausted();
        byte[] path = paths[branch];
        if (Cursor.depth(encodedSkipPosition) > path.length)
            return setPosition(source.skipTo(encodedSkipPosition));
        if (!isInBranch() && Cursor.compare(Cursor.encode(walked + 1, path[walked] & 0xFF, Direction.FORWARD), encodedSkipPosition) >= 0)
            return walkTo(walked + 1);

        int next = branch + 1;
        while (next < paths.length)
        {
            int common = Arrays.mismatch(path, paths[next]);
            if (Cursor.compare(Cursor.encode(common + 1, paths[next][common] & 0xFF, Direction.FORWARD), encodedSkipPosition) >= 0)
                break;
            ++next;
        }
        return leaveBranch(next, path.length, false);
    }

    private long setPosition(long next)
    {
        if (Cursor.depth(next) > paths[branch].length)
            return position = next;
        return Cursor.isExhausted(next) ? exhausted() : leaveBranch(branch + 1, Cursor.depth(next) - 1, true);
    }

    private long leaveBranch(int next, int shared, boolean isBeyond)
    {
        byte[] path = paths[branch];
        findBranch(next, shared, isBeyond);
        return branch == paths.length ? exhausted() : walkTo(Arrays.mismatch(path, paths[branch]) + 1);
    }

    private long walkTo(int length)
    {
        walked = length;
        return position = isInBranch() ? source.encodedPosition()
                                       : Cursor.encode(walked, paths[branch][walked - 1] & 0xFF, Direction.FORWARD);
    }

    private long exhausted()
    {
        branch = paths.length;
        return position = Cursor.exhaustedPosition(Direction.FORWARD);
    }

    @Override
    public Cursor<T> tailCursor(Direction direction)
    {
        assert isInBranch();
        return source.tailCursor(direction);
    }

    @Override
    public void close()
    {
        source.close();
    }
}
