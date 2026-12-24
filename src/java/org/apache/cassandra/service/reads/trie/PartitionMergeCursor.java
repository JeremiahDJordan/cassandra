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
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// A forward walk over the live content of several sources of a partition, merged and with their deletions applied.
///
/// This gives the same as [org.apache.cassandra.db.tries.DeletionAwareTrie#merge], which walks its sources in parallel
/// one transition at a time wherever they share a path. Sources of a partition do that for most of their content, so
/// this walks each source from content to content and compares the paths of those.
///
/// The content of a source is only used until the walk advances beyond it. The content of the root is left out.
final class PartitionMergeCursor implements Cursor<Object>
{
    private static final class Source
    {
        final Cursor<Object> cursor;
        /// Nothing in the source is newer.
        final long maxTimestamp;
        final TrackedPath path = new TrackedPath();
        /// What is at `path`, or null if the source is exhausted.
        @Nullable
        Object content;

        Source(Cursor<Object> cursor, long maxTimestamp)
        {
            this.cursor = cursor;
            this.maxTimestamp = maxTimestamp;
            cursor.assertFresh();
            advance();
        }

        void advance()
        {
            content = cursor.advanceToContent(path);
        }

        /// Advances from content that is deleted, beyond the rest of what is deleted with it if that has all of this source.
        void advanceFromDeleted(PartitionDeletions.Walk deletions)
        {
            PartitionDeletions.ComparingWalk covering = maxTimestamp != Long.MAX_VALUE ? deletions.covering(maxTimestamp) : null;
            if (covering == null)
            {
                advance();
                return;
            }
            long end = covering.positionOfNext(path.keyBytes, path.keyPos);
            if (Cursor.isExhausted(end))
                content = null;
            else
                skipTo(end);
        }

        void skipTo(long encodedSkipPosition)
        {
            long position = cursor.skipTo(encodedSkipPosition);
            if (Cursor.isExhausted(position))
            {
                content = null;
                return;
            }
            path.resetPathLength(Cursor.depth(position) - 1);
            takeContent(position);
        }

        /// Moves to the first content at or after `target`, which is after the current path.
        void skipTo(byte[] target)
        {
            int common = Arrays.mismatch(path.keyBytes, 0, path.keyPos, target, 0, target.length);
            long position = TrieReadMergeResolver.skipAlong(cursor, path, 0, target, common, false);
            if (Cursor.isExhausted(position))
                content = null;
            else
                takeContent(position);
        }

        private void takeContent(long position)
        {
            path.addPathByte(Cursor.incomingTransition(position));
            content = BasicCursor.content(cursor, position);
            if (content == null)
                advance();
        }
    }

    private final TrieReadMergeResolver resolver = TrieReadMergeResolver.INSTANCE;
    private final PartitionDeletions.Walk deletions;
    /// The first `active` of these are not exhausted. They are in the order of their paths, and the first `matching` of them
    /// are at the current content.
    private final Source[] sources;
    private int active;
    private int matching;
    /// If only one source is at the current content, it is the first as long as this much of its path is the same.
    private int decisiveLength;
    /// Where the paths compared last differ.
    private int lastMismatch;

    /// The current content and its path. The walk is at the first `depth` bytes of the path.
    @Nullable
    private Object content;
    private byte[] path = new byte[32];
    private int pathLength;
    private int depth;
    private long position = Cursor.rootPosition(Direction.FORWARD);

    /// @param maxTimestamps the newest timestamp in each source, or `Long.MAX_VALUE` if it is not known
    PartitionMergeCursor(List<? extends Cursor<Object>> cursors, long[] maxTimestamps, PartitionDeletions.Walk deletions)
    {
        this.deletions = deletions;
        this.sources = new Source[cursors.size()];
        for (int i = 0; i < sources.length; i++)
        {
            sources[active] = new Source(cursors.get(i), maxTimestamps[i]);
            if (sources[active].content != null)
                active++;
            else
                sources[active].cursor.close();
        }
        selectNext(active);
        if (matching > 0 && content == null)
            fetchNext();
    }

    /// Moves to the next content that is not deleted.
    private void fetchNext()
    {
        do
        {
            if (matching == 1)
            {
                advanceFirst();
                continue;
            }
            int moved = matching;
            for (int i = matching - 1; i >= 0; i--)
            {
                advance(sources[i]);
                if (removeIfExhausted(i))
                    --moved;
            }
            selectNext(moved);
        }
        while (matching > 0 && content == null);
    }

    /// Advances the only source at the current content. Most often that has the next content too, which can be told without
    /// comparing paths.
    private void advanceFirst()
    {
        Source first = sources[0];
        first.path.commonLength = pathLength;
        advance(first);
        if (first.content != null && first.path.commonLength >= decisiveLength)
            takeContent(first.path.commonLength);
        else
            selectNext(removeIfExhausted(0) ? 0 : 1);
    }

    private void advance(Source source)
    {
        if (content == null)
            source.advanceFromDeleted(deletions);
        else
            source.advance();
    }

    private boolean removeIfExhausted(int i)
    {
        if (sources[i].content != null)
            return false;
        sources[i].cursor.close();
        System.arraycopy(sources, i + 1, sources, i, --active - i);
        return true;
    }

    /// Puts the first `moved` sources in order again after they moved, and takes the content of those that are first.
    private void selectNext(int moved)
    {
        int comparison = 0;
        for (int i = moved - 1; i >= 0; i--)
        {
            Source source = sources[i];
            int j = i;
            comparison = -1;
            while (j + 1 < active && (comparison = compare(source, sources[j + 1])) > 0)
                sources[j] = sources[++j];
            sources[j] = source;
            if (j > i)
                comparison = 0;
        }
        matching = Math.min(1, active);
        while (comparison == 0 && matching > 0 && matching < active && compare(sources[0], sources[matching]) == 0)
            ++matching;
        if (matching == 0)
        {
            content = null;
            return;
        }

        TrackedPath next = sources[0].path;
        if (matching == 1)
            decisiveLength = active == 1 ? 0 : lastMismatch == next.keyPos ? Integer.MAX_VALUE : lastMismatch + 1;
        int mismatch = Arrays.mismatch(path, 0, pathLength, next.keyBytes, 0, next.keyPos);
        takeContent(mismatch < 0 ? pathLength : mismatch);
    }

    /// Takes the content of the first sources, whose path has the given length in common with the current one.
    private void takeContent(int commonLength)
    {
        TrackedPath next = sources[0].path;
        depth = Math.min(depth, commonLength);
        pathLength = next.keyPos;
        if (path.length < pathLength)
            path = Arrays.copyOf(path, Math.max(pathLength, path.length * 2));
        System.arraycopy(next.keyBytes, commonLength, path, commonLength, pathLength - commonLength);

        content = sources[0].content;
        for (int i = 1; i < matching; i++)
            content = TrieReadMergeResolver.mergeContentPair(content, sources[i].content);
        content = resolver.applyMarker(deletions.stateAt(path, pathLength, commonLength), content);
    }

    private int compare(Source a, Source b)
    {
        lastMismatch = Arrays.mismatch(a.path.keyBytes, 0, a.path.keyPos, b.path.keyBytes, 0, b.path.keyPos);
        if (lastMismatch < 0)
            return 0;
        if (lastMismatch == a.path.keyPos)
            return -1;
        return lastMismatch == b.path.keyPos ? 1 : Byte.compareUnsigned(a.path.keyBytes[lastMismatch], b.path.keyBytes[lastMismatch]);
    }

    @Override
    public long encodedPosition()
    {
        return position;
    }

    @Override
    public Object content()
    {
        return depth == pathLength ? content : null;
    }

    @Override
    public ByteComparable.Version byteComparableVersion()
    {
        return TrieBackedPartition.BYTE_COMPARABLE_VERSION;
    }

    @Override
    public long advance()
    {
        if (depth == pathLength)
            fetchNext();
        return matching > 0 ? descend() : exhausted();
    }

    @Override
    public long advanceMultiple(TransitionsReceiver receiver)
    {
        if (depth == pathLength)
        {
            fetchNext();
            if (matching == 0)
                return exhausted();
            if (depth < Cursor.depth(position))
                return descend();
        }
        while (depth < pathLength - 1)
        {
            if (receiver != null)
                receiver.addPathByte(path[depth] & 0xFF);
            depth++;
        }
        return descend();
    }

    private long descend()
    {
        depth++;
        position = Cursor.encode(depth, path[depth - 1] & 0xFF, Direction.FORWARD);
        if (depth == pathLength)
            position |= Cursor.MAY_HAVE_CONTENT_BIT;
        return position;
    }

    private long exhausted()
    {
        return position = Cursor.exhaustedPosition(Direction.FORWARD);
    }

    @Override
    public long skipTo(long encodedSkipPosition)
    {
        int length = Cursor.depth(encodedSkipPosition);
        assert length > 0 && length <= depth + 1 : "Cannot skip from depth " + depth + " to " + length;
        int moved = 0;
        while (moved < active && isBefore(sources[moved].path, length, Cursor.incomingTransition(encodedSkipPosition)))
            ++moved;
        for (int i = moved - 1; i >= 0; i--)
        {
            sources[i].skipTo(encodedSkipPosition);
            if (removeIfExhausted(i))
                --moved;
        }
        selectNext(moved);
        if (matching > 0 && content == null)
            fetchNext();
        return matching > 0 ? descend() : exhausted();
    }

    /// Moves towards the first content at or after `target`, which is after the current position. Like [#advanceMultiple], this
    /// takes several transitions only on the way down, so that the caller sees where it leaves a row.
    ///
    /// @param receiver has the path to the current position, and is given that to the new one without the last transition
    long skipToContent(byte[] target, TriePathReconstructor receiver)
    {
        int moved = 0;
        while (moved < active && Arrays.compareUnsigned(sources[moved].path.keyBytes, 0, sources[moved].path.keyPos, target, 0, target.length) < 0)
            ++moved;
        boolean isAtTarget = moved == 0;
        for (int i = moved - 1; i >= 0; i--)
        {
            sources[i].skipTo(target);
            if (removeIfExhausted(i))
                --moved;
        }
        if (!isAtTarget)
            selectNext(moved);
        if (matching > 0 && content == null)
            fetchNext();
        if (matching == 0)
            return exhausted();
        receiver.resetPathLength(depth);
        if (depth < Cursor.depth(position))
            return descend();
        for (; depth < pathLength - 1; depth++)
            receiver.addPathByte(path[depth] & 0xFF);
        return descend();
    }

    /// Whether the path of a source is before the one with the given length that ends with the given transition, and has the
    /// bytes of the current path before it.
    private boolean isBefore(TriePathReconstructor sourcePath, int length, int transition)
    {
        int parentLength = length - 1;
        if (sourcePath.keyPos <= parentLength)
            return Arrays.equals(sourcePath.keyBytes, 0, sourcePath.keyPos, path, 0, sourcePath.keyPos);
        return (sourcePath.keyBytes[parentLength] & 0xFF) < transition
               && Arrays.equals(sourcePath.keyBytes, 0, parentLength, path, 0, parentLength);
    }

    @Override
    public Cursor<Object> tailCursor(Direction direction)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public void close()
    {
        Throwable failure = null;
        for (int i = 0; i < active; i++)
            failure = Throwables.close(failure, sources[i].cursor);
        Throwables.maybeFail(Throwables.close(failure, deletions));
    }
}
