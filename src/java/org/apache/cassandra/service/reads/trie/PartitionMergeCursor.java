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
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.TriePathReconstructor;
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
        final TriePathReconstructor path = new TriePathReconstructor();
        /// What is at `path`, or null if the source is exhausted.
        @Nullable
        Object content;

        Source(Cursor<Object> cursor)
        {
            this.cursor = cursor;
            cursor.assertFresh();
            advance();
        }

        void advance()
        {
            content = cursor.advanceToContent(path);
        }
    }

    private final TrieReadMergeResolver resolver = TrieReadMergeResolver.INSTANCE;
    private final PartitionDeletions.Walk deletions;
    /// The first `active` of these are not exhausted, and of those the first `matching` are at the current content.
    private final Source[] sources;
    private int active;
    private int matching;

    /// The current content and its path. The walk is at the first `depth` bytes of the path.
    @Nullable
    private Object content;
    private byte[] path = new byte[32];
    private int pathLength;
    private int depth;
    private long position = Cursor.rootPosition(Direction.FORWARD);

    PartitionMergeCursor(List<? extends Cursor<Object>> cursors, PartitionDeletions deletions)
    {
        this.deletions = deletions.new Walk();
        this.sources = new Source[cursors.size()];
        for (int i = 0; i < sources.length; i++)
        {
            sources[active] = new Source(cursors.get(i));
            if (sources[active].content != null)
                active++;
            else
                sources[active].cursor.close();
        }
        selectNext();
        if (matching > 0 && content == null)
            fetchNext();
    }

    /// Moves to the next content that is not deleted.
    private void fetchNext()
    {
        do
        {
            for (int i = matching - 1; i >= 0; i--)
                advance(i);
            selectNext();
        }
        while (matching > 0 && content == null);
    }

    private void advance(int i)
    {
        Source source = sources[i];
        source.advance();
        if (source.content != null)
            return;
        source.cursor.close();
        sources[i] = sources[--active];
        sources[active] = source;
    }

    /// Finds the sources with the first of the paths, and takes their content.
    private void selectNext()
    {
        matching = 0;
        for (int i = 0; i < active; i++)
        {
            Source source = sources[i];
            if (matching > 0)
            {
                TriePathReconstructor first = sources[0].path;
                int comparison = Arrays.compareUnsigned(source.path.keyBytes, 0, source.path.keyPos, first.keyBytes, 0, first.keyPos);
                if (comparison > 0)
                    continue;
                if (comparison < 0)
                    matching = 0;
            }
            sources[i] = sources[matching];
            sources[matching++] = source;
        }
        if (matching == 0)
        {
            content = null;
            return;
        }

        TriePathReconstructor next = sources[0].path;
        depth = Arrays.mismatch(path, 0, depth, next.keyBytes, 0, next.keyPos);
        pathLength = next.keyPos;
        if (path.length < pathLength)
            path = Arrays.copyOf(path, Math.max(pathLength, path.length * 2));
        System.arraycopy(next.keyBytes, 0, path, 0, pathLength);

        content = sources[0].content;
        for (int i = 1; i < matching; i++)
            content = TrieReadMergeResolver.mergeContentPair(content, sources[i].content);
        content = resolver.applyMarker(deletions.stateAt(path, pathLength), content);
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
        long next;
        do
        {
            next = advance();
        }
        while (Cursor.compare(next, encodedSkipPosition) < 0);
        return next;
    }

    @Override
    public Cursor<Object> tailCursor(Direction direction)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public void close()
    {
        for (int i = 0; i < active; i++)
            sources[i].cursor.close();
    }
}
