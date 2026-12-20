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

import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.apache.cassandra.io.util.ByteBufferRebufferer;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// Reads a [DeletionAwareTrie] written by [OnDiskDeletionAwareTrieWriter].
///
/// The live trie is read as an ordinary on-disk trie of the caller's content, walked with
/// [OnDiskCursor#alternateInAscentSlot] set so that the ascent-side content slot is understood as the
/// position of the node's deletion branch. A deletion branch is itself a complete range trie in the same
/// stream, so [Cursor#deletionBranchCursor] is just an [OnDiskRangeCursor] opened at that position.
///
/// See [OnDiskDeletionAwareTrieWriter] for why the branch position lives in that slot rather than in the node
/// encoding.
public class OnDiskDeletionAwareTrie<T, D extends RangeState<D>>
extends OnDiskBaseTrie<T, DeletionAwareCursor<T, D>, DeletionAwareTrie<T, D>>
implements DeletionAwareTrie<T, D>
{
    final OnDiskCursor.DataDeserializer<D> deletionDeserializer;

    public OnDiskDeletionAwareTrie(RebuffererFactory rebuffererFactory,
                                   OnDiskCursor.DataDeserializer<T> contentDeserializer,
                                   OnDiskCursor.DataDeserializer<D> deletionDeserializer,
                                   ByteComparable.Version byteComparableVersion,
                                   long root)
    {
        super(rebuffererFactory, contentDeserializer, byteComparableVersion, root);
        this.deletionDeserializer = deletionDeserializer;
    }

    public static <T, D extends RangeState<D>> OnDiskDeletionAwareTrie<T, D> open(RebuffererFactory rebuffererFactory,
                                                                                  OnDiskCursor.DataDeserializer<T> contentDeserializer,
                                                                                  OnDiskCursor.DataDeserializer<D> deletionDeserializer,
                                                                                  ByteComparable.Version version,
                                                                                  long root)
    {
        return new OnDiskDeletionAwareTrie<>(rebuffererFactory, contentDeserializer, deletionDeserializer, version, root);
    }

    @Override
    public DeletionAwareCursor<T, D> makeCursor(Direction direction)
    {
        if (root == 0)
            return new DeletionAwareCursor.Empty<>(direction, byteComparableVersion);
        return new OnDiskDeletionAwareCursor<>(deserializer, deletionDeserializer, rebuffererFactory,
                                               byteComparableVersion, direction, root);
    }

    public ByteComparable.Version byteComparableVersion()
    {
        return byteComparableVersion;
    }

    /// The length of the buffer or file the trie is read from.
    public long sizeInBytes()
    {
        return rebuffererFactory.fileLength();
    }

    /// Returns the on-disk root node position of a tail trie returned by an on-disk cursor, or `-1` if unavailable.
    public static long tailRootNodePosition(DeletionAwareTrie<?, ?> trie)
    {
        if (trie instanceof OnDiskDeletionAwareCursor.OnDiskTailTrie)
            return ((OnDiskDeletionAwareCursor.OnDiskTailTrie<?, ?>) trie).rootNodePosition();
        if (trie instanceof OnDiskDeletionAwareTrie)
            return ((OnDiskDeletionAwareTrie<?, ?>) trie).root;
        return -1L;
    }

    /// Open a trie that is already fully in memory — a commit-log record or a message payload —
    /// rather than a file. The buffer must outlive every cursor taken from the result.
    ///
    /// `root` is the position the trie's root node ends at, as [OnDiskDeletionAwareTrieWriter#write] returns it. A
    /// negative value stands for the end of the buffer, which is where the root is when the trie takes up the whole
    /// buffer, since the writer emits the root last.
    public static <T, D extends RangeState<D>> OnDiskDeletionAwareTrie<T, D> open(ByteBuffer buffer,
                                                                                  OnDiskCursor.DataDeserializer<T> contentDeserializer,
                                                                                  OnDiskCursor.DataDeserializer<D> deletionDeserializer,
                                                                                  ByteComparable.Version version,
                                                                                  long root)
    {
        return new OnDiskDeletionAwareTrie<>(new ByteBufferRebufferer(buffer), contentDeserializer, deletionDeserializer,
                                             version, root);
    }

    /// Result of [#openTailForRead(ByteComparable)]: carries the tail trie snapshot, the root content read during the
    /// same descent, and the still-open cursor positioned at the tail root so a forward walk can reuse its active
    /// rebufferer buffer without re-reading the chunk. Callers must close this object if [#claimForwardCursor()] is
    /// not called.
    public static final class PositionedTail<T, D extends RangeState<D>> implements AutoCloseable
    {
        public final DeletionAwareTrie<T, D> tailTrie;
        @Nullable
        public final T rootContent;
        @Nullable
        private OnDiskDeletionAwareCursor<T, D> cursor;

        PositionedTail(DeletionAwareTrie<T, D> tailTrie,
                       @Nullable T rootContent,
                       @Nullable OnDiskDeletionAwareCursor<T, D> cursor)
        {
            this.tailTrie = tailTrie;
            this.rootContent = rootContent;
            this.cursor = cursor;
        }

        @Nullable
        public Rebufferer activeRebufferer()
        {
            return cursor != null ? cursor.activeRebufferer() : null;
        }

        /// Transfers ownership of the open cursor repositioned at depth 0 for a forward walk, or `null` if unavailable.
        @Nullable
        public DeletionAwareCursor<T, D> claimForwardCursor()
        {
            OnDiskDeletionAwareCursor<T, D> c = this.cursor;
            if (c == null)
                return null;
            this.cursor = null;
            try
            {
                c.resetAsTailInPlace();
                return c;
            }
            catch (Throwable t)
            {
                c.close();
                throw t;
            }
        }

        @Override
        public void close()
        {
            OnDiskDeletionAwareCursor<T, D> c = this.cursor;
            if (c != null)
            {
                this.cursor = null;
                c.close();
            }
        }
    }

    /// Descends once to `prefix`, returning both the tail trie snapshot, its root content, and the positioned cursor
    /// (unless a covering deletion branch exists above `prefix`, in which case it falls back to [#tailTrie]).
    @Nullable
    public PositionedTail<T, D> openTailForRead(ByteComparable prefix)
    {
        if (root == 0)
            return null;
        OnDiskDeletionAwareCursor<T, D> c = new OnDiskDeletionAwareCursor<>(deserializer,
                                                                            deletionDeserializer,
                                                                            rebuffererFactory,
                                                                            byteComparableVersion,
                                                                            Direction.FORWARD,
                                                                            root);
        boolean transfer = false;
        try
        {
            ByteSource bytes = prefix.asComparableBytes(byteComparableVersion);
            long currPosition = c.encodedPosition();
            while (true)
            {
                int next = bytes.next();
                if (next == ByteSource.END_OF_STREAM)
                {
                    T rootContent = BasicCursor.content(c, currPosition);
                    DeletionAwareTrie<T, D> tail = c.snapshotTailTrie();
                    transfer = true;
                    return new PositionedTail<>(tail, rootContent, c);
                }

                if ((currPosition & Cursor.MAY_HAVE_DELETION_BRANCH_BIT) != 0)
                {
                    try (RangeCursor<D> deletionBranch = DeletionAwareCursor.deletionBranchCursor(c, currPosition))
                    {
                        if (deletionBranch != null)
                        {
                            c.close();
                            DeletionAwareTrie<T, D> fallback = tailTrie(prefix);
                            return fallback == null ? null : new PositionedTail<>(fallback, fallback.get(ByteComparable.EMPTY), null);
                        }
                    }
                }

                long nextPosition = Cursor.positionForDescentWithByte(currPosition, next);
                currPosition = c.skipTo(nextPosition);
                if (Cursor.compare(currPosition, nextPosition) != 0)
                    return null;
            }
        }
        finally
        {
            if (!transfer)
                c.close();
        }
    }
}
