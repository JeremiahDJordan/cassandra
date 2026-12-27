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

import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.io.util.RebuffererFactory;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// Presents the live trie of an [OnDiskDeletionAwareTrie] as a deletion-aware cursor.
///
/// A node's descent- and ascent-content bits are exactly [Cursor#MAY_HAVE_CONTENT_BIT] and
/// [Cursor#MAY_HAVE_DELETION_BRANCH_BIT], so the plain cursor already reports both flags and its positions are
/// the deletion-aware ones. The branch itself is only read when the caller asks for it.
class OnDiskDeletionAwareCursor<T, D extends RangeState<D>> extends OnDiskCursor<T> implements DeletionAwareCursor<T, D>
{
    final OnDiskCursor.DataDeserializer<D> deletionDeserializer;

    /// Set on the cursor of a [OnDiskDeletionAwareTrie.RootReader], which releases it itself, so that a walk that uses it
    /// does not.
    boolean isReused;

    /// See [#isDeletedBy].
    @Nullable
    private Predicate<RangeState<?>> deletedBy;

    /// The deletion branch of the root in the walk of a [OnDiskDeletionAwareTrie.RootReader], or [#NO_CHILD] if it has none.
    private long rootDeletionBranch = NO_CHILD;

    OnDiskDeletionAwareCursor(OnDiskCursor.DataDeserializer<T> contentDeserializer,
                              OnDiskCursor.DataDeserializer<D> deletionDeserializer,
                              RebuffererFactory rebuffererFactory,
                              ByteComparable.Version byteComparableVersion,
                              Direction direction,
                              long root)
    {
        super(contentDeserializer, rebuffererFactory, byteComparableVersion, direction, ContentStyle.ALTERNATE_BRANCH, root);
        this.deletionDeserializer = deletionDeserializer;
    }

    OnDiskDeletionAwareCursor(OnDiskDeletionAwareCursor<T, D> source,
                              Direction direction)
    {
        super(source, direction);
        this.deletionDeserializer = source.deletionDeserializer;
    }

    OnDiskDeletionAwareCursor(OnDiskCursor.DataDeserializer<T> contentDeserializer,
                              OnDiskCursor.DataDeserializer<D> deletionDeserializer,
                              RebuffererFactory rebuffererFactory,
                              ByteComparable.Version byteComparableVersion,
                              Direction direction,
                              long postCodePos,
                              int nodeCode,
                              boolean crcVerified,
                              @Nullable T content,
                              long payloadStart)
    {
        super(contentDeserializer, rebuffererFactory, byteComparableVersion, direction, ContentStyle.ALTERNATE_BRANCH, postCodePos, nodeCode, crcVerified,
              content, payloadStart);
        this.deletionDeserializer = deletionDeserializer;
    }

    @Override
    public void close()
    {
        if (!isReused)
            super.close();
    }

    @Override
    public RangeCursor<D> deletionBranchCursor(Direction direction)
    {
        long root = alternateBranch();
        if (root == NO_CHILD)
            return null;
        return new OnDiskRangeCursor<>(deletionDeserializer.forBranchOf(content()), rebuffererFactory, byteComparableVersion, direction, root);
    }

    @Override
    public DeletionAwareCursor<T, D> tailCursor(Direction direction)
    {
        return new OnDiskDeletionAwareCursor<>(this, direction);
    }

    /// Prepares this cursor of a [OnDiskDeletionAwareTrie.RootReader], which must be at the root of a trie, for the walk of it.
    void startWalk(Predicate<RangeState<?>> deletedBy)
    {
        this.deletedBy = deletedBy;
        rootDeletionBranch = (encodedPosition() & MAY_HAVE_DELETION_BRANCH_BIT) != 0 ? alternateBranch() : NO_CHILD;
    }

    @Override
    public long rootAlternateBranch()
    {
        return rootDeletionBranch;
    }

    @Override
    public boolean isDeletedBy(RangeState<?> deletion)
    {
        return deletedBy != null && deletedBy.test(deletion);
    }

    @Override
    public DeletionAwareCursor<T, D> branchSource()
    {
        return this;
    }

    @Override
    public long followBranchSource()
    {
        return encodedPosition();
    }

    @Override
    public DeletionAwareTrie<T, D> snapshotTailTrie()
    {
        return snapshotTailTrie(null, -1);
    }

    /// Like [#snapshotTailTrie], for a cursor at a node whose content does not change when the cursor moves on. The cursors of the
    /// returned trie don't read it again.
    DeletionAwareTrie<T, D> snapshotTailTrieWithContent()
    {
        return snapshotTailTrie(content, content != null ? rdr.payloadStart : -1);
    }

    private DeletionAwareTrie<T, D> snapshotTailTrie(@Nullable T content, long payloadStart)
    {
        boolean hasDeletionBranch = (encodedPosition() & MAY_HAVE_DELETION_BRANCH_BIT) != 0;
        return new OnDiskTailTrie<>(rdr.deserializer.forCursor(),
                                    deletionDeserializer,
                                    rebuffererFactory,
                                    byteComparableVersion,
                                    currentFullNodePostCodePos,
                                    currentFullNodeCode,
                                    crcVerified,
                                    hasDeletionBranch,
                                    content,
                                    payloadStart);
    }

    static final class OnDiskTailTrie<T, D extends RangeState<D>> implements DeletionAwareTrie<T, D>
    {
        private final OnDiskCursor.DataDeserializer<T> contentDeserializer;
        private final OnDiskCursor.DataDeserializer<D> deletionDeserializer;
        private final RebuffererFactory rebuffererFactory;
        private final ByteComparable.Version byteComparableVersion;
        private final long postCodePos;
        private final int nodeCode;
        private final boolean crcVerified;
        private final boolean hasDeletionBranch;
        /// The content of the root and where its payload starts, if they are known.
        @Nullable
        private final T content;
        private final long payloadStart;

        OnDiskTailTrie(OnDiskCursor.DataDeserializer<T> contentDeserializer,
                       OnDiskCursor.DataDeserializer<D> deletionDeserializer,
                       RebuffererFactory rebuffererFactory,
                       ByteComparable.Version byteComparableVersion,
                       long postCodePos,
                       int nodeCode,
                       boolean crcVerified,
                       boolean hasDeletionBranch,
                       @Nullable T content,
                       long payloadStart)
        {
            this.contentDeserializer = contentDeserializer;
            this.deletionDeserializer = deletionDeserializer;
            this.rebuffererFactory = rebuffererFactory;
            this.byteComparableVersion = byteComparableVersion;
            this.postCodePos = postCodePos;
            this.nodeCode = nodeCode;
            this.crcVerified = crcVerified;
            this.hasDeletionBranch = hasDeletionBranch;
            this.content = content;
            this.payloadStart = payloadStart;
        }

        long rootNodePosition()
        {
            return postCodePos + 1;
        }

        @Override
        public DeletionAwareCursor<T, D> makeCursor(Direction direction)
        {
            return new OnDiskDeletionAwareCursor<>(contentDeserializer,
                                                   deletionDeserializer,
                                                   rebuffererFactory,
                                                   byteComparableVersion,
                                                   direction,
                                                   postCodePos,
                                                   nodeCode,
                                                   crcVerified,
                                                   content,
                                                   payloadStart);
        }

        @Override
        public boolean hasDeletionBranchAtRoot()
        {
            return hasDeletionBranch;
        }

        @Override
        public D deletionAtRoot()
        {
            if (!hasDeletionBranch)
                return null;
            return DeletionAwareTrie.super.deletionAtRoot();
        }
    }
}
