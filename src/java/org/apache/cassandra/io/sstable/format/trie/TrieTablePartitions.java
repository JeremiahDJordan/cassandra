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

package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.function.Predicate;
import javax.annotation.Nullable;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.db.tries.OnDiskTrie;
import org.apache.cassandra.db.tries.RangeState;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.utils.Throwables;

/// Goes through the partitions of a [TrieTableReader] between two positions in ascending order, finding each through its
/// entry in the index. It is before the first partition until [#advance] is called.
public final class TrieTablePartitions implements AutoCloseable
{
    private final IPartitioner partitioner;
    /// The entries between the positions. The first and last one can be of partitions outside of them, as the index only
    /// has a part of each key.
    @Nullable
    private final Cursor<TrieTablePartitionIndex.Entry> entries;
    private final OnDiskDeletionAwareTrie.RootReader<Object, TrieTombstoneMarker> partitions;
    /// The position to start from, or null if there is none or it has been passed.
    @Nullable
    private PartitionPosition left;
    private final boolean inclusiveLeft;
    @Nullable
    private final PartitionPosition right;
    private final boolean inclusiveRight;

    private boolean started;
    private DecoratedKey key;
    private long root;
    private TrieTablePartitionData partitionData;

    /// Starts from the first partition if `left` is null, and goes to the last one if `right` is.
    TrieTablePartitions(OnDiskTrie<TrieTablePartitionIndex.Entry> index,
                        OnDiskDeletionAwareTrie.RootReader<Object, TrieTombstoneMarker> partitions,
                        IPartitioner partitioner,
                        @Nullable PartitionPosition left,
                        boolean inclusiveLeft,
                        @Nullable PartitionPosition right,
                        boolean inclusiveRight)
    {
        this.partitioner = partitioner;
        this.partitions = partitions;
        this.left = left;
        this.inclusiveLeft = inclusiveLeft;
        this.right = right;
        this.inclusiveRight = inclusiveRight;
        int cmp = left != null && right != null ? left.compareTo(right) : -1;
        boolean isEmpty = cmp > 0 || (cmp == 0 && !(inclusiveLeft && inclusiveRight));
        if (isEmpty)
            this.entries = null;
        else if (left == null && right == null)
            this.entries = index.cursor(Direction.FORWARD);
        else
            this.entries = index.subtrie(left != null ? left.asComparableBound(inclusiveLeft) : null,
                                         right != null ? right.asComparableBound(!inclusiveRight) : null)
                                .cursor(Direction.FORWARD);
    }

    /// Moves to the next partition. Returns false if there are no more.
    public boolean advance()
    {
        for (TrieTablePartitionIndex.Entry entry = nextEntry(); entry != null; entry = nextEntry())
        {
            partitions.moveTo(entry.root);
            TrieTablePartitionData data = partitionData(partitions.rootContent(), entry.root);
            DecoratedKey dk = partitioner.decorateKey(data.key);
            if (left != null)
            {
                int cmp = dk.compareTo(left);
                if (cmp < 0 || (cmp == 0 && !inclusiveLeft))
                    continue;
                left = null;
            }
            if (right != null)
            {
                int cmp = dk.compareTo(right);
                if (cmp > 0 || (cmp == 0 && !inclusiveRight))
                    break;
            }
            key = dk;
            root = entry.root;
            partitionData = data;
            return true;
        }
        key = null;
        partitionData = null;
        return false;
    }

    @Nullable
    private TrieTablePartitionIndex.Entry nextEntry()
    {
        if (entries == null)
            return null;
        if (!started)
        {
            started = true;
            TrieTablePartitionIndex.Entry entry = BasicCursor.content(entries, entries.getPositionAndAssertFresh());
            if (entry != null)
                return entry;
        }
        return Cursor.isExhausted(entries.encodedPosition()) ? null : entries.advanceToContent(null);
    }

    /// The partition data in `rootContent`, the content of the root at `root` of a partition.
    static TrieTablePartitionData partitionData(@Nullable Object rootContent, long root)
    {
        if (rootContent instanceof TrieTablePartitionData && ((TrieTablePartitionData) rootContent).key != null)
            return (TrieTablePartitionData) rootContent;
        throw new UncheckedIOException(new IOException("No TrieTable partition at " + root));
    }

    /// The key of the current partition, or null if there is none.
    @Nullable
    public DecoratedKey key()
    {
        return key;
    }

    /// The position of the root of the current partition in `Data.db`.
    public long root()
    {
        return root;
    }

    /// The position in `Data.db` that the children of the root of the current partition end at. Only for one with a
    /// [LiveSummary], and before the walk of a trie that [#trieForWalk] gives.
    public long rootChildrenEnd()
    {
        return partitions.rootChildrenEnd();
    }

    /// The content of the root of the current partition.
    public TrieTablePartitionData partitionData()
    {
        return partitionData;
    }

    /// The current partition. It can be read after this has moved on or is closed.
    public DeletionAwareTrie<Object, TrieTombstoneMarker> trie()
    {
        return partitions.trie();
    }

    /// The current partition, to be walked once before this moves on or is closed, see
    /// [OnDiskDeletionAwareTrie.RootReader#trieForWalk].
    public DeletionAwareTrie<Object, TrieTombstoneMarker> trieForWalk(Predicate<RangeState<?>> deletedBy)
    {
        return partitions.trieForWalk(deletedBy);
    }

    @Override
    public void close()
    {
        Throwables.maybeFail(Throwables.close(null, entries, partitions));
    }
}
