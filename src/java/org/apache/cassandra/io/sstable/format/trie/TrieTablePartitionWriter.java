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
import java.util.Arrays;
import javax.annotation.Nullable;

import com.google.common.base.Predicates;

import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.ForwardOnDiskTrieWriter;
import org.apache.cassandra.db.tries.InMemoryRangeTrie;
import org.apache.cassandra.db.tries.OnDiskNodeWriter;
import org.apache.cassandra.db.tries.OnDiskTrieWriter;
import org.apache.cassandra.db.tries.RangeCursor;
import org.apache.cassandra.db.tries.RangeTrie;
import org.apache.cassandra.db.tries.Trie;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.db.tries.TrieSpaceExhaustedException;
import org.apache.cassandra.io.util.DataOutputPlus;

/// Writes the deletion-aware trie of one partition of a [TrieTableFormat] sstable as its content arrives in ascending
/// order of paths, without holding the partition in memory.
///
/// The live content (rows, complex column markers and cells) is written by a [ForwardOnDiskTrieWriter] as it is given,
/// which keeps only the nodes on the path of the last entry. The deletions of the partition, which make the deletion
/// branch at its root, are collected in memory and written when the partition is finished, followed by its root.
final class TrieTablePartitionWriter implements AutoCloseable
{
    private final DataOutputPlus out;
    private final OnDiskTrieWriter.DataSerializer<Object> contentSerializer;
    private final OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker> markerSerializer;
    /// Given the live content as it is added.
    private final LiveSummary.Collector liveSummary;

    private ForwardOnDiskTrieWriter<Object> live;
    @Nullable
    private InMemoryRangeTrie<TrieTombstoneMarker> deletions;
    @Nullable
    private InMemoryRangeTrie<TrieTombstoneMarker>.Mutator<TrieTombstoneMarker> deletionMutator;

    private byte[] pathBuffer = new byte[64];

    TrieTablePartitionWriter(DataOutputPlus out,
                             OnDiskTrieWriter.DataSerializer<Object> contentSerializer,
                             OnDiskTrieWriter.DataSerializer<TrieTombstoneMarker> markerSerializer,
                             LiveSummary.Collector liveSummary)
    {
        this.liveSummary = liveSummary;
        this.out = out;
        this.contentSerializer = contentSerializer;
        this.markerSerializer = markerSerializer;
        this.live = new ForwardOnDiskTrieWriter<>(out, contentSerializer);
    }

    /// Adds live content at `path[0, length)`, which must come after the paths given so far.
    void addLive(byte[] path, int length, Object content) throws IOException
    {
        liveSummary.add(path, length, content);
        addLiveEntry(path, length, content);
    }

    private void addLiveEntry(byte[] path, int length, Object content) throws IOException
    {
        if (content instanceof CellData)
            live.addLeaf(path, length, content);
        else
            live.add(path, length, content);
    }

    /// Adds a row at `path[0, length)`, which must come after the paths given so far, with the cells that `cells` copies.
    void addLiveRow(byte[] path, int length, LivenessInfo liveness, LiveRowCopy cells) throws IOException
    {
        liveSummary.addRow(path, length, liveness, cells);
        live.addBranch(path, length, liveness, cells);
    }

    /// Adds all the content of `trie` under `prefix[0, prefixLength)`, which must come after the paths given so far.
    void addLive(byte[] prefix, int prefixLength, Trie<Object> trie) throws IOException
    {
        if (pathBuffer.length < prefixLength)
            pathBuffer = Arrays.copyOf(pathBuffer, Math.max(prefixLength, pathBuffer.length * 2));
        System.arraycopy(prefix, 0, pathBuffer, 0, prefixLength);
        try (Cursor<Object> cursor = trie.cursor(Direction.FORWARD))
        {
            TriePathReconstructor path = new TriePathReconstructor();
            Object content = BasicCursor.content(cursor, cursor.getPositionAndAssertFresh());
            while (true)
            {
                if (content != null)
                {
                    int length = prefixLength + path.keyPos;
                    if (pathBuffer.length < length)
                        pathBuffer = Arrays.copyOf(pathBuffer, Math.max(length, pathBuffer.length * 2));
                    System.arraycopy(path.keyBytes, 0, pathBuffer, prefixLength, path.keyPos);
                    liveSummary.add(pathBuffer, length, content);
                    addLiveEntry(pathBuffer, length, content);
                }
                content = cursor.advanceToContent(path);
                if (content == null)
                    break;
            }
        }
    }

    /// Adds deletions to the deletion branch of the partition.
    void addDeletion(RangeTrie<TrieTombstoneMarker> deletion)
    {
        if (deletionMutator == null)
        {
            deletions = InMemoryRangeTrie.shortLived(TrieBackedPartition.BYTE_COMPARABLE_VERSION);
            deletionMutator = deletions.mutator(TrieBackedPartition.mergeTombstoneRanges(), Predicates.alwaysFalse());
        }
        try
        {
            deletionMutator.apply(deletion);
        }
        catch (TrieSpaceExhaustedException e)
        {
            throw new IllegalStateException("The deletions of a partition exceed the space of an in-memory trie", e);
        }
    }

    /// The deletions added so far, or null if there are none.
    @Nullable
    RangeTrie<TrieTombstoneMarker> deletions()
    {
        return deletions;
    }

    /// The number of boundaries in the deletions added so far.
    int deletionBoundaryCount()
    {
        if (deletions == null)
            return 0;
        int count = 0;
        try (RangeCursor<TrieTombstoneMarker> cursor = deletions.cursor(Direction.FORWARD))
        {
            long position = cursor.getPositionAndAssertFresh();
            while (!Cursor.isExhausted(position))
            {
                TrieTombstoneMarker marker = BasicCursor.content(cursor, position);
                if (marker != null && marker.isBoundary())
                    ++count;
                position = cursor.advance();
            }
        }
        return count;
    }

    /// Writes the deletion branch, either the deletions added or `deletionBranch` if given, and the root of the
    /// partition with the content `rootContent`. Returns the position of the root and makes the writer ready for the
    /// next partition.
    long finish(Object rootContent, @Nullable RangeTrie<TrieTombstoneMarker> deletionBranch) throws IOException
    {
        RangeTrie<TrieTombstoneMarker> branch = deletionBranch != null ? deletionBranch : deletions;
        long branchRoot = 0;
        if (branch != null)
        {
            live.completeLastEntry();
            branchRoot = OnDiskTrieWriter.write(branch, markerSerializer, out, OnDiskNodeWriter.Type.IMMEDIATE);
        }
        long root = live.finish(rootContent, branchRoot);
        deletions = null;
        deletionMutator = null;
        return root;
    }

    /// Writes the root of a partition with the content `rootContent` when what is below it was copied to the output. Returns
    /// the position of the root.
    long writeRootOfCopy(Object rootContent) throws IOException
    {
        live.addBranch(pathBuffer, 0, rootContent, o -> {});
        return live.finish();
    }

    /// Drops the partition being written; what was written of it must be truncated by the caller.
    void abort()
    {
        live.close();
        live = new ForwardOnDiskTrieWriter<>(out, contentSerializer);
        deletions = null;
        deletionMutator = null;
    }

    @Override
    public void close()
    {
        live.close();
    }
}
