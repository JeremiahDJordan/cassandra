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
import java.nio.ByteBuffer;

import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.tries.OnDiskCursor;
import org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.schema.TableMetadata;

/// A partition of a [TrieTableFormat] sstable of another node, with its frame as that has it in `Data.db` up to the trailer (see
/// [TrieTablePartitionIndex]).
public final class TrieTablePartitionFrame
{
    /// Reads the frames of an sstable that was written with `header` and has its columns numbered as given.
    public static final class Reader
    {
        private final TableMetadata metadata;
        private final SerializationHeader header;
        private final TrieTableSerDe.ContentSerDe contentSerDe;
        private final TrieTableSerDe.MarkerSerDe markerSerDe;
        private final TrieSchemaNormalizer.Remapping remapping;

        public Reader(TableMetadata tableMetadata, SerializationHeader header, Version version, int[] staticIndexes, int[] regularIndexes)
        {
            // As a writer of the table has it.
            this.metadata = TrieBackedPartition.withDroppedColumns(tableMetadata, header.columns());
            this.header = header;
            DeserializationHelper helper = new DeserializationHelper(metadata, version.correspondingMessagingVersion(), DeserializationHelper.Flag.LOCAL);
            this.contentSerDe = new TrieTableSerDe.ContentSerDe(header, helper, metadata.isCounter());
            this.markerSerDe = new TrieTableSerDe.MarkerSerDe(header);
            // The stats of the header don't bound the timestamps.
            this.remapping = TrieSchemaNormalizer.remapping(metadata, header.columns(), staticIndexes, regularIndexes, EncodingStats.TIMESTAMP_EPOCH);
        }

        /// Reads the frame that `data` has, which must not change while the result is used.
        public TrieTablePartitionFrame read(ByteBuffer data) throws IOException
        {
            OnDiskDeletionAwareTrie<Object, TrieTombstoneMarker> trie = OnDiskDeletionAwareTrie.open(data,
                                                                                                    contentSerDe,
                                                                                                    markerSerDe,
                                                                                                    TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                                                                                    data.remaining());
            try (OnDiskDeletionAwareTrie.PositionedTail<Object, TrieTombstoneMarker> root = trie.openAtRoot())
            {
                TrieTablePartitionData partitionData = TrieTablePartitions.partitionData(root.rootContent, data.remaining());
                TrieBackedPartition partition = TrieTableReader.wrapPartitionTrie(metadata.partitioner.decorateKey(partitionData.key),
                                                                                  partitionData,
                                                                                  root.tailTrie,
                                                                                  header,
                                                                                  remapping);
                long childrenEnd = partitionData.liveSummary != null && remapping.isIdentity() ? root.cursor().currentNodeChildrenEnd() : OnDiskCursor.NO_CHILD;
                return new TrieTablePartitionFrame(data, partitionData, childrenEnd, header, partition);
            }
        }
    }

    final ByteBuffer data;
    final TrieTablePartitionData partitionData;
    /// Where the children of the root end, or [OnDiskCursor#NO_CHILD] if what is below the root cannot be copied to a writer of the
    /// table.
    final long childrenEnd;
    final SerializationHeader header;
    private final TrieBackedPartition partition;

    private TrieTablePartitionFrame(ByteBuffer data, TrieTablePartitionData partitionData, long childrenEnd, SerializationHeader header, TrieBackedPartition partition)
    {
        this.data = data;
        this.partitionData = partitionData;
        this.childrenEnd = childrenEnd;
        this.header = header;
        this.partition = partition;
    }

    /// The partition with the columns of the table.
    public TrieBackedPartition partition()
    {
        return partition;
    }
}
