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

package org.apache.cassandra.db.streaming;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.rows.SerializationHelper;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitions;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.ProgressInfo;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.StreamingDataOutputPlus;
import org.apache.cassandra.utils.memory.BufferPools;

/// Streams the partitions of a trie sstable that are in the given ranges to a peer that reads such sstables, without decoding them.
///
/// The [CassandraStreamHeader] has the version of the sstable and is not of an entire one. What follows it is compressed in
/// chunks: the numbers of the static and of the regular columns, the version of [BigFormat] that rows are in, and then the
/// partitions. Each starts with a byte that says how it is given, [#FRAME] with its length and the frame that `Data.db` has it
/// in up to the trailer, or [#ROWS] with the partition as [TrieTableLegacyStreamWriter] has it. The peer holds a frame in
/// memory, so large ones are given as rows, as are those whose checksums can't be checked. After the last one comes [#END].
final class TrieTableStreamWriter
{
    private static final Logger logger = LoggerFactory.getLogger(TrieTableStreamWriter.class);

    static final int END = 0;
    static final int FRAME = 1;
    static final int ROWS = 2;

    static final int MAX_FRAME_LENGTH = 4 << 20;

    private final TrieTableReader sstable;
    private final CassandraStreamHeader header;
    private final List<Range<Token>> normalizedRanges;
    private final StreamSession session;

    /// @param header the one for the partitions in `normalizedRanges`
    TrieTableStreamWriter(TrieTableReader sstable, CassandraStreamHeader header, List<Range<Token>> normalizedRanges, StreamSession session)
    {
        this.sstable = sstable;
        this.header = header;
        this.normalizedRanges = normalizedRanges;
        this.session = session;
    }

    void write(StreamingDataOutputPlus out, int protocolVersion) throws IOException
    {
        CassandraStreamHeader.serializer.serialize(header, out, protocolVersion);
        out.flush();

        String filename = sstable.getFilename();
        long totalSize = header.size();
        ByteBuffer buffer = BufferPools.forNetworking().get(ChunkedStreamOutput.CHUNK_SIZE, BufferType.OFF_HEAP);
        try
        {
            ChunkedStreamOutput chunks = new ChunkedStreamOutput(buffer, out, session, filename, totalSize, protocolVersion);
            writePartitions(chunks);
            chunks.flush();
            out.flush();
        }
        finally
        {
            BufferPools.forNetworking().put(buffer);
        }
        // What was sent can be less than the partitions take in the sstable.
        if (totalSize > 0)
            session.progress(filename, ProgressInfo.Direction.OUT, totalSize, 0, totalSize);
    }

    private void writePartitions(DataOutputPlus out) throws IOException
    {
        writeIndexes(sstable.footer().staticIndexes, out);
        writeIndexes(sstable.footer().regularIndexes, out);
        // That of the peer can be another one.
        Version rowsVersion = BigFormat.getInstance().getLatestVersion();
        out.writeUTF(rowsVersion.toString());
        TableMetadata metadata = sstable.storedMetadata();
        SerializationHeader rowsHeader = sstable.header;
        SerializationHelper helper = new SerializationHelper(rowsHeader);
        try (TrieTableReader.Scan scan = sstable.openVerifyingScan())
        {
            if (!scan.isVerifying())
                logger.warn("Damaged values of {} can be streamed, as its checksums are missing or incomplete", sstable.getFilename());
            for (Range<Token> range : normalizedRanges)
            {
                Range<PartitionPosition> bounds = Range.makeRowRange(range);
                try (TrieTablePartitions partitions = scan.partitions(bounds))
                {
                    while (partitions.advance())
                    {
                        if (scan.isVerifying())
                        {
                            long root = partitions.root();
                            long start = scan.frameStart(root);
                            if (root - start <= MAX_FRAME_LENGTH)
                            {
                                out.writeByte(FRAME);
                                out.writeUnsignedVInt32((int) (root - start));
                                scan.copyTo(start, root, out);
                                continue;
                            }
                        }
                        out.writeByte(ROWS);
                        try (UnfilteredRowIterator rows = scan.partition(partitions, metadata).unfilteredIterator())
                        {
                            TrieTableLegacyStreamWriter.serializePartition(rows, rowsHeader, helper, rowsVersion, out);
                        }
                    }
                }
            }
        }
        out.writeByte(END);
    }

    private static void writeIndexes(int[] indexes, DataOutputPlus out) throws IOException
    {
        for (int index : indexes)
            out.writeVInt32(index);
    }
}
