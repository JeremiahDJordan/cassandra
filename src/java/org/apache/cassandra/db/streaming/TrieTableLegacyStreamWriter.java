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
import java.util.Collections;
import java.util.List;

import net.jpountz.lz4.LZ4Compressor;
import net.jpountz.lz4.LZ4Factory;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.SerializationHelper;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredSerializer;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.io.util.BufferedDataOutputStreamPlus;
import org.apache.cassandra.io.util.CountingDataOutputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.ProgressInfo;
import org.apache.cassandra.streaming.StreamManager;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.StreamingDataOutputPlus;
import org.apache.cassandra.streaming.async.StreamCompressionSerializer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.memory.BufferPools;

/// Fallback stream writer for [TrieTableReader] when whole-SSTable streaming cannot be used (partial token ranges,
/// `stream_entire_sstables = false`, or peers older than `VERSION_DS_23`).
///
/// Streams the matching partitions in standard Big-format wire encoding through LZ4 [StreamCompressionSerializer]
/// chunks so any peer's [CassandraStreamReader] can ingest them transparently.
public final class TrieTableLegacyStreamWriter
{
    private static final int CHUNK_SIZE = 64 * 1024;

    private final TrieTableReader sstable;
    private final List<Range<Token>> normalizedRanges;
    private final StreamOperation operation;
    private final long estimatedKeys;
    private final StreamSession session;
    private final StreamManager.StreamRateLimiter limiter;
    private final LZ4Compressor compressor = LZ4Factory.fastestInstance().fastCompressor();

    public TrieTableLegacyStreamWriter(TrieTableReader sstable,
                                       List<Range<Token>> normalizedRanges,
                                       StreamOperation operation,
                                       long estimatedKeys,
                                       StreamSession session)
    {
        this.sstable = sstable;
        this.normalizedRanges = normalizedRanges;
        this.operation = operation;
        this.estimatedKeys = estimatedKeys;
        this.session = session;
        this.limiter = StreamManager.getRateLimiter(session.peer);
    }

    public void write(StreamingDataOutputPlus out, int protocolVersion) throws IOException
    {
        Version wireVersion = BigFormat.getInstance().getLatestVersion();
        // Both passes present the partitions with the same metadata, so that the second writes what the first counted.
        TableMetadata metadata = sstable.storedMetadata();
        SerializationHeader header = new SerializationHeader(true,
                                                             metadata,
                                                             metadata.regularAndStaticColumns(),
                                                             sstable.header.stats());

        // Pass 1: measure exact Big-format stream length in constant memory.
        CountingDataOutputPlus counter = new CountingDataOutputPlus();
        serializeAllPartitions(metadata, header, wireVersion, counter);
        long totalBytes = counter.position();

        List<SSTableReader.PartitionPositionBounds> syntheticSections =
            totalBytes > 0
            ? Collections.singletonList(new SSTableReader.PartitionPositionBounds(0L, totalBytes))
            : Collections.emptyList();

        CassandraStreamHeader streamHeader = CassandraStreamHeader.builder()
                                                                  .withSSTableVersion(wireVersion)
                                                                  .withSSTableLevel(operation.keepSSTableLevel() ? sstable.getSSTableLevel() : 0)
                                                                  .withEstimatedKeys(estimatedKeys)
                                                                  .withSections(syntheticSections)
                                                                  .withCompressionInfo(null)
                                                                  .withSerializationHeader(header.toComponent())
                                                                  .isEntireSSTable(false)
                                                                  .withComponentManifest(null)
                                                                  .withFirstKey(sstable.getFirst())
                                                                  .withTableId(metadata.id)
                                                                  .build();
        CassandraStreamHeader.serializer.serialize(streamHeader, out, protocolVersion);
        out.flush();

        if (totalBytes == 0)
            return;

        // Pass 2: stream matching partitions in 64 KiB LZ4-compressed stream chunks.
        String filename = sstable.descriptor.fileFor(Components.DATA).toString();
        ByteBuffer chunkBuf = BufferPools.forNetworking().get(CHUNK_SIZE, BufferType.OFF_HEAP);
        try
        {
            ChunkedStreamOutput chunkOut = new ChunkedStreamOutput(chunkBuf, out, filename, totalBytes, protocolVersion);
            serializeAllPartitions(metadata, header, wireVersion, chunkOut);
            if (chunkOut.position() != totalBytes)
                throw new IOException(String.format("Streamed %d bytes of %s, but announced %d", chunkOut.position(), filename, totalBytes));
            chunkOut.flush();
            out.flush();
        }
        finally
        {
            BufferPools.forNetworking().put(chunkBuf);
        }
    }

    private void serializeAllPartitions(TableMetadata metadata, SerializationHeader header, Version wireVersion, DataOutputPlus out) throws IOException
    {
        int messagingVersion = wireVersion.correspondingMessagingVersion();
        SerializationHelper helper = new SerializationHelper(header);
        try (ISSTableScanner scanner = sstable.getScanner(normalizedRanges, metadata))
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    if (partition.isEmpty())
                        continue;

                    long partStart = out.position();
                    ByteBufferUtil.writeWithShortLength(partition.partitionKey().getKey(), out);
                    DeletionTime.getSerializer(wireVersion).serialize(partition.partitionLevelDeletion(), out);

                    if (header.hasStatic())
                    {
                        Row staticRow = partition.staticRow();
                        UnfilteredSerializer.serializer.serializeStaticRow(staticRow != null ? staticRow : Rows.EMPTY_STATIC_ROW,
                                                                           helper,
                                                                           out,
                                                                           messagingVersion);
                    }

                    long prevRowStart = out.position() - partStart;
                    while (partition.hasNext())
                    {
                        Unfiltered u = partition.next();
                        long curPos = out.position() - partStart;
                        UnfilteredSerializer.serializer.serialize(u, helper, out, curPos - prevRowStart, messagingVersion);
                        prevRowStart = curPos;
                    }
                    UnfilteredSerializer.serializer.writeEndOfPartition(out);
                }
            }
        }
    }

    private final class ChunkedStreamOutput extends BufferedDataOutputStreamPlus
    {
        private final StreamingDataOutputPlus target;
        private final String filename;
        private final long totalBytes;
        private final int protocolVersion;
        private long progress;

        ChunkedStreamOutput(ByteBuffer buffer,
                            StreamingDataOutputPlus target,
                            String filename,
                            long totalBytes,
                            int protocolVersion)
        {
            super(null, buffer);
            this.target = target;
            this.filename = filename;
            this.totalBytes = totalBytes;
            this.protocolVersion = protocolVersion;
        }

        @Override
        public boolean hasPosition()
        {
            return true;
        }

        @Override
        public long position()
        {
            return progress + buffer.position();
        }

        @Override
        protected void doFlush(int count) throws IOException
        {
            buffer.flip();
            int len = buffer.remaining();
            if (len > 0)
            {
                target.writeToChannel(StreamCompressionSerializer.serialize(compressor, buffer, protocolVersion), limiter);
                progress += len;
                session.progress(filename, ProgressInfo.Direction.OUT, progress, len, totalBytes);
            }
            buffer.clear();
        }
    }
}
