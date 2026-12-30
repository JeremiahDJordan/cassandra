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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitionFrame;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.TrackedDataInputPlus;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.ProgressInfo;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.compress.StreamCompressionInputStream;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;

/// Reads what [TrieTableStreamWriter] writes.
final class TrieTableStreamReader extends CassandraStreamReader
{
    private static final Logger logger = LoggerFactory.getLogger(TrieTableStreamReader.class);

    TrieTableStreamReader(StreamMessageHeader header, CassandraStreamHeader streamHeader, StreamSession session, int protocolVersion)
    {
        super(header, streamHeader, session, protocolVersion);
    }

    @Override
    public SSTableMultiWriter read(DataInputPlus inputPlus) throws Throwable
    {
        long totalSize = totalSize();
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(tableId);
        if (cfs == null)
            // schema was dropped during streaming
            throw new IllegalStateException("Table " + tableId + " was dropped during streaming");

        logger.debug("[Stream #{}] Start receiving partitions of trie sstable #{} from {}, repairedAt = {}, size = {}, ks = '{}', table = '{}', pendingRepair = '{}'.",
                     session.planId(), fileSeqNum, session.peer, repairedAt, totalSize, cfs.getKeyspaceName(), cfs.getTableName(), pendingRepair);

        SSTableFormat<?, ?> selectedFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        SSTableMultiWriter writer = null;
        try (StreamCompressionInputStream stream = new StreamCompressionInputStream(inputPlus, protocolVersion))
        {
            TrackedDataInputPlus in = new TrackedDataInputPlus(stream);
            // Not in the format of the sender, unless this node writes that too.
            writer = createWriter(cfs, totalSize, repairedAt, pendingRepair, selectedFormat);
            readPartitions(cfs.metadata(), in, writer, totalSize);
            return writer;
        }
        catch (Throwable e)
        {
            logger.warn("[Stream {}] Error while reading partitions of a trie sstable from stream on ks='{}' and table='{}'.",
                        session.planId(), cfs.getKeyspaceName(), cfs.getTableName(), e);
            if (writer != null)
                e = writer.abort(e);
            throw e;
        }
    }

    private void readPartitions(TableMetadata metadata, TrackedDataInputPlus in, SSTableMultiWriter writer, long totalSize) throws IOException
    {
        SerializationHeader sourceHeader = getHeader(metadata);
        int[] staticIndexes = readIndexes(in, header.getStaticColumns().size());
        int[] regularIndexes = readIndexes(in, header.getRegularColumns().size());
        Version rowsVersion = BigFormat.getInstance().getVersion(in.readUTF());
        if (!rowsVersion.isCompatibleForStreaming())
            throw new IOException("Cannot read rows of version " + rowsVersion + " in a stream of a trie sstable");
        TrieTablePartitionFrame.Reader frames = new TrieTablePartitionFrame.Reader(metadata, sourceHeader, inputVersion, staticIndexes, regularIndexes);
        StreamDeserializer rows = new StreamDeserializer(metadata, in, rowsVersion, sourceHeader, session, writer);
        String sequenceName = writer.getFilename() + '-' + fileSeqNum;
        byte[] buffer = new byte[0];
        long lastBytesRead = 0;
        for (int kind = in.readUnsignedByte(); kind != TrieTableStreamWriter.END; kind = in.readUnsignedByte())
        {
            switch (kind)
            {
                case TrieTableStreamWriter.FRAME:
                    int length = in.readUnsignedVInt32();
                    if (length <= 0 || length > TrieTableStreamWriter.MAX_FRAME_LENGTH)
                        throw new IOException("Invalid length " + length + " of a partition of a trie sstable");
                    if (buffer.length < length)
                        buffer = new byte[Math.min(Math.max(length, 2 * buffer.length), TrieTableStreamWriter.MAX_FRAME_LENGTH)];
                    in.readFully(buffer, 0, length);
                    TrieTablePartitionFrame frame = frames.read(ByteBuffer.wrap(buffer, 0, length).slice());
                    rows.checkOwnership(frame.partition().partitionKey());
                    writer.appendFrame(frame);
                    break;
                case TrieTableStreamWriter.ROWS:
                    writePartition(rows, writer);
                    break;
                default:
                    throw new IOException("Unknown kind " + kind + " of a partition of a trie sstable");
            }
            long bytesRead = in.getBytesRead();
            session.progress(sequenceName, ProgressInfo.Direction.IN, Math.min(bytesRead, totalSize), bytesRead - lastBytesRead, totalSize);
            lastBytesRead = bytesRead;
        }
        if (totalSize > 0)
            session.progress(sequenceName, ProgressInfo.Direction.IN, totalSize, in.getBytesRead() - lastBytesRead, totalSize);
    }

    private static int[] readIndexes(DataInputPlus in, int count) throws IOException
    {
        int[] indexes = new int[count];
        for (int i = 0; i < count; i++)
            indexes[i] = in.readVInt32();
        return indexes;
    }
}
