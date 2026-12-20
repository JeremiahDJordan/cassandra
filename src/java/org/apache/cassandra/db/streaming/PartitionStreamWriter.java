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

import java.io.IOError;
import java.io.IOException;
import java.util.List;

import javax.annotation.Nullable;

import net.jpountz.lz4.LZ4Compressor;
import net.jpountz.lz4.LZ4Factory;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.DeserializationHelper;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.SerializationHelper;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredSerializer;
import org.apache.cassandra.io.sstable.SSTableSimpleIterator;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReader.PartitionPositionBounds;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.util.BufferedDataOutputStreamPlus;
import org.apache.cassandra.io.util.ChecksummedRandomAccessReader;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.ProgressInfo;
import org.apache.cassandra.streaming.StreamManager;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.StreamingDataOutputPlus;
import org.apache.cassandra.streaming.async.StreamCompressionSerializer;
import org.apache.cassandra.utils.ByteBufferUtil;

/** Writes partition streams which cannot use the original data file sections or compressed chunks. */
final class PartitionStreamWriter extends BufferedDataOutputStreamPlus
{
    private final LZ4Compressor compressor = LZ4Factory.fastestInstance().fastCompressor();
    private final StreamingDataOutputPlus out;
    private final StreamSession session;
    private final int version;
    private final long total;
    private final String filename;
    private final StreamManager.StreamRateLimiter limiter;
    private long flushed;

    PartitionStreamWriter(String filename, long total, @Nullable StreamingDataOutputPlus out, @Nullable StreamSession session, int version)
    {
        super(CassandraStreamWriter.DEFAULT_CHUNK_SIZE);
        this.filename = filename;
        this.total = total;
        this.out = out;
        this.session = session;
        this.version = version;
        this.limiter = session == null ? null : StreamManager.getRateLimiter(session.peer);
    }

    @Override
    public long position()
    {
        return flushed + buffer.position();
    }

    @Override
    protected void doFlush(int count) throws IOException
    {
        int length = buffer.position();
        if (length == 0)
            return;

        flushed += length;
        if (out != null)
        {
            buffer.flip();
            out.writeToChannel(StreamCompressionSerializer.serialize(compressor, buffer, version), limiter);
            session.progress(filename, ProgressInfo.Direction.OUT, flushed, length, total);
        }
        buffer.clear();
    }

    static SerializationHeader headerForLegacyReceiver(SerializationHeader source)
    {
        // The minimum covers the whole SSTable, including partitions outside the requested ranges.
        // A 4.x receiver stores it as a signed int, even for sections without any tombstones.
        EncodingStats stats = source.stats();
        if (Integer.toUnsignedLong((int) stats.minLocalDeletionTime) <= Cell.MAX_DELETION_TIME_2038_LEGACY_CAP)
            return source;
        return source.withStats(new EncodingStats(stats.minTimestamp, EncodingStats.DELETION_TIME_EPOCH, stats.minTTL));
    }

    private static RandomAccessReader openReader(SSTableReader sstable) throws IOException
    {
        if (!sstable.compression && sstable.descriptor.fileFor(Components.CRC).exists())
            return ChecksummedRandomAccessReader.open(sstable.descriptor.fileFor(Components.DATA),
                                                       sstable.descriptor.fileFor(Components.CRC),
                                                       sstable.getDataFileSliceDescriptor().sliceStart);
        return sstable.openDataReaderForScan();
    }

    // The receiver stops at the uncompressed byte count in the header. Changing the deletion time encoding
    // can change the length of every partition, so count the bytes before announcing the stream.
    static long serializedSize(SSTableReader sstable, TableMetadata metadata, List<PartitionPositionBounds> sections,
                               Version target, SerializationHeader columns) throws IOException
    {
        try (PartitionStreamWriter writer = new PartitionStreamWriter(sstable.getFilename(), 0, null, null, 0))
        {
            writer.write(sstable, metadata, sections, target, columns);
            return writer.position();
        }
    }

    void write(SSTableReader sstable, TableMetadata metadata, List<PartitionPositionBounds> sections,
               Version target, SerializationHeader columns) throws IOException
    {
        Version source = sstable.descriptor.version;
        boolean validate = out == null && !target.hasUIntDeletionTime();
        try (RandomAccessReader in = openReader(sstable))
        {
            DeserializationHelper reader = new DeserializationHelper(metadata, source.correspondingMessagingVersion(), DeserializationHelper.Flag.PRESERVE_SIZE);
            SerializationHelper writer = new SerializationHelper(columns.forSSTableVersion(target));
            for (PartitionPositionBounds section : sections)
            {
                in.seek(section.lowerPosition);
                while (in.getFilePointer() < section.upperPosition)
                {
                    if (source.hasUIntDeletionTime() == target.hasUIntDeletionTime())
                    {
                        // Only the compressor differs. Read through the sstable's local decompressor.
                        buffer.limit((int) Math.min(buffer.capacity(), section.upperPosition - in.getFilePointer()));
                        in.readFully(buffer);
                        buffer.position(buffer.limit());
                        flush();
                        continue;
                    }

                    long previous = position();
                    ByteBufferUtil.writeWithShortLength(ByteBufferUtil.readWithShortLength(in), this);
                    DeletionTime deletion = DeletionTime.getSerializer(source).deserialize(in);
                    if (validate)
                        checkDeletion(deletion);
                    DeletionTime.getSerializer(target).serialize(deletion, this);
                    SSTableSimpleIterator rows = SSTableSimpleIterator.create(metadata, in, sstable.header, reader, deletion);
                    int messagingVersion = target.correspondingMessagingVersion();
                    if (sstable.header.hasStatic())
                    {
                        Row row = rows.readStaticRow();
                        if (validate)
                            checkTimes(row);
                        UnfilteredSerializer.serializer.serializeStaticRow(row, writer, this, messagingVersion);
                    }
                    while (rows.hasNext())
                    {
                        long start = position();
                        Unfiltered row = rows.next();
                        if (validate)
                            checkTimes(row);
                        UnfilteredSerializer.serializer.serialize(row, writer, this, start - previous, messagingVersion);
                        previous = start;
                    }
                    UnfilteredSerializer.serializer.writeEndOfPartition(this);
                }
                if (in.getFilePointer() != section.upperPosition)
                    throw new IOException("Partition crosses section boundary in " + filename);
            }
        }
        catch (IOError e)
        {
            // SSTableSimpleIterator wraps read failures because Iterator.hasNext cannot throw IOException.
            if (e.getCause() instanceof IOException)
                throw (IOException) e.getCause();
            throw e;
        }
        flush();
        if (out != null && flushed != total)
            throw new IOException("Streamed " + flushed + " bytes of " + filename + " but announced " + total);
    }

    private void checkTimes(Unfiltered item) throws IOException
    {
        if (!item.isRow())
        {
            RangeTombstoneMarker marker = (RangeTombstoneMarker) item;
            if (marker.isOpen(false))
                checkDeletion(marker.openDeletionTime(false));
            if (marker.isClose(false))
                checkDeletion(marker.closeDeletionTime(false));
            return;
        }

        Row row = (Row) item;
        checkDeletion(row.deletion().time());
        if (row.primaryKeyLivenessInfo().isExpiring())
            checkTime(row.primaryKeyLivenessInfo().localExpirationTime(), "expiration");
        for (ColumnData column : row)
        {
            if (column instanceof ComplexColumnData)
            {
                ComplexColumnData complex = (ComplexColumnData) column;
                checkDeletion(complex.complexDeletion());
                for (Cell<?> cell : complex)
                    checkCell(cell);
            }
            else
                checkCell((Cell<?>) column);
        }
    }

    private void checkCell(Cell<?> cell) throws IOException
    {
        if (cell.isExpiring() || cell.isTombstone())
            checkTime(cell.localDeletionTime(), cell.isExpiring() ? "expiration" : "deletion");
    }

    private void checkDeletion(DeletionTime deletion) throws IOException
    {
        if (!deletion.isLive())
            checkTime(deletion.localDeletionTime(), "deletion");
    }

    private void checkTime(long time, String kind) throws IOException
    {
        if (time > Cell.MAX_DELETION_TIME_2038_LEGACY_CAP)
            throw new IOException("Cannot stream " + filename + " to a pre-5.0 node because its " + kind +
                                  " time is after 2038-01-19T03:14:06Z. Please upgrade the receiving node to 5.0 or later.");
    }
}
