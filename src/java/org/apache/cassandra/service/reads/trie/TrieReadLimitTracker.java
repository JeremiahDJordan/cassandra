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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.MessageParams;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.LocalReadSizeTooLargeException;
import org.apache.cassandra.db.filter.TombstoneOverwhelmingException;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.guardrails.Threshold;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.sstable.format.trie.LiveSummary;
import org.apache.cassandra.net.ParamType;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestSensors;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/// Tracks row, per-partition, logical-byte, local-read-size, and scanned-tombstone limits for a local trie read.
final class TrieReadLimitTracker
{
    private static final Logger logger = LoggerFactory.getLogger(TrieReadLimitTracker.class);

    final ReadCommand command;
    final ColumnFamilyStore cfs;
    final TableMetadata currentMeta;
    final boolean singlePartition;
    final DataLimits limits;
    final int rowLimit;
    final int bytesLimit;

    final Threshold.GuardedCounter tombstoneCounter;
    final boolean trackLocalReadSize;
    final long localReadSizeWarnBytes;
    final long localReadSizeFailBytes;
    @Nullable
    final DataStorageSpec.LongBytesBound localReadSizeFailThreshold;

    int rowCount;
    long logicalLiveDataSize;
    long localReadSizeBytes;
    boolean hasMoreData;
    boolean stopAll;
    @Nullable
    DecoratedKey lastPartitionKey;
    byte[] lastCkBuf = new byte[128];
    int lastCkLen;
    private boolean lastClusteringKnown = true;
    final List<TrieReadResponse.TruncatedPartition> truncatedPartitions = new ArrayList<>();
    int visitedTombstones;
    @Nullable
    DecoratedKey currentPartitionKey;

    TrieReadLimitTracker(ReadCommand command, ColumnFamilyStore cfs, TableMetadata currentMeta, boolean singlePartition)
    {
        this.command = command;
        this.cfs = cfs;
        this.currentMeta = currentMeta;
        this.singlePartition = singlePartition;
        this.limits = command.limits();
        this.rowLimit = limits.count();
        this.bytesLimit = limits.bytes();

        Threshold tombstoneGuardrail = !SchemaConstants.isLocalSystemKeyspace(currentMeta.keyspace)
                                       ? Guardrails.scannedTombstones
                                       : Threshold.NEVER_TRIGGERED;
        this.tombstoneCounter = tombstoneGuardrail.newCounter(() -> command.toCQLString(Redaction.REDACT), false, null);

        DataStorageSpec.LongBytesBound warnSize = DatabaseDescriptor.getLocalReadSizeWarnThreshold();
        DataStorageSpec.LongBytesBound failSize = DatabaseDescriptor.getLocalReadSizeFailThreshold();
        this.trackLocalReadSize = command.isTrackingWarnings()
                                  && !SchemaConstants.isSystemKeyspace(currentMeta.keyspace)
                                  && (warnSize != null || failSize != null);
        this.localReadSizeWarnBytes = warnSize == null ? -1L : warnSize.toBytes();
        this.localReadSizeFailBytes = failSize == null ? -1L : failSize.toBytes();
        this.localReadSizeFailThreshold = failSize;
    }

    boolean isGlobalLimitReached()
    {
        return rowCount >= rowLimit || (bytesLimit != DataLimits.NO_LIMIT && logicalLiveDataSize >= bytesLimit);
    }

    boolean admitsRow(DecoratedKey dk, int rowsInPartition, int perPartitionAllowed, boolean hasRowInPartition)
    {
        if (isGlobalLimitReached())
        {
            hasMoreData = true;
            stopAll = true;
            return false;
        }
        if (rowsInPartition >= perPartitionAllowed)
        {
            if (singlePartition)
            {
                hasMoreData = true;
                stopAll = true;
            }
            else if (hasRowInPartition)
            {
                truncatedPartitions.add(new TrieReadResponse.TruncatedPartition(dk.getKey(), Arrays.copyOf(lastCkBuf, lastCkLen)));
            }
            return false;
        }
        return true;
    }

    boolean limitReachedAfterRow(DecoratedKey dk, int rowsInPartition, int perPartitionAllowed)
    {
        if (isGlobalLimitReached())
        {
            hasMoreData = true;
            stopAll = true;
            return true;
        }
        if (rowsInPartition >= perPartitionAllowed)
        {
            if (singlePartition)
            {
                hasMoreData = true;
                stopAll = true;
            }
            else
            {
                truncatedPartitions.add(new TrieReadResponse.TruncatedPartition(dk.getKey(), Arrays.copyOf(lastCkBuf, lastCkLen)));
            }
            return true;
        }
        return false;
    }

    /// Whether a whole partition with `rows` rows can be returned without reaching a limit, not even with its last row.
    boolean admitsWholePartition(int rows, int perPartitionAllowed)
    {
        return bytesLimit == DataLimits.NO_LIMIT && rows < rowLimit - rowCount && rows < perPartitionAllowed;
    }

    /// Counts a partition returned whole. The clustering of its last row is not known.
    void addWholePartition(DecoratedKey dk, LiveSummary summary)
    {
        rowCount += summary.rowCount;
        logicalLiveDataSize += summary.dataSize;
        addLocalReadSize(summary.dataSize + summary.staticDataSize);
        lastPartitionKey = dk;
        lastClusteringKnown = false;
    }

    /// The path of the clustering of the last row, or null if no row was returned or it is not known.
    @Nullable
    byte[] lastClusteringPath()
    {
        return rowCount > 0 && lastClusteringKnown ? Arrays.copyOf(lastCkBuf, lastCkLen) : null;
    }

    void setLastClustering(DecoratedKey dk, byte[] clustering, int length)
    {
        lastPartitionKey = dk;
        lastClusteringKnown = true;
        if (lastCkBuf.length < length)
            lastCkBuf = new byte[Math.max(length, lastCkBuf.length * 2)];
        System.arraycopy(clustering, 0, lastCkBuf, 0, length);
        lastCkLen = length;
    }

    long clusteringDataSize(byte[] clustering, int length)
    {
        if (bytesLimit == DataLimits.NO_LIMIT)
            return length;
        return currentMeta.comparator.clusteringFromByteComparable(ByteBufferAccessor.instance,
                                                                   v -> ByteSource.preencoded(clustering, 0, length),
                                                                   TrieBackedPartition.BYTE_COMPARABLE_VERSION).dataSize();
    }

    void addLocalReadSize(long delta)
    {
        if (!trackLocalReadSize || delta <= 0L)
            return;
        localReadSizeBytes += delta;
        checkLocalReadSize(localReadSizeBytes);
    }

    void recordLocalReadSizeMetric()
    {
        if (trackLocalReadSize)
            cfs.metric.localReadSize.update(localReadSizeBytes);
    }

    private void checkLocalReadSize(long bytes)
    {
        if (!trackLocalReadSize)
            return;
        if (localReadSizeFailBytes != -1L && bytes >= localReadSizeFailBytes)
        {
            String msg = String.format("Query %s attempted to read %d bytes but max allowed is %s; query aborted (see local_read_size_fail_threshold)",
                                       command.toCQLString(Redaction.REDACT), bytes, localReadSizeFailThreshold);
            Tracing.trace(msg);
            MessageParams.remove(ParamType.LOCAL_READ_SIZE_WARN);
            MessageParams.add(ParamType.LOCAL_READ_SIZE_FAIL, bytes);
            throw new LocalReadSizeTooLargeException(msg);
        }
        else if (localReadSizeWarnBytes != -1L && bytes >= localReadSizeWarnBytes)
        {
            MessageParams.add(ParamType.LOCAL_READ_SIZE_WARN, bytes);
        }
    }

    void countVisitedTombstone()
    {
        visitedTombstones++;
        try
        {
            tombstoneCounter.add(1);
        }
        catch (InvalidRequestException e)
        {
            cfs.metric.tombstoneFailures.inc();
            DecoratedKey errKey = currentPartitionKey != null ? currentPartitionKey : lastPartitionKey;
            if (errKey == null)
                errKey = currentMeta.partitioner.decorateKey(ByteBufferUtil.EMPTY_BYTE_BUFFER);
            throw new TombstoneOverwhelmingException(visitedTombstones,
                                                     command.toCQLString(Redaction.REDACT),
                                                     currentMeta,
                                                     errKey,
                                                     Clustering.EMPTY);
        }
    }

    void recordMetricsAndWarnings()
    {
        RequestSensors sensors = RequestTracker.instance.get();
        if (sensors != null)
            sensors.incrementSensor(Context.from(command), Type.READ_BYTES, logicalLiveDataSize);
        boolean isTombstoneWarningTriggered = tombstoneCounter.checkAndTriggerWarning();
        cfs.metric.incLiveRows(rowCount);
        cfs.metric.incTombstones(visitedTombstones, isTombstoneWarningTriggered);
        if (isTombstoneWarningTriggered)
        {
            MessageParams.add(ParamType.TOMBSTONE_WARNING, visitedTombstones);
            logger.warn("Read {} live rows and {} tombstone cells for query {}",
                        rowCount, visitedTombstones, command.toCQLString(Redaction.REDACT));
        }
    }
}
