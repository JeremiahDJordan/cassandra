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

package org.apache.cassandra.db.streaming;

import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.ILifecycleTransaction;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.ApacheReadability;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IOOptions;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.SSTableTxnSingleStreamWriter;
import org.apache.cassandra.io.sstable.SSTableZeroCopyWriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataIntegrityMetadata;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.service.DseStartupChecks;
import org.apache.cassandra.streaming.ProgressInfo;
import org.apache.cassandra.streaming.StreamReceiver;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static java.lang.String.format;
import static org.apache.cassandra.utils.FBUtilities.prettyPrintMemory;

/**
 * CassandraEntireSSTableStreamReader reads SSTable off the wire and writes it to disk.
 */
public class CassandraEntireSSTableStreamReader implements IStreamReader
{
    private static final Logger logger = LoggerFactory.getLogger(CassandraEntireSSTableStreamReader.class);

    private static final boolean SKIP_MUTATING_STATS_AFTER_ZCS = CassandraRelevantProperties.SKIP_MUTATING_STATS_AFTER_ZCS.getBoolean();

    private final TableId tableId;
    private final StreamSession session;
    private final StreamMessageHeader messageHeader;
    private final CassandraStreamHeader header;
    private final int fileSequenceNumber;

    public CassandraEntireSSTableStreamReader(StreamMessageHeader messageHeader, CassandraStreamHeader streamHeader, StreamSession session)
    {
        if (session.getPendingRepair() != null)
        {
            // we should only ever be streaming pending repair sstables if the session has a pending repair id
            if (!session.getPendingRepair().equals(messageHeader.pendingRepair))
                throw new IllegalStateException(format("Stream Session & SSTable (%s) pendingRepair UUID mismatch.", messageHeader.tableId));
        }

        this.header = streamHeader;
        this.session = session;
        this.messageHeader = messageHeader;
        this.tableId = messageHeader.tableId;
        this.fileSequenceNumber = messageHeader.sequenceNumber;
    }

    /**
     * @param in where this reads data from
     * @return SSTable transferred
     * @throws IOException if reading the remote sstable fails. Will throw an RTE if local write fails.
     */
    @Override
    public SSTableMultiWriter read(DataInputPlus in) throws IOException
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(tableId);
        if (cfs == null)
        {
            // schema was dropped during streaming
            throw new IOException("Table " + tableId + " was dropped during streaming");
        }
        refuseWhatDseDoesNotRead();

        // An entire sstable keeps its version. Refuse it before writing anything if the node could not restart with it.
        if (!header.version.isCompatible())
            throw new IOException(format("[Stream #%s] Refused an entire sstable of version %s from %s: %s",
                                         session.planId(), header.version, session.peer,
                                         header.version.isRefusedByStorageCompatibilityMode()
                                         ? "storage_compatibility_mode " + DatabaseDescriptor.getStorageCompatibilityMode() + " doesn't read it"
                                         : "this version doesn't read it"));

        ComponentManifest manifest = header.componentManifest;
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (mode.writesApacheSSTables())
        {
            List<String> unreadable = new ArrayList<>(ApacheReadability.unreadable(mode, header.version, manifest.components(),
                                                                                   header.compressionInfo == null ? null : header.compressionInfo.parameters()));
            if (header.compressionInfo == null && manifest.components().contains(Components.COMPRESSION_INFO))
                unreadable.add("missing compression parameters for " + Components.COMPRESSION_INFO.name);
            ApacheReadability.dataStaxSAIComponents(manifest.components()).forEach(name -> unreadable.add("SAI component " + name));
            if (!unreadable.isEmpty())
                throw new IOException(format("[Stream #%s] Table %s: storage_compatibility_mode %s doesn't take from %s a whole sstable Apache Cassandra %d.0 can't read: %s",
                                             session.planId(), cfs.metadata(), mode, session.peer, mode.major, String.join("; ", unreadable)));
        }
        long totalSize = manifest.totalSize();

        logger.debug("[Stream #{}] Started receiving sstable #{} from {}, size = {}, table = {}",
                     session.planId(),
                     fileSequenceNumber,
                     session.peer,
                     prettyPrintMemory(totalSize),
                     cfs.metadata());

        SSTableTxnZeroCopyWriter writer = null;

        try
        {
            writer = createWriter(cfs, totalSize, manifest.components());
            long bytesRead = 0;
            for (Component component : manifest.components())
            {
                long length = manifest.sizeOf(component);

                logger.debug("[Stream #{}] Started receiving {} component from {}, componentSize = {}, readBytes = {}, totalSize = {}",
                             session.planId(),
                             component,
                             session.peer,
                             prettyPrintMemory(length),
                             prettyPrintMemory(bytesRead),
                             prettyPrintMemory(totalSize));

                writer.writeComponent(component, in, length);
                session.progress(writer.descriptor().fileFor(component).toString(), ProgressInfo.Direction.IN, length, length, length);
                bytesRead += length;

                logger.debug("[Stream #{}] Finished receiving {} component from {}, componentSize = {}, readBytes = {}, totalSize = {}",
                             session.planId(),
                             component,
                             session.peer,
                             prettyPrintMemory(length),
                             prettyPrintMemory(bytesRead),
                             prettyPrintMemory(totalSize));
            }

            validateDataDigest(writer.descriptor(), manifest);

            if (!SKIP_MUTATING_STATS_AFTER_ZCS)
            {
                UnaryOperator<StatsMetadata> transform = stats -> stats.mutateLevel(header.sstableLevel)
                                                                       .mutateRepairedMetadata(messageHeader.repairedAt, messageHeader.pendingRepair, false)
                                                                       // sstableloader can send an sstable of another table of this node
                                                                       .clearCommitLogIntervals();
                String description = String.format("level %s and repairedAt time %s and pendingRepair %s",
                                                   header.sstableLevel, messageHeader.repairedAt, messageHeader.pendingRepair);
                writer.descriptor().getMetadataSerializer().mutate(writer.descriptor(), description, transform);
            }
            else
            {
                logger.debug("[Stream #{}] Skipped mutating {} component from {} for sstable {} by config -Dcassandra.skip_mutating_stats_after_zcs",
                             session.planId(),
                             SSTableFormat.Components.STATS,
                             session.peer,
                             writer.descriptor());
            }
            return writer;
        }
        catch (Throwable e)
        {
            logger.error("[Stream {}] Error while reading sstable from stream for table = {}", session.planId(), cfs.metadata(), e);
            if (writer != null)
            {
                Throwable e2 = writer.abort(null);
                if (e2 != null)
                    e.addSuppressed(e2);
            }
            throw e;
        }
    }

    /**
     * Validates the received {@code Data.db} against the streamed digest component ({@code Digest.crc32},
     * {@code Digest.crc32c} or {@code Digest.crc64nvme}).
     * @throws IOException if a digest was streamed and the received data file does not match it
     */
    private void validateDataDigest(Descriptor descriptor, ComponentManifest manifest) throws IOException
    {
        if (!DatabaseDescriptor.getEntireSSTableStreamDigestValidationEnabled())
            return;

        List<Component> components = manifest.components();
        // The digest may be written with any of the supported checksum types (CNDB-17829); validate against
        // whichever one was streamed, in the same preference order as SSTableReader#maybeGetDigestValidator.
        Component digest = null;
        ChecksumType checksumType = null;
        if (components.contains(Components.DIGEST))
        {
            digest = Components.DIGEST;
            checksumType = ChecksumType.CRC32;
        }
        else if (components.contains(Components.DIGEST_CRC32C))
        {
            digest = Components.DIGEST_CRC32C;
            checksumType = ChecksumType.CRC32C;
        }
        else if (components.contains(Components.DIGEST_CRC64NVME))
        {
            digest = Components.DIGEST_CRC64NVME;
            checksumType = ChecksumType.CRC64NVME;
        }

        if (!components.contains(Components.DATA) || digest == null)
        {
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 1, TimeUnit.MINUTES,
                             "Accepting zero-copy sstable stream from {} without validating CRC due to " +
                             "missing {} or digest component from streamed components: {}",
                             session.peer, Components.DATA, components);
            return;
        }

        try
        {
            new DataIntegrityMetadata.FileDigestValidator(descriptor.fileFor(Components.DATA),
                                                          descriptor.fileFor(digest),
                                                          checksumType).validate();
        }
        catch (IOException e)
        {
            session.countEntireSSTableDigestMismatch();
            throw new IOException(format("[Stream #%s] Digest mismatch for %s received from %s, aborting stream",
                                         session.planId(), descriptor, session.peer), e);
        }
    }

    /**
     * In a DSE mode, refuses an sstable the DSE release does not read: it would be written as it was sent, and DSE
     * could not read it after a rollback. In DSE_5_1 anything but big {@code me}; in a DSE 6 mode what
     * {@link DseStartupChecks#isSSTableVersionRefused} refuses. Only a node outside the mode sends one: big
     * {@code me} is never sent whole (old bloom filter layout), a node in DSE_5_1 sends no whole sstable, and the
     * start of a node in a DSE 6 mode refuses every sstable DSE 6 does not read.
     */
    private void refuseWhatDseDoesNotRead() throws IOException
    {
        StorageCompatibilityMode mode = StorageCompatibilityMode.onDisk();
        if (!mode.isDse())
            return;
        Version version = header.version;
        boolean refused = mode.isDse51()
                          ? !BigFormat.is(version.format)
                            || !DseCompatibilityConfig.DSE_51_BIG_VERSION.equals(version.version)
                          : DseStartupChecks.isSSTableVersionRefused(version.format.name(), version.version, mode);
        if (!refused)
            return;
        String found = version.toFormatAndVersionString() + " from " + session.peer;
        String what = "entire-sstable streams of sstables " + DseCompatibilityConfig.dseRelease(mode) +
                      " does not read";
        throw new IOException(DseCompatRefusals.refuse(what, DseCompatRefusals.Reason.ROLLBACK_UNREADABLE, found) +
                              "; set stream_entire_sstables: false on the nodes outside the mode");
    }

    private File getDataDir(ColumnFamilyStore cfs, long totalSize) throws IOException
    {
        Directories.DataDirectory localDir = cfs.getDirectories().getWriteableLocation(totalSize);
        if (localDir == null)
            throw new IOException(format("Insufficient disk space to store %s", prettyPrintMemory(totalSize)));

        File dir = cfs.getDirectories().getLocationForDisk(cfs.getDiskBoundaries().getCorrectDiskForKey(header.firstKey));

        if (dir == null)
            return cfs.getDirectories().getDirectoryForNewSSTables();

        return dir;
    }

    protected SSTableTxnZeroCopyWriter createWriter(ColumnFamilyStore cfs, long totalSize, Collection<Component> components) throws IOException
    {
        File dataDir = getDataDir(cfs, totalSize);

        StreamReceiver streamReceiver = session.getAggregator(tableId);
        assert streamReceiver instanceof CassandraStreamReceiver;

        LifecycleTransaction txn = LifecycleTransaction.offline(OperationType.STREAM, cfs.metadata);

        Descriptor desc = cfs.newSSTableDescriptor(dataDir, header.version);

        IOOptions ioOptions = new IOOptions(DatabaseDescriptor.getDiskOptimizationStrategy(),
                                            DatabaseDescriptor.getDiskAccessMode(),
                                            DatabaseDescriptor.getIndexAccessMode(),
                                            DatabaseDescriptor.getDiskOptimizationEstimatePercentile(),
                                            SequentialWriterOption.newBuilder()
                                                                  .trickleFsync(false)
                                                                  .bufferSize(2 << 20)
                                                                  .bufferType(BufferType.OFF_HEAP)
                                                                  .build(),
                                            DatabaseDescriptor.getFlushCompression());

        logger.debug("[Table #{}] {} Components to write: {}", cfs.metadata(), desc, components);
        return new SSTableTxnZeroCopyWriter(txn, desc.getFormat()
                                                     .getWriterFactory()
                                                     .builder(desc)
                                                     .setComponents(components)
                                                     .setTableMetadataRef(cfs.metadata)
                                                     .setIOOptions(ioOptions)
                                                     .createZeroCopyWriter(txn, cfs));
    }

    public static class SSTableTxnZeroCopyWriter extends SSTableTxnSingleStreamWriter
    {
        private final SSTableZeroCopyWriter writer;
        public SSTableTxnZeroCopyWriter(ILifecycleTransaction txn, SSTableZeroCopyWriter writer)
        {
            super(txn, writer);
            this.writer = writer;
        }

        public void writeComponent(Component component, DataInputPlus in, long length) throws ClosedChannelException
        {
            writer.writeComponent(component, in, length);
        }

        public Descriptor descriptor()
        {
            return writer.descriptor;
        }
    }
}
