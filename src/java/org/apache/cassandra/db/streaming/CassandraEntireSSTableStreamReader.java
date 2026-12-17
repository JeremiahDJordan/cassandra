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
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.streaming.CassandraStreamHeader.DsePartialSSTable;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.sstable.ApacheReadability;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IOOptions;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.SSTableZeroCopyWriter;
import org.apache.cassandra.io.sstable.StorageHandler;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.metadata.MetadataComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.sstable.metadata.ZeroCopyMetadata;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataIntegrityMetadata;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.streaming.ProgressInfo;
import org.apache.cassandra.streaming.StreamReceiver;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.Throwables;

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

        ComponentManifest manifest = header.componentManifest;
        long totalSize = manifest.totalSize();

        logger.debug("[Stream #{}] Started receiving sstable #{} from {}, size = {}, table = {}",
                     session.planId(),
                     fileSequenceNumber,
                     session.peer,
                     prettyPrintMemory(totalSize),
                     cfs.metadata());

        if (DatabaseDescriptor.getStorageCompatibilityMode() == StorageCompatibilityMode.CASSANDRA_5)
        {
            List<String> unreadable = new ArrayList<>(ApacheReadability.unreadable(header.version, manifest.components(),
                                                                                   header.compressionInfo == null ? null : header.compressionInfo.parameters()));
            ApacheReadability.dataStaxSAIComponents(manifest.components()).forEach(name -> unreadable.add("SAI component " + name));
            if (!unreadable.isEmpty())
                throw new IOException(format("storage_compatibility_mode %s doesn't take from %s a whole sstable Apache Cassandra 5.0 can't read: %s",
                                             StorageCompatibilityMode.CASSANDRA_5, session.peer, String.join("; ", unreadable)));
        }

        SSTableZeroCopyWriter writer = null;

        try
        {
            // the partial sstables of DSE 6 go to the same directory
            writer = createWriter(cfs, header.size(), manifest.components());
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
                session.progress(writer.descriptor.fileFor(component).toString(), ProgressInfo.Direction.IN, length, length, length);
                bytesRead += length;

                logger.debug("[Stream #{}] Finished receiving {} component from {}, componentSize = {}, readBytes = {}, totalSize = {}",
                             session.planId(),
                             component,
                             session.peer,
                             prettyPrintMemory(length),
                             prettyPrintMemory(bytesRead),
                             prettyPrintMemory(totalSize));
            }

            if (!header.dsePartialSSTables.isEmpty())
                return writeDsePartialSSTables(cfs, writer, in);

            validateDataDigest(writer.descriptor, manifest);

            if (!SKIP_MUTATING_STATS_AFTER_ZCS)
            {
                UnaryOperator<StatsMetadata> transform = stats -> stats.mutateLevel(header.sstableLevel)
                                                                       .mutateRepairedMetadata(messageHeader.repairedAt, messageHeader.pendingRepair, false);
                String description = String.format("level %s and repairedAt time %s and pendingRepair %s",
                                                   header.sstableLevel, messageHeader.repairedAt, messageHeader.pendingRepair);
                writer.descriptor.getMetadataSerializer().mutate(writer.descriptor, description, transform);
            }
            else
            {
                logger.debug("[Stream #{}] Skipped mutating {} component from {} for sstable {} by config -Dcassandra.skip_mutating_stats_after_zcs",
                             session.planId(),
                             SSTableFormat.Components.STATS,
                             session.peer,
                             writer.descriptor);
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
     * Writes the partial sstables of DSE 6's zero-copy stream (see {@link DsePartialSSTable}) as DSE does, each with its
     * data, hard links to the other components {@code base} received, and the stats of {@code base} with the slice's
     * metadata, then removes {@code base}. Their SSTable-attached indexes are built when they are added.
     */
    private SSTableMultiWriter writeDsePartialSSTables(ColumnFamilyStore cfs, SSTableZeroCopyWriter base, DataInputPlus in) throws IOException
    {
        Map<MetadataType, MetadataComponent> metadata = base.descriptor.getMetadataSerializer().deserialize(base.descriptor, EnumSet.allOf(MetadataType.class));
        StatsMetadata stats = (StatsMetadata) metadata.get(MetadataType.STATS);
        if (!SKIP_MUTATING_STATS_AFTER_ZCS)
            stats = stats.mutateLevel(header.sstableLevel).mutateRepairedMetadata(messageHeader.repairedAt, messageHeader.pendingRepair, false);
        Set<Component> shared = new LinkedHashSet<>(header.componentManifest.components());
        shared.retainAll(header.version.format.allComponents());
        shared.remove(Components.STATS);

        List<SSTableZeroCopyWriter> writers = new ArrayList<>(header.dsePartialSSTables.size());
        try
        {
            for (DsePartialSSTable partial : header.dsePartialSSTables)
            {
                Set<Component> components = new LinkedHashSet<>(partial.components.keySet());
                components.addAll(shared);
                components.add(Components.STATS);
                // in the base's directory, as the hard links need its file system
                SSTableZeroCopyWriter writer = createWriter(cfs, base.descriptor.directory, components);
                writers.add(writer);
                for (Map.Entry<Component, Long> component : partial.components.entrySet())
                {
                    writer.writeComponent(component.getKey(), in, component.getValue());
                    session.progress(writer.descriptor.fileFor(component.getKey()).toString(), ProgressInfo.Direction.IN,
                                     component.getValue(), component.getValue(), component.getValue());
                }
                for (Component component : shared)
                    FileUtils.createHardLinkWithConfirm(base.descriptor.fileFor(component), writer.descriptor.fileFor(component));
                if (shared.contains(Components.CRC) && DatabaseDescriptor.getEntireSSTableStreamDigestValidationEnabled())
                    validateDsePartialData(writer.descriptor, partial.metadata);
                metadata.put(MetadataType.STATS, stats.mutateZeroCopyMetadata(partial.metadata));
                writer.descriptor.getMetadataSerializer().rewriteSSTableMetadata(writer.descriptor, metadata);
            }
            List<Descriptor> descriptors = new ArrayList<>(writers.size());
            for (SSTableZeroCopyWriter writer : writers)
                descriptors.add(writer.descriptor);
            logger.debug("[Stream #{}] Received from {} the partial sstables {} of {}",
                         session.planId(), session.peer, header.dsePartialSSTables, descriptors);

            Throwables.maybeFail(base.abort(null));
            // which deletes its files
            CassandraStreamReceiver.fromReceiver(session.getAggregator(tableId)).createLifecycleNewTracker().untrackNew(base);
        }
        catch (Throwable e)
        {
            for (SSTableZeroCopyWriter writer : writers)
                writer.abort(e);
            throw e;
        }
        return new DsePartialSSTablesWriter(writers);
    }

    /**
     * Validates the data of an uncompressed partial sstable of DSE 6 against the checksums of the sstable it is a slice
     * of, from the chunk the slice starts in, as DSE does. Compressed data is validated by chunk when it is read.
     */
    private void validateDsePartialData(Descriptor descriptor, ZeroCopyMetadata slice) throws IOException
    {
        try (DataIntegrityMetadata.ChecksumValidator validator = new DataIntegrityMetadata.ChecksumValidator(descriptor.fileFor(Components.DATA),
                                                                                                              descriptor.fileFor(Components.CRC));
             RandomAccessReader data = RandomAccessReader.open(descriptor.fileFor(Components.DATA)))
        {
            validator.seek(slice.sliceStart);
            byte[] chunk = new byte[validator.chunkSize];
            for (long remaining = data.length(); remaining > 0; remaining -= validator.chunkSize)
            {
                int length = (int) Math.min(validator.chunkSize, remaining);
                data.readFully(chunk, 0, length);
                validator.validate(chunk, 0, length);
            }
        }
        catch (IOException e)
        {
            session.countEntireSSTableDigestMismatch();
            throw new IOException(format("[Stream #%s] Checksum mismatch for the partial sstable %s received from %s, aborting stream",
                                         session.planId(), descriptor, session.peer), e);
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

    protected SSTableZeroCopyWriter createWriter(ColumnFamilyStore cfs, long totalSize, Collection<Component> components) throws IOException
    {
        return createWriter(cfs, getDataDir(cfs, totalSize), components);
    }

    private SSTableZeroCopyWriter createWriter(ColumnFamilyStore cfs, File dataDir, Collection<Component> components)
    {
        StreamReceiver streamReceiver = session.getAggregator(tableId);
        assert streamReceiver instanceof CassandraStreamReceiver;

        LifecycleNewTracker lifecycleNewTracker = CassandraStreamReceiver.fromReceiver(session.getAggregator(tableId)).createLifecycleNewTracker();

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
        return desc.getFormat()
                   .getWriterFactory()
                   .builder(desc)
                   .setComponents(components)
                   .setTableMetadataRef(cfs.metadata)
                   .setIOOptions(ioOptions)
                   .createZeroCopyWriter(lifecycleNewTracker, cfs);
    }

    /**
     * The partial sstables of one zero-copy stream of DSE 6.
     */
    private static class DsePartialSSTablesWriter implements SSTableMultiWriter
    {
        private final List<SSTableZeroCopyWriter> writers;

        private DsePartialSSTablesWriter(List<SSTableZeroCopyWriter> writers)
        {
            this.writers = writers;
        }

        @Override
        public void append(UnfilteredRowIterator partition)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public Collection<SSTableReader> finish(boolean openResult, StorageHandler storageHandler)
        {
            List<SSTableReader> readers = new ArrayList<>(writers.size());
            try
            {
                for (SSTableZeroCopyWriter writer : writers)
                    readers.addAll(writer.finish(openResult, storageHandler));
            }
            catch (Throwable t)
            {
                readers.forEach(reader -> reader.selfRef().release());
                throw t;
            }
            return readers;
        }

        @Override
        public Collection<SSTableReader> finished()
        {
            List<SSTableReader> readers = new ArrayList<>(writers.size());
            for (SSTableZeroCopyWriter writer : writers)
                readers.addAll(writer.finished());
            return readers;
        }

        @Override
        public void openResult(StorageHandler storageHandler)
        {
            for (SSTableZeroCopyWriter writer : writers)
                writer.openResult(storageHandler);
        }

        @Override
        public String getFilename()
        {
            return writers.get(0).getFilename();
        }

        @Override
        public long getBytesWritten()
        {
            return 0;
        }

        @Override
        public long getOnDiskBytesWritten()
        {
            return 0;
        }

        @Override
        public int getSegmentCount()
        {
            return writers.size();
        }

        @Override
        public TableId getTableId()
        {
            return writers.get(0).getTableId();
        }

        @Override
        public Throwable commit(Throwable accumulate)
        {
            for (SSTableZeroCopyWriter writer : writers)
                accumulate = writer.commit(accumulate);
            return accumulate;
        }

        @Override
        public Throwable abort(Throwable accumulate)
        {
            for (SSTableZeroCopyWriter writer : writers)
                accumulate = writer.abort(accumulate);
            return accumulate;
        }

        @Override
        public void prepareToCommit()
        {
            for (SSTableZeroCopyWriter writer : writers)
                writer.prepareToCommit();
        }

        @Override
        public void close()
        {
            for (SSTableZeroCopyWriter writer : writers)
                writer.close();
        }
    }
}
