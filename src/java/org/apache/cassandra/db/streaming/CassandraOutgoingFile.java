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
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.sstable.ApacheReadability;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaCompatibility;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.streaming.OutgoingStream;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.StreamingDataOutputPlus;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Ref;

/**
 * used to transfer the part(or whole) of a SSTable data file
 */
@NotThreadSafe
public class CassandraOutgoingFile implements OutgoingStream
{
    private final Ref<? extends SSTableReader> ref;
    private final long estimatedKeys;
    private final List<SSTableReader.PartitionPositionBounds> sections;
    private final String filename;
    private final boolean shouldStreamEntireSSTable;
    private final StreamOperation operation;
    private final Receiver receiver;
    private final TableMetadata metadata;
    private final CassandraStreamHeader header;
    private final List<Range<Token>> ranges;

    // guards against releasing the SSTable streaming status more than once
    private boolean streamRebuildStatusReleased = false;

    public CassandraOutgoingFile(StreamOperation operation, Ref<? extends SSTableReader> ref,
                                 List<SSTableReader.PartitionPositionBounds> sections, List<Range<Token>> normalizedRanges,
                                 long estimatedKeys)
    {
        this(operation, ref, sections, normalizedRanges, estimatedKeys, Receiver.ENTIRE);
    }

    /**
     * @param receiver the formats and components the peer can receive
     */
    public CassandraOutgoingFile(StreamOperation operation, Ref<? extends SSTableReader> ref,
                                 List<SSTableReader.PartitionPositionBounds> sections, List<Range<Token>> normalizedRanges,
                                 long estimatedKeys, Receiver receiver)
    {
        Preconditions.checkNotNull(ref.get());
        Range.assertNormalized(normalizedRanges);
        this.operation = operation;
        this.receiver = receiver;
        this.ref = ref;
        this.estimatedKeys = estimatedKeys;
        this.sections = sections;
        this.ranges = normalizedRanges;

        SSTableReader sstable = ref.get();

        this.filename = sstable.getFilename();
        this.metadata = sstable.metadata();

        // If the SSTable is currently being rebuilt, fall back to legacy streaming. The receiver's checks read the SAI
        // components, which a rebuild replaces, so they run once rebuilds are held off.
        boolean entire = canStreamEntireSSTable() && sstable.streamRebuildState().tryBeginStreaming();
        try
        {
            if (entire && !receiver.readsEntire(sstable, true))
            {
                sstable.streamRebuildState().endStreaming();
                entire = false;
            }
            this.shouldStreamEntireSSTable = entire;
            this.header = makeHeader(sstable, receiver, entire ? ComponentManifest.create(sstable) : null);
        }
        catch (RuntimeException | Error e)
        {
            // Release the status we just acquired if construction fails.
            if (entire)
                sstable.streamRebuildState().endStreaming();
            throw e;
        }
    }

    private CassandraStreamHeader makeHeader(SSTableReader sstable, Receiver peer, @Nullable ComponentManifest manifest)
    {
        Version source = sstable.descriptor.version;
        Version target = manifest != null ? source : peer.partitionVersion(source);
        CompressionInfo compressionInfo = sstable.compression && source.hasUIntDeletionTime() == target.hasUIntDeletionTime() && peer.readsCompression(sstable)
                                          ? CompressionInfo.newLazyInstance(sstable.getCompressionMetadata(), sections)
                                          : null;
        return makeHeader(sstable, target, sections, sstable.header, compressionInfo, manifest);
    }

    private CassandraStreamHeader makeHeader(SSTableReader sstable, Version target, List<SSTableReader.PartitionPositionBounds> bounds,
                                             SerializationHeader columns, @Nullable CompressionInfo compressionInfo, @Nullable ComponentManifest manifest)
    {
        return CassandraStreamHeader.builder()
                                    .withSSTableVersion(target)
                                    .withSSTableLevel(operation.keepSSTableLevel() ? sstable.getSSTableLevel() : 0)
                                    .withEstimatedKeys(estimatedKeys)
                                    .withSections(bounds)
                                    .withCompressionInfo(compressionInfo)
                                    .withSerializationHeader(columns.toComponent())
                                    .isEntireSSTable(manifest != null)
                                    .withComponentManifest(manifest)
                                    .withFirstKey(sstable.getFirst())
                                    .withTableId(sstable.metadata().id)
                                    .build();
    }

    @VisibleForTesting
    public static CassandraOutgoingFile fromStream(OutgoingStream stream)
    {
        Preconditions.checkArgument(stream instanceof CassandraOutgoingFile);
        return (CassandraOutgoingFile) stream;
    }

    @VisibleForTesting
    public Ref<? extends SSTableReader> getRef()
    {
        return ref;
    }

    @Override
    public String getName()
    {
        return filename;
    }

    @Override
    public long getEstimatedSize()
    {
        return header.size();
    }

    @Override
    public TableId getTableId()
    {
        return ref.get().metadata().id;
    }

    @Override
    public int getNumFiles()
    {
        return shouldStreamEntireSSTable ? header.componentManifest.components().size() : 1;
    }

    @Override
    public List<Range<Token>> ranges()
    {
        return ranges;
    }

    @Override
    public long getRepairedAt()
    {
        return ref.get().getRepairedAt();
    }

    @Override
    public TimeUUID getPendingRepair()
    {
        return ref.get().getPendingRepair();
    }

    @Override
    public void write(StreamSession session, StreamingDataOutputPlus out, int version) throws IOException
    {
        SSTableReader sstable = ref.get();

        if (shouldStreamEntireSSTable)
        {
            // The summary has already announced the component count. Recheck the file against the
            // negotiated version, without requiring the schema of unrelated tables to stay in agreement.
            Receiver peer = Receiver.forVersion(session.peer, version);
            if (!peer.readsEntire(sstable, false))
                throw new IOException(String.format("Cannot stream %s entire to %s at messaging version %d because its format or components " +
                                                    "are incompatible. Retry the stream to plan a partition transfer.",
                                                    sstable.descriptor, session.peer, version));

            // Acquire lock to avoid concurrent sstable component mutation because of stats update or index summary
            // redistribution, otherwise file sizes recorded in component manifest will be different from actual
            // file sizes.
            // Recreate the latest manifest and hard links for mutatable components in case they are modified. Send the
            // components that were announced (see getNumFiles), as the receiver completes once it has got as many files.
            // An index built since can have added others.
            List<Component> announced = header.componentManifest.components();
            try (ComponentContext context = sstable.runWithLock(ignored -> ComponentContext.create(sstable, announced)))
            {
                CassandraStreamHeader current = makeHeader(sstable, peer, context.manifest());
                CassandraStreamHeader.serializer.serialize(current, out, version);
                out.flush();

                CassandraEntireSSTableStreamWriter writer = new CassandraEntireSSTableStreamWriter(sstable, session, context);
                writer.write(out);
            }
        }
        else
        {
            // sstableloader and sessions planned before the handshake only know the version at send time.
            Receiver peer = Receiver.forVersion(session.peer, version);
            Version target = peer.partitionVersion(sstable.descriptor.version);
            boolean convert = target.hasUIntDeletionTime() != sstable.descriptor.version.hasUIntDeletionTime();
            SerializationHeader columns = sstable.header;
            CassandraStreamHeader header;
            if (convert)
            {
                // Preview repair and stream summaries only need an estimate. Measure once we know
                // the actual receiver, before sending the header that tells it how many bytes to read.
                columns = PartitionStreamWriter.headerForLegacyReceiver(columns);
                long size = PartitionStreamWriter.serializedSize(sstable, metadata, sections, target, columns);
                List<SSTableReader.PartitionPositionBounds> bounds = Collections.singletonList(new SSTableReader.PartitionPositionBounds(0, size));
                header = makeHeader(sstable, target, bounds, columns, null, null);
            }
            else
                header = receiver.version == peer.version ? this.header : makeHeader(sstable, peer, null);

            CassandraStreamHeader.serializer.serialize(header, out, version);
            out.flush();

            if (header.isCompressed())
            {
                CassandraCompressedStreamWriter writer = new CassandraCompressedStreamWriter(sstable, header, session);
                writer.write(out);
            }
            else if (sstable.compression || convert)
            {
                try (PartitionStreamWriter writer = new PartitionStreamWriter(filename, header.size(), out, session, version))
                {
                    writer.write(sstable, metadata, sections, target, columns);
                }
                out.flush();
            }
            else
            {
                CassandraStreamWriter writer = new CassandraStreamWriter(sstable, header, session);
                writer.write(out, version);
            }
        }
    }

    @VisibleForTesting
    public boolean computeShouldStreamEntireSSTables()
    {
        return canStreamEntireSSTable() && receiver.readsEntire(ref.get(), true);
    }

    private boolean canStreamEntireSSTable()
    {
        // don't stream if full sstable transfers are disabled, legacy counter shards are present,
        // or sstable uses old bloom filter format (pre-4.0) which is incompatible with zero-copy streaming;
        // a node in the DSE 5.1 mode sends none, as a node in that mode refuses them
        if (!DatabaseDescriptor.streamEntireSSTables() ||
            ref.get().getSSTableMetadata().hasLegacyCounterShards ||
            ref.get().descriptor.version.hasOldBfFormat() ||
            DseCompat.writesForDse51())
            return false;

        // an sstable of a version newer than the one written, such as one HCD_1 or HCD_2 reads but its releases don't,
        // is streamed by partitions, so the receiver writes the data in its own version
        Version version = ref.get().descriptor.version;
        if (version.version.compareTo(version.format.getLatestVersion().version) > 0)
            return false;

        // the components of an index that this node couldn't create may be missing
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(ref.get().metadata().id);
        if (cfs != null && !cfs.indexManager.getUnavailableIndexes().isEmpty())
            return false;

        return contained(sections, ref.get());
    }

    @VisibleForTesting
    public boolean contained(List<SSTableReader.PartitionPositionBounds> sections, SSTableReader sstable)
    {
        if (sections == null || sections.isEmpty())
            return false;

        // if transfer sections contain entire sstable
        long transferLength = sections.stream().mapToLong(p -> p.upperPosition - p.lowerPosition).sum();
        return transferLength == sstable.uncompressedLength();
    }

    @Override
    public void finish()
    {
        releaseStreamRebuildStatus();
        ref.release();
    }

    /**
     * Releases the entire-sstable streaming status this stream reserved at construction, exactly once, without
     * releasing the SSTable reference. Used both by {@link #finish()} and by callers that must clean up a
     * constructed-but-never-transferred stream.
     */
    @Override
    public void releaseStreamRebuildStatus()
    {
        if (shouldStreamEntireSSTable && !streamRebuildStatusReleased)
        {
            streamRebuildStatusReleased = true;
            ref.get().streamRebuildState().endStreaming();
        }
    }

    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        CassandraOutgoingFile that = (CassandraOutgoingFile) o;
        return estimatedKeys == that.estimatedKeys &&
               Objects.equals(ref, that.ref) &&
               Objects.equals(sections, that.sections);
    }

    public int hashCode()
    {
        return Objects.hash(ref, estimatedKeys, sections);
    }

    @Override
    public String toString()
    {
        return "CassandraOutgoingFile{" + filename + '}';
    }

    /** The SSTable formats and components a peer can receive, based on one snapshot of its messaging version. */
    public static final class Receiver
    {
        public static final Receiver ENTIRE = new Receiver(null, MessagingService.VERSION_DS_30);
        public static final Receiver PARTITIONS = new Receiver(null, 0);

        private final InetAddressAndPort peer;
        private final int version;

        private Receiver(@Nullable InetAddressAndPort peer, int version)
        {
            this.peer = peer;
            this.version = version;
        }

        public static Receiver of(InetAddressAndPort peer)
        {
            return of(peer, null);
        }

        public static Receiver of(InetAddressAndPort peer, @Nullable Integer sessionVersion)
        {
            if (peer.equals(FBUtilities.getBroadcastAddressAndPort()))
                return ENTIRE;
            Integer version = MessagingService.instance().versions.getRawIfKnown(peer);
            if (version == null)
                version = sessionVersion;
            else if (sessionVersion != null && !version.equals(sessionVersion))
            {
                // Gossip may be stale across a restart. DSE and DataStax version numbers do not
                // order their capabilities relative to the Apache versions or to each other.
                if (version == MessagingService.VERSION_DSE_68 || sessionVersion == MessagingService.VERSION_DSE_68 ||
                    MessagingService.isDataStax(version) != MessagingService.isDataStax(sessionVersion))
                    return PARTITIONS;
                version = Math.min(version, sessionVersion);
            }
            return version == null ? beforeHandshake() : forVersion(peer, version);
        }

        /**
         * Before negotiation, plan only for formats common to the releases in this mode.
         * The sender checks the actual version before writing the first byte.
         */
        private static Receiver beforeHandshake()
        {
            switch (StorageCompatibilityMode.onDisk())
            {
                case CASSANDRA_4:
                    return new Receiver(null, MessagingService.VERSION_40);
                case CASSANDRA_5:
                case CASSANDRA_6:
                    return new Receiver(null, MessagingService.VERSION_50);
                case HCD_1:
                    return new Receiver(null, MessagingService.VERSION_DS_12);
                case DSE_6_8:
                case DSE_6_9:
                case DSE_5_1:
                    // a node in one of them refuses an entire sstable that DSE doesn't read, such as big nb
                    return PARTITIONS;
                default:
                    // Even in NONE the loader can target older nodes. Keep bti da and big pa by partitions.
                    return new Receiver(null, MessagingService.VERSION_DS_20);
            }
        }

        public static Receiver forLoader(boolean indexed)
        {
            // Upload components exclude indexes. Apache requires complete SAI groups on an entire transfer.
            Receiver receiver = beforeHandshake();
            return indexed && receiver.version == MessagingService.VERSION_50 ? PARTITIONS : receiver;
        }

        private static Receiver forVersion(InetAddressAndPort peer, int version)
        {
            return MessagingService.isDataStax(version) && MessagingService.isVersion60OrLater(version)
                   ? ENTIRE : new Receiver(peer, version);
        }

        private StorageCompatibilityMode apacheMode()
        {
            return version == MessagingService.VERSION_60 ? StorageCompatibilityMode.CASSANDRA_6 : StorageCompatibilityMode.CASSANDRA_5;
        }

        private boolean readsFormat(Version source)
        {
            if (this == ENTIRE)
                return true;
            if (this == PARTITIONS)
                return false;

            if (BigFormat.is(source.format))
                return MessagingService.isVersion60OrLater(version) ||
                       source.version.compareTo(MessagingService.isVersion50OrLater(version)
                                                ? BigFormat.STORAGE_COMPATIBILITY_5_VERSION
                                                : BigFormat.STORAGE_COMPATIBILITY_4_VERSION) <= 0;

            if (!BtiFormat.is(source.format))
                return false;
            if (!MessagingService.isDataStax(version))
                return MessagingService.isVersion50OrLater(version) && ApacheReadability.readsBti(apacheMode(), source.version);

            if (source.version.compareTo(BtiFormat.STORAGE_COMPATIBILITY_HCD_1_VERSION) <= 0)
                return true;
            return MessagingService.isDataStax22OrLater(version) && source.version.equals("da");
        }

        private Version partitionVersion(Version source)
        {
            if (this == PARTITIONS || readsFormat(source))
                return source;

            // DS 20 can decode da partitions even when it cannot open the whole file. The format
            // in the partition header selects the format of the receiver's writer.
            if (version == MessagingService.VERSION_DS_20 && BtiFormat.is(source.format) && source.version.equals("da"))
                return source;

            // big pa and oa share their data encoding. Use big for peers without the source bti format.
            if (MessagingService.isVersion50OrLater(version) && source.hasUIntDeletionTime())
                return BigFormat.getInstance().getVersion(BigFormat.STORAGE_COMPATIBILITY_5_VERSION);
            return BigFormat.getInstance().getVersion(BigFormat.STORAGE_COMPATIBILITY_4_VERSION);
        }

        private boolean readsCompression(SSTableReader sstable)
        {
            // Older DataStax peers read their own codecs, but not 6.0 compression dictionaries.
            if (this != ENTIRE && MessagingService.isDataStax(version))
                return !sstable.compression || !sstable.getCompressionMetadata().parameters.isDictionaryCompressionEnabled();
            if (this == ENTIRE || this == PARTITIONS || !sstable.compression)
                return true;
            return SchemaCompatibility.forApache(apacheMode()).compressionIncompatibilities("compression", sstable.getCompressionMetadata().parameters).isEmpty();
        }

        @VisibleForTesting
        boolean readsEntire(SSTableReader sstable, boolean planning)
        {
            if (this == ENTIRE)
            {
                // CASSANDRA_4 advertises DS 30 too. Until the upgrade from 4.x is complete the
                // messaging version alone cannot tell which peers still need big nb or bti da.
                // They can decode newer partitions and write them in their own format.
                if (!DatabaseDescriptor.isClientInitialized() && SchemaKeyspace.layoutMode() == StorageCompatibilityMode.CASSANDRA_4)
                {
                    Version source = sstable.descriptor.version;
                    if (BigFormat.is(source.format))
                        return source.version.compareTo(BigFormat.STORAGE_COMPATIBILITY_4_VERSION) <= 0;
                    if (BtiFormat.is(source.format))
                        return source.version.compareTo("da") <= 0;
                }
                return true;
            }
            if (!readsFormat(sstable.descriptor.version) || !readsCompression(sstable))
                return false;
            if (MessagingService.isDataStax(version))
                return true;
            // The loader's upload components omit the digest.
            if (sstable.components().contains(Components.DIGEST_CRC32C) ||
                sstable.components().contains(Components.DIGEST_CRC64NVME))
                return false;

            if (!MessagingService.isVersion50OrLater(version))
                return !hasSAIComponents(sstable);

            // Without gossip we cannot verify matching SAI groups. The loader has no local table store either.
            if (peer == null || DatabaseDescriptor.isClientInitialized())
                return BigFormat.is(sstable.descriptor.version.format) && sstable.metadata().indexes.isEmpty()
                       && !hasSAIComponents(sstable);

            // Apache needs a complete group of its own for every index at the receiver.
            return (!planning || schemaAgrees()) && ApacheReadability.dataStaxSAIComponents(sstable.components()).isEmpty()
                                                 && ApacheReadability.hasCompleteAaGroups(sstable);
        }

        private static boolean hasSAIComponents(SSTableReader sstable)
        {
            for (Component component : sstable.components())
            {
                if (component.name.startsWith("SAI"))
                    return true;
            }
            return false;
        }

        private boolean schemaAgrees()
        {
            EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(peer);
            VersionedValue schema = state == null ? null : state.getApplicationState(ApplicationState.SCHEMA);
            return schema != null && schema.value.equals(Schema.instance.getVersion().toString());
        }
    }
}
