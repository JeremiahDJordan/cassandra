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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.GaugeProvider;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.MetricsProviders;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.filter.BloomFilterMetrics;
import org.apache.cassandra.io.sstable.format.AbstractSSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.format.bti.BtiTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.sstable.metadata.ZeroCopyMetadata;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/// On-disk deletion-aware trie SSTable format (`trie`, version `aa`).
///
/// Stores each partition as an on-disk [org.apache.cassandra.db.tries.OnDiskDeletionAwareTrie] in `Data.db`, in
/// ascending key order, and indexes them with a trie of the partition keys in `Partitions.db`, which ends with a
/// checksummed [TrieTableFooter]. See [TrieTablePartitionIndex].
public class TrieTableFormat extends AbstractSSTableFormat<TrieTableReader, TrieTableWriter>
{
    private static final Logger logger = LoggerFactory.getLogger(TrieTableFormat.class);

    public static final String NAME = "trie";

    private final Version latestVersion = new TrieTableVersion(this, TrieTableVersion.CURRENT_VERSION);
    static final TrieTableReaderFactory readerFactory = new TrieTableReaderFactory();
    static final TrieTableWriterFactory writerFactory = new TrieTableWriterFactory();

    public static class Components extends SSTableFormat.Components
    {
        public static class Types extends AbstractSSTableFormat.Components.Types
        {
            public static final Component.Type PARTITION_INDEX = Component.Type.createSingleton("PARTITION_INDEX", "Partitions.db", true, TrieTableFormat.class);
        }

        public static final Component PARTITION_INDEX = Types.PARTITION_INDEX.getSingleton();

        private static final Set<Component> REQUIRED_COMPONENTS = ImmutableSet.of(DATA, PARTITION_INDEX, STATS);
        private static final Set<Component> PRIMARY_COMPONENTS = ImmutableSet.of(DATA, PARTITION_INDEX);
        private static final Set<Component> MUTABLE_COMPONENTS = ImmutableSet.of(STATS);
        private static final Set<Component> UPLOAD_COMPONENTS = ImmutableSet.of(DATA, PARTITION_INDEX, COMPRESSION_INFO, STATS);
        private static final Set<Component> BATCH_COMPONENTS = ImmutableSet.of(DATA, PARTITION_INDEX, COMPRESSION_INFO, FILTER, STATS);
        private static final Set<Component> ALL_COMPONENTS = ImmutableSet.of(DATA,
                                                                             PARTITION_INDEX,
                                                                             STATS,
                                                                             COMPRESSION_INFO,
                                                                             FILTER,
                                                                             DIGEST,
                                                                             DIGEST_CRC32C,
                                                                             DIGEST_CRC64NVME,
                                                                             CRC,
                                                                             TOC);
        private static final Set<Component> GENERATED_ON_LOAD_COMPONENTS = ImmutableSet.of(FILTER);
    }

    public TrieTableFormat(Map<String, String> options)
    {
        super(NAME, options);
    }

    public static boolean is(SSTableFormat<?, ?> format)
    {
        return format != null && format.name().equals(NAME);
    }

    public static TrieTableFormat getInstance()
    {
        return (TrieTableFormat) Objects.requireNonNull(DatabaseDescriptor.getSSTableFormats().get(NAME), "Unknown SSTable format: " + NAME);
    }

    @Override
    public Version getLatestVersion()
    {
        return latestVersion;
    }

    @Override
    public Version getVersion(String version)
    {
        return new TrieTableVersion(this, version);
    }

    @Override
    public TrieTableWriterFactory getWriterFactory()
    {
        return writerFactory;
    }

    @Override
    public TrieTableReaderFactory getReaderFactory()
    {
        return readerFactory;
    }

    @Override
    public Set<Component> requiredComponents()
    {
        return Components.REQUIRED_COMPONENTS;
    }

    @Override
    public Set<Component> primaryComponents()
    {
        return Components.PRIMARY_COMPONENTS;
    }

    @Override
    public Set<Component> batchComponents()
    {
        return Components.BATCH_COMPONENTS;
    }

    @Override
    public Set<Component> uploadComponents()
    {
        return Components.UPLOAD_COMPONENTS;
    }

    @Override
    public Set<Component> mutableComponents()
    {
        return Components.MUTABLE_COMPONENTS;
    }

    @Override
    public Set<Component> allComponents()
    {
        return Components.ALL_COMPONENTS;
    }

    @Override
    public Set<Component> generatedOnLoadComponents()
    {
        return Components.GENERATED_ON_LOAD_COMPONENTS;
    }

    @Override
    public KeyCacheValueSerializer<TrieTableReader, AbstractRowIndexEntry> getKeyCacheValueSerializer()
    {
        throw new AssertionError("TrieTable sstables do not use key cache");
    }

    @Override
    public boolean supportsTrieAccess()
    {
        return true;
    }

    @Override
    public IScrubber getScrubber(ColumnFamilyStore cfs, LifecycleTransaction transaction, OutputHandler outputHandler, IScrubber.Options options)
    {
        Preconditions.checkArgument(cfs.metadata().equals(transaction.onlyOne().metadata()), "SSTable metadata does not match current definition");
        return new TrieTableScrubber(cfs, transaction, outputHandler, options);
    }

    @Override
    public MetricsProviders getFormatSpecificMetricsProviders()
    {
        return TrieTableSpecificMetricsProviders.instance;
    }

    private void delete(Descriptor desc, List<Component> components)
    {
        logger.debug("Deleting TrieTable sstable: {}", desc);
        if (components.remove(SSTableFormat.Components.DATA))
            components.add(0, SSTableFormat.Components.DATA);
        for (Component component : components)
        {
            logger.trace("Deleting component {} of {}", component, desc);
            desc.fileFor(component).deleteIfExists();
        }
    }

    @Override
    public void delete(Descriptor desc)
    {
        try
        {
            delete(desc, Lists.newArrayList(Sets.intersection(allComponents(), desc.discoverComponents())));
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
        }
    }

    static class TrieTableReaderFactory implements SSTableReaderFactory<TrieTableReader, TrieTableReader.Builder>
    {
        @Override
        public SSTableReader.Builder<TrieTableReader, TrieTableReader.Builder> builder(Descriptor descriptor)
        {
            return new TrieTableReader.Builder(descriptor);
        }

        @Override
        public SSTableReaderLoadingBuilder<TrieTableReader, TrieTableReader.Builder> loadingBuilder(Descriptor descriptor, TableMetadataRef tableMetadataRef, Set<Component> components)
        {
            return new TrieTableReaderLoadingBuilder(new SSTable.Builder<>(descriptor).setTableMetadataRef(tableMetadataRef)
                                                                                      .setComponents(components));
        }

        @Override
        public Pair<DecoratedKey, DecoratedKey> readKeyRange(Descriptor descriptor, IPartitioner partitioner) throws IOException
        {
            return readKeyRange(descriptor, partitioner, null);
        }

        @Override
        public Pair<DecoratedKey, DecoratedKey> readKeyRange(Descriptor descriptor, IPartitioner partitioner, @Nullable ZeroCopyMetadata zeroCopyMetadata) throws IOException
        {
            File statsFile = descriptor.fileFor(Components.STATS);
            if (statsFile.exists())
            {
                StatsComponent stats = StatsComponent.load(descriptor, MetadataType.STATS);
                StatsMetadata sm = stats.statsMetadata();
                if (sm != null && sm.firstKey != null && sm.lastKey != null)
                    return Pair.create(partitioner.decorateKey(sm.firstKey), partitioner.decorateKey(sm.lastKey));
            }
            File partitionsFile = descriptor.fileFor(Components.PARTITION_INDEX);
            if (!partitionsFile.exists())
                return null;
            try (CompressionMetadata partitionsEncryption = BtiTableReaderLoadingBuilder.maybeLoadIndexEncryptionMetadata(descriptor);
                 FileHandle fh = BtiTableReaderLoadingBuilder.withIndexEncryption(StorageProvider.instance.fileHandleBuilderFor(descriptor, Components.PARTITION_INDEX), descriptor, partitionsEncryption).complete())
            {
                TrieTableFooter footer = TrieTableFooter.read(fh);
                if (footer.firstKey == null || footer.lastKey == null)
                    return null;
                return Pair.create(partitioner.decorateKey(footer.firstKey), partitioner.decorateKey(footer.lastKey));
            }
        }

        @Override
        public Class<TrieTableReader> getReaderClass()
        {
            return TrieTableReader.class;
        }
    }

    static class TrieTableWriterFactory implements SSTableWriterFactory<TrieTableWriter, TrieTableWriter.Builder>
    {
        @Override
        public TrieTableWriter.Builder builder(Descriptor descriptor)
        {
            return new TrieTableWriter.Builder(descriptor);
        }

        @Override
        public long estimateSize(SSTableWriter.SSTableSizeParameters parameters)
        {
            return (long) ((parameters.partitionKeysSize() + parameters.dataSize()) * 1.15);
        }
    }

    public static class TrieTableVersion extends Version
    {
        public static final String CURRENT_VERSION = "aa";
        public static final String EARLIEST_SUPPORTED_VERSION = "aa";

        private final boolean isLatestVersion;

        TrieTableVersion(TrieTableFormat format, String version)
        {
            super(format, version);
            this.isLatestVersion = CURRENT_VERSION.equals(version);
        }

        @Override
        public boolean isLatestVersion()
        {
            return isLatestVersion;
        }

        @Override
        public int correspondingMessagingVersion()
        {
            return MessagingService.VERSION_DS_23;
        }

        @Override
        public boolean hasCommitLogLowerBound()
        {
            return true;
        }

        @Override
        public boolean hasCommitLogIntervals()
        {
            return true;
        }

        @Override
        public boolean hasMaxCompressedLength()
        {
            return true;
        }

        @Override
        public boolean hasPendingRepair()
        {
            return true;
        }

        @Override
        public boolean hasIsTransient()
        {
            return true;
        }

        @Override
        public ByteComparable.Version getByteComparableVersion()
        {
            return ByteComparable.Version.OSS50;
        }

        @Override
        public boolean hasMetadataChecksum()
        {
            return true;
        }

        @Override
        public boolean hasOldBfFormat()
        {
            return false;
        }

        @Override
        public boolean hasAccurateMinMax()
        {
            return false;
        }

        @Override
        public boolean hasLegacyMinMax()
        {
            return false;
        }

        @Override
        public boolean hasOriginatingHostId()
        {
            return true;
        }

        @Override
        public boolean hasImprovedMinMax()
        {
            return true;
        }

        @Override
        public boolean hasTokenSpaceCoverage()
        {
            return true;
        }

        @Override
        public boolean hasPartitionLevelDeletionsPresenceMarker()
        {
            return true;
        }

        @Override
        public boolean hasMisplacedPartitionLevelDeletionsPresenceMarker()
        {
            return false;
        }

        @Override
        public boolean hasKeyRange()
        {
            return true;
        }

        @Override
        public boolean indicesAreEncrypted()
        {
            return true;
        }

        @Override
        public boolean metadataIsEncrypted()
        {
            return true;
        }

        @Override
        public boolean isCompatible()
        {
            return version.compareTo(EARLIEST_SUPPORTED_VERSION) >= 0 && version.charAt(0) <= CURRENT_VERSION.charAt(0);
        }

        @Override
        public boolean isCompatibleForStreaming()
        {
            return isCompatible() && version.charAt(0) == CURRENT_VERSION.charAt(0);
        }

        @Override
        public boolean hasUIntDeletionTime()
        {
            return true;
        }

        @Override
        public boolean hasZeroCopyMetadata()
        {
            return false;
        }

        @Override
        public boolean hasIncrementalNodeSyncMetadata()
        {
            return false;
        }

        @Override
        public boolean hasMaxColumnValueLengths()
        {
            return false;
        }

        @Override
        public boolean hasImplicitlyFrozenTuples()
        {
            return true;
        }
    }

    private static class TrieTableSpecificMetricsProviders implements MetricsProviders
    {
        private static final TrieTableSpecificMetricsProviders instance = new TrieTableSpecificMetricsProviders();
        private final Iterable<GaugeProvider<?>> gaugeProviders = BloomFilterMetrics.instance.getGaugeProviders();

        @Override
        public Iterable<GaugeProvider<?>> getGaugeProviders()
        {
            return gaugeProviders;
        }
    }

    @SuppressWarnings("unused")
    public static class TrieTableFormatFactory implements Factory
    {
        @Override
        public String name()
        {
            return NAME;
        }

        @Override
        public SSTableFormat<?, ?> getInstance(Map<String, String> options)
        {
            return new TrieTableFormat(options);
        }
    }
}
