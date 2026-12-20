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
package org.apache.cassandra.io.sstable.format.big;

import java.io.IOException;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;

import org.apache.cassandra.cache.KeyCacheKey;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.memtable.Flushing;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.GaugeProvider;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.MetricsProviders;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.filter.BloomFilterMetrics;
import org.apache.cassandra.io.sstable.format.AbstractSSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.io.sstable.indexsummary.IndexSummaryMetrics;
import org.apache.cassandra.io.sstable.keycache.KeyCacheMetrics;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

/**
 * Legacy bigtable format. Components and approximate lifecycle:
 * <br>
 * {@link SSTableFormat.Components}
 * <br>
 * {@link Components#ALL_COMPONENTS}
 *  <ul>
 *     <li>
 *       {@link Components#SUMMARY}: When searching for a PK we go here for a first approximation on where to look in the index file. It is
 *       a small sampling of the Index entries intended for a first fast search in-memory.
 *       <p></p>
 *       {@link org.apache.cassandra.io.sstable.indexsummary.IndexSummary}
 *       <br>
 *       {@link IndexSummaryComponent}
 *       <p></p>
 *     </li>
 *     <li>
 *       {@link Components#PRIMARY_INDEX}: We'll land here in the approximate area where to look for the PK thanks to the Summary. Now we'll search for
 *       the exact PK to get it's exact position in the data file.
 *       <p></p>
 *       {@link BigTableWriter#indexWriter}
 *       <br>
 *       {@link RowIndexEntry}
 *       <br>
 *       {@link org.apache.cassandra.io.sstable.IndexInfo}
 *       <br>
 *       {@link org.apache.cassandra.io.sstable.format.IndexComponent}
 *       <p></p>
 *     </li>
 *     <li>
 *       {@link Components#DATA}: The actual data/partitions file as an array or partitions. Each partition has the form:
 *       <ul>
 *       <li>A partition header</li>
 *       <li>Maybe a static row</li>
 *       <li>Rows or range tombstone</li>
 *       </ul>
 *       I.e. upon flush {@link Flushing.FlushRunnable#writeSortedContents}
 *       <br>
 *       Down to {@link org.apache.cassandra.io.sstable.format.SortedTableWriter#startPartition}
 *       <br>
 *       Down to {@link org.apache.cassandra.io.sstable.format.SortedTablePartitionWriter#start}
 *       <br>
 *       {@link org.apache.cassandra.io.sstable.format.DataComponent}
 *       <p></p>
 *     </li>
 *     <li>
 *       {@link Components#STATS}: Stats on the data such as min timestamps to later vint encode TTL, markForDeleteAt, etc
 *       <p></p>
 *       {@link org.apache.cassandra.db.rows.EncodingStats}
 *       <br>
 *       {@link org.apache.cassandra.io.sstable.format.StatsComponent}
 *       <p></p>
 *     </li>
 *     <li>
 *       {@link Components#COMPRESSION_INFO}: Contains compresion metadata
 *       <p></p>
 *       {@link org.apache.cassandra.io.compress.CompressedSequentialWriter}
 *       <br>
 *       {@link org.apache.cassandra.io.compress.CompressionMetadata}
 *       <br>
 *       {@link org.apache.cassandra.io.sstable.format.CompressionInfoComponent}
 *       <p></p>
 *     </li>
 *     <li>
 *       {@link Components#DIGEST}: The digest supporting the compression
 *       <p></p>
 *       {@link org.apache.cassandra.io.compress.CompressedSequentialWriter}
 *       <br>
 *       {@link org.apache.cassandra.io.util.ChecksumWriter}
 *       <p></p>
 *     </li>
 *     <li>
 *       {@link Components#FILTER}: Bloom filter for data files
 *       <p></p>
 *       {@link org.apache.cassandra.io.sstable.format.FilterComponent}
 *       <br>
 *       {@link org.apache.cassandra.utils.BloomFilterSerializer}
 *       <p></p>
 *     </li>
 *     <li>
 *       {@link Components#CRC}: CRC for the data
 *       <p></p>
 *       {@link org.apache.cassandra.io.util.ChecksummedSequentialWriter}
 *       <br>
 *       {@link org.apache.cassandra.io.util.ChecksumWriter}
 *       <p></p>
 *     </li>
 *     <li>
 *       {@link Components#TOC}: List of all the components for the SSTable
 *       <p></p>
 *       {@link org.apache.cassandra.io.sstable.format.TOCComponent}
 *     </li>
 *   </ul>
 *
 */
public class BigFormat extends AbstractSSTableFormat<BigTableReader, BigTableWriter>
{
    public static final String NAME = "big";
    // the version written in the 4.x storage compatibility modes
    public static final String STORAGE_COMPATIBILITY_4_VERSION = "nb";
    // the version written in the 5.x storage compatibility modes
    public static final String STORAGE_COMPATIBILITY_5_VERSION = "oa";

    // the version written, "me" in DSE_5_1, "nb" in the other 4.x storage compatibility modes, "oa" in the 5.x ones
    // and "pa" in the others
    private final String currentVersion = versionWrittenIn(StorageCompatibilityMode.onDisk());
    private final Version latestVersion = new BigVersion(this, currentVersion);
    private final BigTableReaderFactory readerFactory = new BigTableReaderFactory();
    private final BigTableWriterFactory writerFactory = new BigTableWriterFactory();

    public static class Components extends SSTableFormat.Components
    {
        public static class Types extends SSTableFormat.Components.Types
        {
            // index of the row keys with pointers to their positions in the data file
            public static final Component.Type PRIMARY_INDEX = Component.Type.createSingleton("PRIMARY_INDEX", "Index.db", true, BigFormat.class);
            // holds SSTable Index Summary (sampling of Index component)
            public static final Component.Type SUMMARY = Component.Type.createSingleton("SUMMARY", "Summary.db", true, BigFormat.class);
        }

        public final static Component PRIMARY_INDEX = Types.PRIMARY_INDEX.getSingleton();
        public final static Component SUMMARY = Types.SUMMARY.getSingleton();

        private static final Set<Component> BATCH_COMPONENTS = ImmutableSet.of(DATA,
                                                                               PRIMARY_INDEX,
                                                                               COMPRESSION_INFO,
                                                                               FILTER,
                                                                               STATS);

        // Used by CNDB, preserved from CC 4.0
        private static final Set<Component> REQUIRED_COMPONENTS = ImmutableSet.of(DATA,
                                                                                  PRIMARY_INDEX,
                                                                                  STATS);

        private static final Set<Component> PRIMARY_COMPONENTS = ImmutableSet.of(DATA,
                                                                                 PRIMARY_INDEX);

        private static final Set<Component> GENERATED_ON_LOAD_COMPONENTS = ImmutableSet.of(FILTER, SUMMARY);

        private static final Set<Component> MUTABLE_COMPONENTS = ImmutableSet.of(STATS,
                                                                                 SUMMARY);

        private static final Set<Component> UPLOAD_COMPONENTS = ImmutableSet.of(DATA,
                                                                                PRIMARY_INDEX,
                                                                                SUMMARY,
                                                                                COMPRESSION_INFO,
                                                                                STATS);
        private static final Set<Component> ALL_COMPONENTS = ImmutableSet.of(DATA,
                                                                             PRIMARY_INDEX,
                                                                             STATS,
                                                                             COMPRESSION_INFO,
                                                                             FILTER,
                                                                             SUMMARY,
                                                                             DIGEST,
                                                                             DIGEST_CRC32C,
                                                                             DIGEST_CRC64NVME,
                                                                             CRC,
                                                                             TOC);
    }

    public BigFormat(Map<String, String> options)
    {
        super(NAME, options);
    }

    public static boolean is(SSTableFormat<?, ?> format)
    {
        return format.name().equals(NAME);
    }

    public static BigFormat getInstance()
    {
        return (BigFormat) Objects.requireNonNull(DatabaseDescriptor.getSSTableFormats().get(NAME), "Unknown SSTable format: " + NAME);
    }

    public static boolean isSelected()
    {
        return is(DatabaseDescriptor.getSelectedSSTableFormat());
    }

    /**
     * The version a node in {@code mode} writes: {@code me} in DSE 5.1, {@code nb} before 5.0, {@code oa} before 6.0,
     * {@code pa} after.
     */
    public static String versionWrittenIn(StorageCompatibilityMode mode)
    {
        if (mode.isDse51())
            return DseCompatibilityConfig.DSE_51_BIG_VERSION;
        return mode.isBefore(6) ? storageCompatibilityVersion(mode) : "pa";
    }

    @Override
    public Version getLatestVersion()
    {
        return latestVersion;
    }

    @Override
    public Version getVersion(String version)
    {
        return new BigVersion(this, version);
    }

    @Override
    public BigTableWriterFactory getWriterFactory()
    {
        return writerFactory;
    }

    @Override
    public BigTableReaderFactory getReaderFactory()
    {
        return readerFactory;
    }

    @Override
    public Set<Component> allComponents()
    {
        return Components.ALL_COMPONENTS;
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
    public Set<Component> generatedOnLoadComponents()
    {
        return Components.GENERATED_ON_LOAD_COMPONENTS;
    }

    @Override
    public SSTableFormat.KeyCacheValueSerializer<BigTableReader, RowIndexEntry> getKeyCacheValueSerializer()
    {
        return KeyCacheValueSerializer.instance;
    }

    @Override
    public IScrubber getScrubber(ColumnFamilyStore cfs, LifecycleTransaction transaction, OutputHandler outputHandler, IScrubber.Options options)
    {
        Preconditions.checkArgument(cfs.metadata().equals(transaction.onlyOne().metadata()), "SSTable metadata does not match current definition");
        return new BigTableScrubber(cfs, transaction, outputHandler, options);
    }

    @Override
    public MetricsProviders getFormatSpecificMetricsProviders()
    {
        return BigTableSpecificMetricsProviders.instance;
    }

    @Override
    public void delete(Descriptor desc)
    {
        try
        {
            if (DatabaseDescriptor.shouldInvalidateKeycacheOnSSTableDeletion())
            {
                // remove key cache entries for the sstable being deleted
                Iterator<KeyCacheKey> it = CacheService.instance.keyCache.keyIterator();
                while (it.hasNext())
                {
                    KeyCacheKey key = it.next();
                    if (key.desc.equals(desc))
                        it.remove();
                }
            }

            deleteComponentsOldestFirst(desc, Sets.intersection(allComponents(), desc.discoverComponents()));
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
        }
    }

    static class KeyCacheValueSerializer implements SSTableFormat.KeyCacheValueSerializer<BigTableReader, RowIndexEntry>
    {
        private final static KeyCacheValueSerializer instance = new KeyCacheValueSerializer();

        @Override
        public void skip(DataInputPlus input) throws IOException
        {
            RowIndexEntry.Serializer.skipForCache(input, getInstance().latestVersion);
        }

        @Override
        public RowIndexEntry deserialize(BigTableReader reader, DataInputPlus input) throws IOException
        {
            return reader.deserializeKeyCacheValue(input);
        }

        @Override
        public void serialize(RowIndexEntry entry, DataOutputPlus output) throws IOException
        {
            entry.serializeForCache(output);
        }
    }

    static class BigTableReaderFactory implements SSTableReaderFactory<BigTableReader, BigTableReader.Builder>
    {
        @Override
        public BigTableReader.Builder builder(Descriptor descriptor)
        {
            return new BigTableReader.Builder(descriptor);
        }

        @Override
        public SSTableReaderLoadingBuilder<BigTableReader, BigTableReader.Builder> loadingBuilder(Descriptor descriptor,
                                                                                                  TableMetadataRef tableMetadataRef,
                                                                                                  Set<Component> components)
        {
            return new BigSSTableReaderLoadingBuilder(new SSTable.Builder<>(descriptor).setTableMetadataRef(tableMetadataRef)
                                                                                       .setComponents(components));
        }

        @Override
        public Pair<DecoratedKey, DecoratedKey> readKeyRange(Descriptor descriptor, IPartitioner partitioner) throws IOException
        {
            return IndexSummaryComponent.loadFirstAndLastKey(descriptor.fileFor(Components.SUMMARY), partitioner);
        }

        @Override
        public Class<BigTableReader> getReaderClass()
        {
            return BigTableReader.class;
        }
    }

    static class BigTableWriterFactory implements SSTableWriterFactory<BigTableWriter, BigTableWriter.Builder>
    {
        @Override
        public long estimateSize(SSTableWriter.SSTableSizeParameters parameters)
        {
            return (long) ((parameters.partitionKeysSize() // index entries
                            + parameters.partitionKeysSize() // keys in data file
                            + parameters.dataSize()) // data
                           * 1.2); // bloom filter and row index overhead
        }

        @Override
        public BigTableWriter.Builder builder(Descriptor descriptor)
        {
            return new BigTableWriter.Builder(descriptor);
        }
    }

    /**
     * @return the version that the releases of the given 4.x or 5.x storage compatibility mode write and read last
     */
    public static String storageCompatibilityVersion(StorageCompatibilityMode mode)
    {
        return mode.isBefore(5) ? STORAGE_COMPATIBILITY_4_VERSION : STORAGE_COMPATIBILITY_5_VERSION;
    }

    static class BigVersion extends Version
    {
        public static final String earliest_supported_version = "ma";
        // the newest version read except in storage compatibility modes CASSANDRA_4 and CASSANDRA_5, whatever version
        // is written
        public static final String latest_supported_version = "pa";

        // ma (3.0.0): swap bf hash order
        //             store rows natively
        // mb (3.0.7, 3.7): commit log lower bound included
        // mc (3.0.8, 3.9): commit log intervals included
        // md (3.0.18, 3.11.4): corrected sstable min/max clustering
        // me (3.0.25, 3.11.11): added hostId of the node from which the sstable originated

        // na (4.0-rc1): uncompressed chunks, pending repair session, isTransient, checksummed sstable metadata file, new Bloomfilter format
        // nb (4.0-rc2): originating host id
        // oa (5.0): improved min/max, partition level deletion presence marker, key range (CASSANDRA-18134)
        //           Long deletionTime to prevent TTL overflow
        //           token space coverage
        // pa (6.0): compression dictionary metadata in CompressionInfo component
        //
        // NOTE: When adding a new version:
        //  - Please add it to LegacySSTableTest
        //  - Please update latest_supported_version
        //  - Please maybe add it to hasOriginatingHostId's regexp

        private final boolean isLatestVersion;
        private final int correspondingMessagingVersion;
        private final boolean hasCommitLogLowerBound;
        private final boolean hasCommitLogIntervals;
        private final boolean hasAccurateMinMax;
        private final boolean hasLegacyMinMax;
        private final boolean hasOriginatingHostId;
        private final boolean hasMaxCompressedLength;
        private final boolean hasPendingRepair;
        private final boolean hasMetadataChecksum;
        private final boolean hasIsTransient;
        private final boolean hasImprovedMinMax;
        private final boolean hasPartitionLevelDeletionPresenceMarker;
        private final boolean hasKeyRange;
        private final boolean hasUintDeletionTime;
        private final boolean hasTokenSpaceCoverage;
        private final boolean indicesAreEncrypted;
        private final boolean metadataIsEncrypted;

        /**
         * CASSANDRA-9067: 4.0 bloom filter representation changed (two longs just swapped)
         * have no 'static' bits caused by using the same upper bits for both bloom filter and token distribution.
         */
        private final boolean hasOldBfFormat;
        // the version its format writes
        private final String currentVersion;

        private final boolean nOrLater;

        BigVersion(BigFormat format, String version)
        {
            super(format, version);

            currentVersion = format.currentVersion;
            boolean oOrLater = version.compareTo("o") >= 0;
            nOrLater = oOrLater || version.compareTo("n") >= 0;
            boolean mOrLater = nOrLater || version.compareTo("m") >= 0;

            isLatestVersion = version.compareTo(currentVersion) == 0;

            // Note that, we probably forgot to change that to 40 for N version, and therefore we cannot do it now.
            correspondingMessagingVersion = version.compareTo("oa") >= 0 ? MessagingService.VERSION_50 : MessagingService.VERSION_30;

            hasCommitLogLowerBound = mOrLater && version.compareTo("mb") >= 0;
            hasCommitLogIntervals = mOrLater && version.compareTo("mc") >= 0;
            hasAccurateMinMax = mOrLater && version.compareTo("md") >= 0 && !oOrLater; // deprecated in 'nc' and to be removed in 'oa'
            hasLegacyMinMax = mOrLater && !oOrLater; // deprecated in 'nc' and to be removed in 'oa'
            // When adding a new version you might need to add it here
            hasOriginatingHostId = nOrLater && version.compareTo("nb") >= 0 || mOrLater && !nOrLater && version.compareTo("me") >= 0;
            hasMaxCompressedLength = nOrLater;
            hasPendingRepair = nOrLater;
            hasIsTransient = nOrLater;
            hasMetadataChecksum = nOrLater;
            hasOldBfFormat = !nOrLater;
            hasImprovedMinMax = oOrLater;
            hasPartitionLevelDeletionPresenceMarker = oOrLater;
            hasKeyRange = oOrLater;
            hasUintDeletionTime = oOrLater;
            hasTokenSpaceCoverage = oOrLater;
            // Encryption is not supported in big format
            indicesAreEncrypted = false;
            metadataIsEncrypted = false;
        }

        @Override
        public boolean isLatestVersion()
        {
            return isLatestVersion;
        }

        @Override
        public int correspondingMessagingVersion()
        {
            return correspondingMessagingVersion;
        }

        @Override
        public boolean hasCommitLogLowerBound()
        {
            return hasCommitLogLowerBound;
        }

        @Override
        public boolean hasCommitLogIntervals()
        {
            return hasCommitLogIntervals;
        }

        @Override
        public boolean hasMaxCompressedLength()
        {
            return hasMaxCompressedLength;
        }

        @Override
        public boolean hasPendingRepair()
        {
            return hasPendingRepair;
        }

        @Override
        public boolean hasIsTransient()
        {
            return hasIsTransient;
        }

        @Override
        public boolean hasMetadataChecksum()
        {
            return hasMetadataChecksum;
        }

        @Override
        public boolean hasOldBfFormat()
        {
            return hasOldBfFormat;
        }

        @Override
        public boolean hasAccurateMinMax()
        {
            return hasAccurateMinMax;
        }

        @Override
        public boolean hasLegacyMinMax()
        {
            return hasLegacyMinMax;
        }

        @Override
        public boolean hasOriginatingHostId()
        {
            return hasOriginatingHostId;
        }

        @Override
        public boolean hasImprovedMinMax()
        {
            return hasImprovedMinMax;
        }

        @Override
        public boolean hasTokenSpaceCoverage()
        {
            return hasTokenSpaceCoverage;
        }

        @Override
        public boolean hasPartitionLevelDeletionsPresenceMarker()
        {
            return hasPartitionLevelDeletionPresenceMarker;
        }

        @Override
        public boolean hasMisplacedPartitionLevelDeletionsPresenceMarker()
        {
            return false;
        }

        @Override
        public boolean hasUIntDeletionTime()
        {
            return hasUintDeletionTime;
        }

        @Override
        public boolean hasKeyRange()
        {
            return hasKeyRange;
        }

        @Override
        public boolean indicesAreEncrypted()
        {
            return indicesAreEncrypted;
        }
        
        @Override
        public boolean metadataIsEncrypted()
        {
            return metadataIsEncrypted;
        }

        @Override
        public boolean isCompatible()
        {
            return isSupported() && !isRefusedByStorageCompatibilityMode();
        }

        @Override
        public boolean isRefusedByStorageCompatibilityMode()
        {
            StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
            return (mode == StorageCompatibilityMode.CASSANDRA_4 || mode == StorageCompatibilityMode.CASSANDRA_5) && isNewerThan(mode);
        }

        @Override
        public boolean isNewerThanStorageCompatibilityMode()
        {
            StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
            return (mode == StorageCompatibilityMode.HCD_1 || mode == StorageCompatibilityMode.HCD_2) && isNewerThan(mode);
        }

        private boolean isNewerThan(StorageCompatibilityMode mode)
        {
            return isSupported() && version.charAt(0) > storageCompatibilityVersion(mode).charAt(0);
        }

        private boolean isSupported()
        {
            return version.compareTo(earliest_supported_version) >= 0 && version.charAt(0) <= latest_supported_version.charAt(0);
        }

        @Override
        public boolean isCompatibleForStreaming()
        {
            return isCompatible() && version.charAt(0) == currentVersion.charAt(0);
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
        public ByteComparable.Version getByteComparableVersion()
        {
            return ByteComparable.Version.OSS41;
        }

        @Override
        public boolean hasImplicitlyFrozenTuples()
        {
            return true;
        }

        @Override
        public boolean hasPre40Encoding()
        {
            return !nOrLater;
        }
    }

    private static class BigTableSpecificMetricsProviders implements MetricsProviders
    {
        private final static BigTableSpecificMetricsProviders instance = new BigTableSpecificMetricsProviders();

        private final Iterable<GaugeProvider<?>> gaugeProviders = Iterables.concat(BloomFilterMetrics.instance.getGaugeProviders(),
                                                                                   IndexSummaryMetrics.instance.getGaugeProviders(),
                                                                                   KeyCacheMetrics.instance.getGaugeProviders());

        @Override
        public Iterable<GaugeProvider<?>> getGaugeProviders()
        {
            return gaugeProviders;
        }
    }

    @SuppressWarnings("unused")
    public static class BigFormatFactory implements Factory
    {
        @Override
        public String name()
        {
            return NAME;
        }

        @Override
        public SSTableFormat<?, ?> getInstance(Map<String, String> options)
        {
            return new BigFormat(options);
        }
    }
}
