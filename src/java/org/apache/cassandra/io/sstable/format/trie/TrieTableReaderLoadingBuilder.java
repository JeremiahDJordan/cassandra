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
import java.util.Optional;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.compress.CompressionMetadata;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.KeyReader;
import org.apache.cassandra.io.sstable.SSTable;
import org.apache.cassandra.io.sstable.format.CompressionInfoComponent;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.SortedTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.format.TOCComponent;
import org.apache.cassandra.io.sstable.format.bti.BtiTableReaderLoadingBuilder;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat.Components;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.sstable.metadata.ValidationMetadata;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FilterFactory;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.Throwables;

import static com.google.common.base.Preconditions.checkArgument;

public class TrieTableReaderLoadingBuilder extends SortedTableReaderLoadingBuilder<TrieTableReader, TrieTableReader.Builder>
{
    private static final Logger logger = LoggerFactory.getLogger(TrieTableReaderLoadingBuilder.class);

    public TrieTableReaderLoadingBuilder(SSTable.Builder<?, ?> builder)
    {
        super(builder);
    }

    @Override
    public KeyReader buildKeyReader(TableMetrics tableMetrics) throws IOException
    {
        StatsComponent statsComponent = StatsComponent.load(descriptor, MetadataType.STATS, MetadataType.HEADER, MetadataType.VALIDATION);
        TableMetadata metadata = tableMetadataRef.getLocal();
        try (CompressionMetadata compressionMetadata = CompressionInfoComponent.maybeLoad(descriptor, components, statsComponent.statsMetadata().zeroCopyMetadata))
        {
            FileHandle dFile = dataFileBuilder(statsComponent.statsMetadata())
                               .withCompressionMetadata(compressionMetadata)
                               .withCrcCheckChance(() -> tableMetadataRef.getLocal().params.crcCheckChance)
                               .complete();
            FileHandle pFile = null;
            try (CompressionMetadata partitionsEncryption = BtiTableReaderLoadingBuilder.indexEncryptionMetadata(descriptor, compressionMetadata))
            {
                pFile = partitionsFileBuilder(partitionsEncryption).complete();
                TrieTableFooter footer = TrieTableFooter.read(pFile);
                SerializationHeader header = statsComponent.serializationHeader(descriptor, metadata, false);
                return TrieTableReader.openStandaloneKeyReader(dFile, pFile, footer, header, metadata, descriptor);
            }
            catch (Throwable t)
            {
                Throwables.closeNonNullAndAddSuppressed(t, dFile, pFile);
                throw t;
            }
        }
    }

    @Override
    protected void openComponents(TrieTableReader.Builder builder, SSTable.Owner owner, boolean validate, boolean online) throws IOException
    {
        try
        {
            StatsComponent statsComponent = StatsComponent.load(descriptor, MetadataType.STATS, MetadataType.VALIDATION, MetadataType.HEADER, MetadataType.COMPACTION);
            TableMetadata localMeta = builder.getTableMetadataRef().getLocal();
            SerializationHeader header = statsComponent.serializationHeader(descriptor, localMeta, !online);
            builder.setSerializationHeader(header);
            checkArgument(!online || header != null);

            StatsMetadata statsMetadata = statsComponent.statsMetadata();
            builder.setStatsMetadata(statsMetadata);
            builder.setCompactionMetadata(Optional.ofNullable(statsComponent.compactionMetadata()));
            ValidationMetadata validationMetadata = statsComponent.validationMetadata();
            validatePartitioner(localMeta, validationMetadata);

            try (CompressionMetadata compressionMetadata = CompressionInfoComponent.maybeLoad(descriptor, components, statsMetadata.zeroCopyMetadata))
            {
                FileHandle dataFile = dataFileBuilder(statsMetadata)
                                      .withCompressionMetadata(compressionMetadata)
                                      .withCrcCheckChance(() -> tableMetadataRef.getLocal().params.crcCheckChance)
                                      .complete();
                builder.setDataFile(dataFile);
            }

            TrieTableFooter footer = null;
            try
            {
                try (CompressionMetadata partitionsEncryption = BtiTableReaderLoadingBuilder.indexEncryptionMetadata(descriptor, builder.getDataFile().compressionMetadata().orElse(null)))
                {
                    builder.setPartitionsFile(partitionsFileBuilder(partitionsEncryption).complete());
                }
                footer = TrieTableFooter.read(builder.getPartitionsFile());
                if (footer.dataLength != builder.getDataFile().dataLength())
                    throw new CorruptSSTableException(new IOException(String.format("TrieTable Data.db has length %d, its index expects %d",
                                                                                    builder.getDataFile().dataLength(), footer.dataLength)),
                                                      descriptor.fileFor(Components.DATA));
                builder.setSamples(footer.readSamples(builder.getPartitionsFile()));
            }
            catch (IOException | RuntimeException | FSReadError ex)
            {
                // An offline tool opening the sstable without validation, as the scrub does, can still read the
                // frames of Data.db.
                if (validate || online || header == null)
                    throw ex;
                logger.warn("Opening {} without its partition index, which cannot be read: {}", descriptor, ex.getMessage());
                footer = unreadableIndexFooter(footer, header, localMeta, statsMetadata, builder.getDataFile().dataLength());
                builder.setSamples(TrieTablePartitionIndex.Samples.EMPTY);
                builder.setUnreadableIndex(ex);
                if (builder.getPartitionsFile() == null)
                    builder.setPartitionsFile(builder.getDataFile().sharedCopy());
            }
            builder.setFooter(footer);

            IPartitioner partitioner = localMeta.partitioner;
            if (statsMetadata != null && statsMetadata.firstKey != null && statsMetadata.lastKey != null)
            {
                builder.setFirst(partitioner.decorateKey(statsMetadata.firstKey));
                builder.setLast(partitioner.decorateKey(statsMetadata.lastKey));
            }
            else if (footer.firstKey != null && footer.lastKey != null)
            {
                builder.setFirst(partitioner.decorateKey(footer.firstKey));
                builder.setLast(partitioner.decorateKey(footer.lastKey));
            }

            boolean filterNeeded = online;
            if (filterNeeded)
                builder.setFilter(loadFilter(validationMetadata));
            boolean rebuildFilter = filterNeeded && builder.getFilter() == null;

            if (rebuildFilter)
            {
                IFilter filter = buildBloomFilter(builder.getDataFile(), builder.getPartitionsFile(), footer, header, localMeta);
                builder.setFilter(filter);
                FilterComponent.save(filter, descriptor, false);
                if (validationMetadata.bloomFilterFPChance != localMeta.params.bloomFilterFpChance)
                {
                    StatsComponent.load(descriptor, MetadataType.values())
                                  .with(validationMetadata.withBloomFilterFPChance(localMeta.params.bloomFilterFpChance))
                                  .save(descriptor);
                }
                if (descriptor.fileFor(Components.FILTER).exists())
                    TOCComponent.maybeAdd(descriptor, Components.FILTER);
            }

            if (builder.getFilter() == null)
                builder.setFilter(FilterFactory.AlwaysPresent);
        }
        catch (IOException | RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, builder.getDataFile(), builder.getPartitionsFile(), builder.getFilter());
            throw ex;
        }
    }

    /// The footer of an sstable whose index cannot be read: its partitions are numbered and their columns encoded as
    /// `footer` gives if it could be read, and otherwise as the table is now. Its root position only says that the
    /// index is not empty.
    private static TrieTableFooter unreadableIndexFooter(@Nullable TrieTableFooter footer,
                                                         SerializationHeader header,
                                                         TableMetadata metadata,
                                                         StatsMetadata statsMetadata,
                                                         long dataLength)
    {
        TrieTableFooter.Builder builder = TrieTableFooter.builder()
                                                         .rootPosition(1)
                                                         .dataLength(dataLength)
                                                         .keys(statsMetadata.firstKey, statsMetadata.lastKey);
        if (footer != null)
            return builder.formatFlags(footer.formatFlags)
                          .columnIndexes(footer.staticIndexes, footer.regularIndexes)
                          .maxDeletionOrExpiringTimestamp(footer.hasMaxDeletionOrExpiringTimestamp, footer.maxDeletionOrExpiringTimestamp)
                          .partitionCount(footer.partitionCount)
                          .build();
        TableMetadata writeMetadata = TrieBackedPartition.withDroppedColumns(metadata, header.columns());
        return builder.maxDeletionOrExpiringTimestamp(true, Long.MAX_VALUE)
                      .columnIndexes(TrieSchemaNormalizer.staticColumnIndexesFor(writeMetadata, header.columns().statics),
                                     TrieSchemaNormalizer.regularColumnIndexesFor(writeMetadata, header.columns().regulars))
                      .partitionCount(Math.max(1, statsMetadata.estimatedPartitionSize.count()))
                      .build();
    }

    private FileHandle.Builder partitionsFileBuilder(@Nullable CompressionMetadata partitionsEncryption)
    {
        FileHandle.Builder builder = StorageProvider.instance.fileHandleBuilderFor(descriptor, Components.PARTITION_INDEX)
                                                             .withChunkCache(chunkCache)
                                                             .mmapped(ioOptions.indexDiskAccessMode);
        return BtiTableReaderLoadingBuilder.withIndexEncryption(builder, descriptor, partitionsEncryption);
    }

    private IFilter buildBloomFilter(FileHandle dataFile,
                                     FileHandle partitionsFile,
                                     TrieTableFooter footer,
                                     SerializationHeader header,
                                     TableMetadata metadata) throws IOException
    {
        IFilter bf = null;
        try (KeyReader keyReader = TrieTableReader.openStandaloneKeyReader(dataFile.sharedCopy(),
                                                                           partitionsFile.sharedCopy(),
                                                                           footer,
                                                                           header,
                                                                           metadata,
                                                                           descriptor))
        {
            bf = FilterFactory.getFilter(Math.max(1L, footer.partitionCount), metadata.params.bloomFilterFpChance);
            while (!keyReader.isExhausted())
            {
                DecoratedKey dk = metadata.partitioner.decorateKey(keyReader.key());
                bf.add(dk);
                keyReader.advance();
            }
            return bf;
        }
        catch (IOException | RuntimeException | Error ex)
        {
            Throwables.closeNonNullAndAddSuppressed(ex, bf);
            throw ex;
        }
    }
}
