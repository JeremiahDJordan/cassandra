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

package org.apache.cassandra.io.sstable.format;

import javax.annotation.Nullable;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.io.compress.CompressedSequentialWriter;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.ChecksummedSequentialWriter;
import org.apache.cassandra.io.util.DiskOptimizationStrategy;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ChecksumType;

public class DataComponent
{
    private static final ChecksumType checksumType = CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE.getEnum(ChecksumType.CRC32);
    static final Component digestComponent = getDigestComponent();

    /** The smallest size of the chunks that uncompressed data is read in, which all others are a multiple of. */
    private static final int CRC_CHUNK_SIZE = DiskOptimizationStrategy.MIN_BUFFER_SIZE;

    private static Component getDigestComponent()
    {
        switch (checksumType)
        {
            case CRC32:
                return Components.DIGEST;
            case CRC32C:
                return Components.DIGEST_CRC32C;
            case CRC64NVME:
                return Components.DIGEST_CRC64NVME;
            default:
                throw new IllegalStateException("Unexpected checksumType for digest file: " + checksumType);
        }
    }

    public static SequentialWriter buildWriter(Descriptor descriptor,
                                               CompressionParams compression,
                                               SequentialWriterOption options,
                                               MetadataCollector metadataCollector,
                                               OperationType operationType)
    {
        return buildWriter(descriptor, compression, options, metadataCollector, operationType, true);
    }

    /**
     * @param applySelector whether {@code compression} is the one of the table, which the
     *                      {@link CompressionParams.Selector} can change for the operation, or the one to write with
     */
    static SequentialWriter buildWriter(Descriptor descriptor,
                                        CompressionParams compression,
                                        SequentialWriterOption options,
                                        MetadataCollector metadataCollector,
                                        OperationType operationType,
                                        boolean applySelector)
    {
        DseCompatibilityConfig.checkToolSSTableOutput();
        if (compression.isEnabled())
        {
            CompressionParams compressionParams = applySelector
                                                  ? buildCompressionParams(compression, descriptor.ksname, operationType)
                                                  : compression;
            boolean pre40Layout = descriptor.version.hasPre40Encoding();
            // 3.x readers decompress every chunk: a table's min_compress_ratio does not apply
            if (pre40Layout)
                compressionParams = compressionParams.withEveryChunkCompressed();
            return new CompressedSequentialWriter(descriptor.fileFor(Components.DATA),
                                                  descriptor.fileFor(Components.COMPRESSION_INFO),
                                                  descriptor.fileFor(digestComponent),
                                                      checksumType,
                                                  options,
                                                  compressionParams,
                                                  metadataCollector,
                                                  pre40Layout);
        }
        else
        {
            return new ChecksummedSequentialWriter(descriptor.fileFor(Components.DATA),
                                                   descriptor.fileFor(Components.CRC),
                                                   CRC_CHUNK_SIZE,
                                                   descriptor.fileFor(digestComponent),
                                                   checksumType,
                                                   options);
        }
    }

    /**
     * @return the CRC file written by {@code dataWriter}, or null if it has none or did not finish it yet
     */
    @Nullable
    public static FileHandle.Builder completeCrcFile(Descriptor descriptor, SequentialWriter dataWriter, ChunkCache chunkCache)
    {
        return dataWriter instanceof ChecksummedSequentialWriter && ((ChecksummedSequentialWriter) dataWriter).isCrcFileComplete()
               ? crcFileBuilder(descriptor, chunkCache)
               : null;
    }

    /** What opens the file with the checksums of an uncompressed sstable, which are read as the data is, one page at a time. */
    public static FileHandle.Builder crcFileBuilder(Descriptor descriptor, ChunkCache chunkCache)
    {
        return StorageProvider.instance.fileHandleBuilderFor(descriptor, Components.CRC)
                                       .withChunkCache(chunkCache)
                                       .bufferSize(DiskOptimizationStrategy.MIN_BUFFER_SIZE);
    }

    /**
     * Given an OpType, determine the correct Compression Parameters
     *
     * @return {@link CompressionParams}
     */
    private static CompressionParams buildCompressionParams(CompressionParams compression, String keyspace, OperationType operationType)
    {
        CompressionParams compressionParams = compression;

        if (compressionParams.getSstableCompressor() != null)
        {
            if (operationType == OperationType.FLUSH)
            {
                // When we are flushing out of the memtable throughput of the compressor is critical as flushes,
                // especially of large tables, can queue up and potentially block writes.
                // This optimization allows us to fall back to a faster compressor if a particular
                // compression algorithm indicates we should. See CASSANDRA-15379 for more details.
                compressionParams = compressionParams.forFlush(keyspace);
            }
            else
            {
                // Allows to plugin custom per-keyspace resolution of compressionParams
                compressionParams = compressionParams.forCompaction(keyspace);
            }
        }
        return compressionParams;
    }
}
