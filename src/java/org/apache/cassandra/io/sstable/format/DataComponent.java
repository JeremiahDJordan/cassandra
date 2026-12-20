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

import java.util.EnumMap;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config.DiskAccessMode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.DseCompatibilityConfig;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compression.CompressionDictionaryManager;
import org.apache.cassandra.io.DirectIoSupport;
import org.apache.cassandra.io.compress.CompressedSequentialWriter;
import org.apache.cassandra.io.compress.DirectCompressedSequentialWriter;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.ChecksummedSequentialWriter;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ChecksumType;

import static org.apache.cassandra.io.DirectIoSupport.NOT_A_WRITER;
import static org.apache.cassandra.io.DirectIoSupport.SUPPORTED;
import static org.apache.cassandra.io.DirectIoSupport.UNSUPPORTED_CORRECTNESS;
import static org.apache.cassandra.io.DirectIoSupport.UNSUPPORTED_POLICY;

public class DataComponent
{
    private static final EnumMap<OperationType, DirectIoSupport> DIRECT_WRITE_SUPPORT = buildDirectWriteSupport();

    private static EnumMap<OperationType, DirectIoSupport> buildDirectWriteSupport()
    {
        EnumMap<OperationType, DirectIoSupport> m = new EnumMap<>(OperationType.class);

        // append()-only writers; safe under O_DIRECT.
        m.put(OperationType.CLEANUP, SUPPORTED);
        m.put(OperationType.UPGRADE_SSTABLES, SUPPORTED);
        m.put(OperationType.MAJOR_COMPACTION, SUPPORTED);
        m.put(OperationType.GARBAGE_COLLECT, SUPPORTED);
        m.put(OperationType.WRITE, SUPPORTED);
        m.put(OperationType.ANTICOMPACTION, SUPPORTED);
        m.put(OperationType.COMPACTION, SUPPORTED);
        m.put(OperationType.TOMBSTONE_COMPACTION, SUPPORTED);
        m.put(OperationType.STREAM, SUPPORTED);
        // writesData==false yet these still reach buildWriter() (RELOCATE via relocateSSTables, UNKNOWN via
        // the offline sstablesplit tool), which is why classification can't key off writesData. CASSANDRA-21134.
        m.put(OperationType.RELOCATE, SUPPORTED);
        m.put(OperationType.UNKNOWN, SUPPORTED);

        // tryAppend() needs mark()/resetAndTruncate(), unsupported under O_DIRECT.
        m.put(OperationType.SCRUB, UNSUPPORTED_CORRECTNESS);

        // Flushed data is hot; keep it in the page cache.
        m.put(OperationType.FLUSH, UNSUPPORTED_POLICY);

        // These never construct a data-file writer (read-only, rewrite a non-data component, or write their
        // own files), so they never reach buildWriter(). Classified only to keep the map total.
        m.put(OperationType.P0, NOT_A_WRITER);
        m.put(OperationType.VERIFY, NOT_A_WRITER);
        m.put(OperationType.VALIDATION, NOT_A_WRITER);
        m.put(OperationType.INDEX_BUILD, NOT_A_WRITER);
        m.put(OperationType.VIEW_BUILD, NOT_A_WRITER);
        m.put(OperationType.INDEX_SUMMARY, NOT_A_WRITER);
        m.put(OperationType.KEY_CACHE_SAVE, NOT_A_WRITER);
        m.put(OperationType.ROW_CACHE_SAVE, NOT_A_WRITER);
        m.put(OperationType.COUNTER_CACHE_SAVE, NOT_A_WRITER);

        // DataStax operations stay on buffered writes until each one is checked under O_DIRECT.
        m.put(OperationType.RESTORE, UNSUPPORTED_POLICY);
        m.put(OperationType.REMOTE_RELOAD, UNSUPPORTED_POLICY);
        m.put(OperationType.REMOTE_COMPACTION, UNSUPPORTED_POLICY);
        m.put(OperationType.REMOTE_RELOAD_FOR_REPAIR, UNSUPPORTED_POLICY);
        m.put(OperationType.TRUNCATE_TABLE, UNSUPPORTED_POLICY);
        m.put(OperationType.DROP_TABLE, UNSUPPORTED_POLICY);
        m.put(OperationType.REMOVE_UNREADEABLE, UNSUPPORTED_POLICY);
        m.put(OperationType.REGION_BOOTSTRAP, UNSUPPORTED_POLICY);
        m.put(OperationType.REGION_DECOMMISSION, UNSUPPORTED_POLICY);
        m.put(OperationType.REGION_REPAIR, UNSUPPORTED_POLICY);
        m.put(OperationType.SSTABLE_DISCARD, UNSUPPORTED_POLICY);
        m.put(OperationType.INITIAL_LOAD, UNSUPPORTED_POLICY);

        // Total over the enum so a newly-added OperationType fails here at class-load instead of throwing
        // from buildWriter() in production (CASSANDRA-21134: RELOCATE slipped through the old writesData gate).
        for (OperationType op : OperationType.values())
            if (!m.containsKey(op))
                throw new AssertionError("Missing direct-write classification for " + op
                                         + " — every OperationType must be SUPPORTED, UNSUPPORTED_*, or NOT_A_WRITER");
        return m;
    }

    private static final ChecksumType checksumType = CassandraRelevantProperties.SSTABLE_CHECKSUM_TYPE.getEnum(ChecksumType.CRC32);
    static final Component digestComponent = getDigestComponent();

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
                                               OperationType operationType,
                                               CompressionDictionaryManager compressionDictionaryManager)
    {
        DseCompatibilityConfig.checkToolSSTableOutput();
        if (compression.isEnabled())
        {
            CompressionParams compressionParams = buildCompressionParams(compression, descriptor.ksname, operationType);
            if (descriptor.version.hasPre40Encoding())
            {
                // 3.x readers decompress every chunk: a table's min_compress_ratio does not apply
                return new CompressedSequentialWriter(descriptor.fileFor(Components.DATA),
                                                      descriptor.fileFor(Components.COMPRESSION_INFO),
                                                      descriptor.fileFor(digestComponent),
                                                      checksumType,
                                                      options,
                                                      compressionParams.withEveryChunkCompressed(),
                                                      metadataCollector,
                                                      true);
            }

            if (DatabaseDescriptor.getBackgroundWriteDiskAccessMode() == DiskAccessMode.direct
                && isDirectWriteSupported(operationType))
            {
                return new DirectCompressedSequentialWriter(descriptor.fileFor(Components.DATA),
                                                            descriptor.fileFor(Components.COMPRESSION_INFO),
                                                            descriptor.fileFor(digestComponent),
                                                            checksumType,
                                                            options,
                                                            compressionParams,
                                                            metadataCollector,
                                                            compressionDictionaryManager);
            }
            else
            {
                return new CompressedSequentialWriter(descriptor.fileFor(Components.DATA),
                                                      descriptor.fileFor(Components.COMPRESSION_INFO),
                                                      descriptor.fileFor(digestComponent),
                                                      checksumType,
                                                      options,
                                                      compressionParams,
                                                      metadataCollector,
                                                      compressionDictionaryManager);
            }
        }
        else
        {
            return new ChecksummedSequentialWriter(descriptor.fileFor(Components.DATA),
                                                   descriptor.fileFor(Components.CRC),
                                                   descriptor.fileFor(digestComponent),
                                                   checksumType,
                                                   options);
        }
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

    @VisibleForTesting
    static boolean isDirectWriteSupported(OperationType operationType)
    {
        DirectIoSupport support = DIRECT_WRITE_SUPPORT.get(operationType);
        if (support == null)
            throw new IllegalStateException("OperationType " + operationType + " has no direct-write classification");
        return support.isSupported();
    }

}
