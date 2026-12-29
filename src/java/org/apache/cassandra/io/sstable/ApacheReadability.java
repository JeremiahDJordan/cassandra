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

package org.apache.cassandra.io.sstable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableSet;

import org.apache.cassandra.io.compress.DeflateCompressor;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.compress.NoopCompressor;
import org.apache.cassandra.io.compress.SnappyCompressor;
import org.apache.cassandra.io.compress.ZstdCompressor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.schema.CompressionParams;

/**
 * What of an sstable Apache Cassandra 4.0 can't read: a format other than big, a checksum type other than CRC32 or
 * none it can tell, and a compressor it doesn't have.
 */
public final class ApacheReadability
{
    // the sstable compressors of Apache Cassandra 4.0 (cassandra-4.0.21 org.apache.cassandra.io.compress)
    private static final ImmutableSet<Class<? extends ICompressor>> COMPRESSORS = ImmutableSet.of(LZ4Compressor.class,
                                                                                                  SnappyCompressor.class,
                                                                                                  DeflateCompressor.class,
                                                                                                  ZstdCompressor.class,
                                                                                                  NoopCompressor.class);

    private ApacheReadability()
    {
    }

    /**
     * The reasons Apache Cassandra 4.0 can't read the files of an sstable of {@code version} with {@code components},
     * compressed with {@code compression} unless it is null; empty if it can.
     */
    public static List<String> unreadable(Version version, Collection<Component> components, @Nullable CompressionParams compression)
    {
        List<String> reasons = new ArrayList<>();
        if (version.getSSTableFormat().getType() != SSTableFormat.Type.BIG)
            reasons.add("format " + version.getSSTableFormat().getType().name + ", while Apache Cassandra 4.0 reads only " + SSTableFormat.Type.BIG.name);
        if (components.contains(Component.DIGEST_CRC32C))
            reasons.add("checksum type CRC32C");
        else if (components.contains(Component.DIGEST_CRC64NVME))
            reasons.add("checksum type CRC64NVME");
        // a stream leaves out the digests of other checksum types by default
        else if (!components.contains(Component.DIGEST))
            reasons.add("no digest that names its checksum type");
        if (compression != null && compression.isEnabled() && !COMPRESSORS.contains(compression.klass()))
            reasons.add("compressor " + compression.klass().getName());
        return reasons;
    }

    /**
     * The reasons Apache Cassandra 4.0 can't read the files of {@code sstable}; empty if it can.
     */
    public static List<String> unreadable(SSTableReader sstable)
    {
        return unreadable(sstable.descriptor.version, sstable.components(), sstable.compression ? sstable.getCompressionMetadata().parameters : null);
    }
}
