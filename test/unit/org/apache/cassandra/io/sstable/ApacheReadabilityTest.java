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

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.Version;
import org.apache.cassandra.schema.CompressionParams;

import static org.assertj.core.api.Assertions.assertThat;

public class ApacheReadabilityTest
{
    private static final Version BIG = SSTableFormat.Type.BIG.info.getLatestVersion();

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testUnreadable()
    {
        assertThat(ApacheReadability.unreadable(BIG, ImmutableSet.of(Component.DATA, Component.DIGEST), CompressionParams.lz4())).isEmpty();

        assertThat(ApacheReadability.unreadable(SSTableFormat.Type.BTI.info.getLatestVersion(), ImmutableSet.of(Component.DATA, Component.DIGEST), null))
        .containsExactly("format bti, while Apache Cassandra 4.0 reads only big");
        assertThat(ApacheReadability.unreadable(BIG, ImmutableSet.of(Component.DATA, Component.DIGEST_CRC32C), null))
        .containsExactly("checksum type CRC32C");
        // a whole sstable streamed without its CRC32C digest
        assertThat(ApacheReadability.unreadable(BIG, ImmutableSet.of(Component.DATA), null))
        .containsExactly("no digest that names its checksum type");
        assertThat(ApacheReadability.unreadable(BIG, ImmutableSet.of(Component.DATA, Component.DIGEST), CompressionParams.fromMap(ImmutableMap.of("class", "AdaptiveCompressor"))))
        .containsExactly("compressor org.apache.cassandra.io.compress.AdaptiveCompressor");
    }
}
