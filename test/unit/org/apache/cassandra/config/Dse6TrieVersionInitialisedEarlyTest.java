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

package org.apache.cassandra.config;

import org.junit.Test;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node in {@code storage_compatibility_mode: DSE_6_8} writes trie version {@code bb} even when the trie version class
 * was initialised before the mode applied: the format takes its version when it is created. In a class of its own:
 * the case depends on the class initialisation order of a fresh JVM.
 */
public class Dse6TrieVersionInitialisedEarlyTest
{
    @Test
    public void daemonWritesTheTrieVersionOfTheModeAfterAnEarlyClassLoad() throws Exception
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_6_8);
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION))
        {
            // loaded before the mode applies
            Class.forName("org.apache.cassandra.io.sstable.format.bti.BtiFormat$BtiVersion", true, getClass().getClassLoader());

            Config config = DatabaseDescriptor.loadConfig();
            config.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_8;
            config.paxos_variant = Config.PaxosVariant.v1;
            config.sstable.selected_format = "bti";

            DatabaseDescriptor.daemonInitialization(() -> config);
            assertThat(TRIE_INDEX_FORMAT_VERSION.getString()).isEqualTo("bb");
            assertThat(DatabaseDescriptor.getSelectedSSTableFormat().getLatestVersion().version).isEqualTo("bb");
        }
    }
}
