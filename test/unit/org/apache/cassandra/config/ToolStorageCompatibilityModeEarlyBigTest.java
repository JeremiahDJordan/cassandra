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

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.CASSANDRA_CONFIG;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * An offline tool writes the big version of the mode of its cassandra.yaml even when the big version class was loaded
 * before the cassandra.yaml was read: the format takes its version when it is created. In a JVM of its own, where a
 * node without a configured mode runs in {@code HCD_1}.
 */
public class ToolStorageCompatibilityModeEarlyBigTest
{
    @Test
    public void writesTheVersionOfTheModeAfterAnEarlyClassLoad()
    {
        StorageCompatibilityModeForks.run(EarlyBig.class, "HCD_1");
    }

    /** Runs only through {@link #writesTheVersionOfTheModeAfterAnEarlyClassLoad()}. */
    public static class EarlyBig
    {
        @Rule
        public TemporaryFolder temp = new TemporaryFolder();

        @Test
        public void writesTheVersionOfTheModeAfterAnEarlyClassLoad() throws Exception
        {
            String yaml = StorageCompatibilityModeWritersTester.yaml(temp, StorageCompatibilityMode.UPGRADING, "big")
                                                               .toUri().toString();
            try (WithProperties properties = new WithProperties().set(CASSANDRA_CONFIG, yaml))
            {
                // loaded before the configuration, in the mode of a node without one
                Class.forName(BigFormat.class.getName() + "$BigVersion");
                DatabaseDescriptor.toolInitialization();
                assertThat(BigFormat.getInstance().getLatestVersion().version).isEqualTo("pa");
                DseCompatibilityConfig.checkToolSSTableOutput();
            }
        }
    }
}
