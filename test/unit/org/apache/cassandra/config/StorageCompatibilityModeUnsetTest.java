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

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.sai.disk.format.Version;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DSE_MODES_ENABLED;
import static org.apache.cassandra.config.StorageCompatibilityModeForks.run;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a tool writes when its cassandra.yaml has no {@code storage_compatibility_mode}, and a client without
 * {@code cassandra.client.storage_compatibility_mode}. The mode of a node with that file, and of such a client, comes
 * from {@code -Dcassandra.test.storage_compatibility_mode} (default {@code HCD_2}): each case runs in a JVM of its own
 * started with its mode, whatever the test target sets.
 */
public class StorageCompatibilityModeUnsetTest
{
    /** A tool reading a cassandra.yaml without the key writes as a node with that file, in {@code HCD_1}. */
    @Test
    public void toolWritesAsANodeInHcd1()
    {
        run(ToolInHcd1.class, "HCD_1");
    }

    /** A client in a default mode this release refuses doesn't initialize. */
    @Test
    public void clientRefusesADseDefaultMode()
    {
        run(ClientInDse68.class, "DSE_6_8");
    }

    /** Runs only through {@link #clientRefusesADseDefaultMode()}. */
    public static class ClientInDse68
    {
        @Test
        public void refused()
        {
            try (WithProperties properties = new WithProperties().clear(TEST_DSE_MODES_ENABLED))
            {
                assertThatThrownBy(DatabaseDescriptor::clientInitialization)
                .isInstanceOf(ConfigurationException.class)
                .hasMessage("storage_compatibility_mode DSE_6_8 is not supported by this release: DSE clusters upgrade " +
                            "to HCD 2.0 (DataStax 5.0) first, and from there to this release in " +
                            "storage_compatibility_mode HCD_2");
            }
        }
    }

    /** Runs only through {@link #toolWritesAsANodeInHcd1()}. */
    public static class ToolInHcd1 extends StorageCompatibilityModeWritersTester
    {
        @BeforeClass
        public static void initialize() throws Exception
        {
            toolInitialization(null, "big", true);
        }

        @Override
        protected String sstableVersion()
        {
            return "big-nb";
        }

        @Override
        protected Version saiVersion()
        {
            return Version.EC;
        }

        @Override
        protected String schemaMemtableType()
        {
            return "frozen<map<text, text>>";
        }

        @Override
        protected boolean compactionHistoryHasProperties()
        {
            return false;
        }
    }
}
