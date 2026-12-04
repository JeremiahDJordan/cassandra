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

package org.apache.cassandra.service;

import java.util.HashMap;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The record of the last compatibility mode and the modes gossiped by a node started in storage_compatibility_mode
 * DSE_6_8 or DSE_6_9, then UPGRADING, then NONE.
 */
public class DseModeRecordTest extends CQLTester
{
    @Test
    public void testRecord()
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
            {
                assertThat(start(dseMode)).isEqualTo("mode=" + dseMode + ";compat=" + dseMode);
                assertThat(record()).isEqualTo(dseMode.name());
                assertThat(start(StorageCompatibilityMode.UPGRADING)).isEqualTo("mode=UPGRADING;compat=" + dseMode);
                assertThat(record()).isEqualTo(dseMode.name());
                assertThat(start(StorageCompatibilityMode.NONE)).isEqualTo("mode=NONE;compat=none");
                assertThat(record()).isNull();
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    private static String start(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ApacheUpgradePath.instance.initialize();
        Map<ApplicationState, VersionedValue> states = new HashMap<>();
        ApacheUpgradePath.instance.beforeGossipStart(states);
        return states.get(ApacheUpgradePath.GOSSIP_STATE).value;
    }

    private static String record()
    {
        File file = new File(DatabaseDescriptor.getMetadataDirectory(), ApacheUpgradePath.FILE);
        return file.exists() ? String.join("", FileUtils.readLines(file)).trim() : null;
    }
}
