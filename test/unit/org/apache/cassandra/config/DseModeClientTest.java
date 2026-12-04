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

import java.nio.file.Files;

import org.junit.Test;

import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.CQLSSTableWriter;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * A client whose configuration sets storage_compatibility_mode DSE_6_8, such as CQLSSTableWriter, writes sstables DSE
 * reads: bti bb, numeric generations, deletion times capped at 2038, and not big.
 */
public class DseModeClientTest
{
    @Test
    public void testClientWritesForMode()
    {
        Config config = new Config();
        config.storage_compatibility_mode = StorageCompatibilityMode.DSE_6_8;
        DatabaseDescriptor.clientInitialization(true, () -> config);

        assertEquals(StorageCompatibilityMode.DSE_6_8, DatabaseDescriptor.getStorageCompatibilityModeForWrites());
        assertEquals("bb", new BtiFormat(null).getLatestVersion().version);
        assertFalse(DatabaseDescriptor.isUUIDSSTableIdentifiersEnabled());
        assertEquals(CellData.MAX_DELETION_TIME_2038_LEGACY_CAP, CellData.getVersionedMaxDeletiontionTime());
        assertThatThrownBy(() -> CQLSSTableWriter.builder()
                                                 .inDirectory(Files.createTempDirectory("dse-client").toString())
                                                 .forTable("CREATE TABLE ks.t (pk int PRIMARY KEY, v int)")
                                                 .using("INSERT INTO ks.t (pk, v) VALUES (?, ?)")
                                                 .withFormat(new BigFormat(null))
                                                 .build())
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("Selected sstable format 'big' is not available when in storage compatibility mode 'DSE_6_8'");
    }
}
