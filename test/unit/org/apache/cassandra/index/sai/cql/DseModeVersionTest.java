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

package org.apache.cassandra.index.sai.cql;

import java.util.Set;

import org.junit.After;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The SAI version written in storage_compatibility_mode DSE_6_8 and DSE_6_9 is the one that DSE release reads.
 */
public class DseModeVersionTest extends SAITester
{
    private StorageCompatibilityMode modeBefore;

    @Before
    public void saveMode()
    {
        modeBefore = DatabaseDescriptor.getStorageCompatibilityMode();
        Assume.assumeFalse(SAI_CURRENT_VERSION.isPresent());
        SAIUtil.resetCurrentVersion();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(modeBefore);
    }

    @Test
    public void testVersionPerMode()
    {
        for (StorageCompatibilityMode mode : StorageCompatibilityMode.values())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            Version expected = mode == StorageCompatibilityMode.DSE_6_8 ? Version.AA
                               : mode == StorageCompatibilityMode.DSE_6_9 ? Version.CA
                               : mode.isBefore(5) ? Version.EC
                               : Version.Selector.DEFAULT_VERSION;
            assertThat(Version.current(KEYSPACE)).as(mode.name()).isEqualTo(expected);
        }
    }

    @Test
    public void testBuildAndFlushDse68()
    {
        testBuildAndFlush(StorageCompatibilityMode.DSE_6_8, Version.AA);
    }

    @Test
    public void testBuildAndFlushDse69()
    {
        testBuildAndFlush(StorageCompatibilityMode.DSE_6_9, Version.CA);
    }

    private void testBuildAndFlush(StorageCompatibilityMode mode, Version expected)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        flush();

        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(2);
        assertThat(getSSTableIndexVersions(KEYSPACE, currentTable())).isEqualTo(Set.of(expected));
        assertRowCount(execute("SELECT * FROM %s WHERE v >= 0"), 2);
    }
}
