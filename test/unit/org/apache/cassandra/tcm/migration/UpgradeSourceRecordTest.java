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
package org.apache.cassandra.tcm.migration;

import java.util.Collections;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.log.SystemKeyspaceStorage;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DSE_MODES_ENABLED;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class UpgradeSourceRecordTest
{
    private static final SystemKeyspaceStorage storage = new SystemKeyspaceStorage(() -> MetadataSnapshots.NO_OP);
    public static volatile boolean failFlushes;
    private static long sizeAtSync;

    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.prepareServerNoRegister();
    }

    @After
    public void cleanUp()
    {
        file().tryDelete();
        temporaryFile().tryDelete();
        UpgradeSourceRecord.resetForTesting();
        storage.truncate();
        Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.SNAPSHOT_TABLE_NAME).truncateBlockingWithoutSnapshot();
    }

    @Test
    public void testRecord()
    {
        assertNull(UpgradeSourceRecord.read());
        assertNull(UpgradeSourceRecord.atStartup());

        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_1);
        assertEquals(StorageCompatibilityMode.HCD_1, UpgradeSourceRecord.read());
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_2);
        assertEquals(StorageCompatibilityMode.HCD_2, UpgradeSourceRecord.read());
        assertFalse(temporaryFile().exists());

        // the record read before the local keyspaces are built stays for the run
        assertNull(UpgradeSourceRecord.atStartup());
        UpgradeSourceRecord.resetForTesting();
        assertEquals(StorageCompatibilityMode.HCD_2, UpgradeSourceRecord.atStartup());
        file().delete();
        assertEquals(StorageCompatibilityMode.HCD_2, UpgradeSourceRecord.atStartup());

        try (WithProperties properties = new WithProperties().clear(TEST_DSE_MODES_ENABLED))
        {
            for (StorageCompatibilityMode target : new StorageCompatibilityMode[]{ StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE,
                                                                                    StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_5_1 })
                assertThatThrownBy(() -> UpgradeSourceRecord.record(target)).isInstanceOf(IllegalArgumentException.class);
        }
        assertNull(UpgradeSourceRecord.read());
    }

    @Test
    public void testExpirationLimitInUpgrading()
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        try
        {
            // An initialized service with no remaining upgrade source record.
            assertNull(UpgradeSourceRecord.atStartup());
            assertEquals(CellData.MAX_DELETION_TIME, CellData.getVersionedMaxDeletiontionTime());
            for (StorageCompatibilityMode source : new StorageCompatibilityMode[]{ StorageCompatibilityMode.CASSANDRA_4, StorageCompatibilityMode.HCD_1,
                                                                                   StorageCompatibilityMode.CASSANDRA_5, StorageCompatibilityMode.HCD_2 })
            {
                UpgradeSourceRecord.record(source);
                UpgradeSourceRecord.resetForTesting();
                assertEquals(source.toString(),
                             source.isBefore(5) ? CellData.MAX_DELETION_TIME_2038_LEGACY_CAP : CellData.MAX_DELETION_TIME,
                             CellData.getVersionedMaxDeletiontionTime());
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testUnfinishedOrInvalidRecord()
    {
        // a write that stopped before the rename
        FileUtils.write(temporaryFile(), Collections.singletonList(StorageCompatibilityMode.HCD_1.name()));
        assertNull(UpgradeSourceRecord.read());
        UpgradeSourceRecord.record(StorageCompatibilityMode.CASSANDRA_4);
        assertEquals(StorageCompatibilityMode.CASSANDRA_4, UpgradeSourceRecord.read());

        try (WithProperties properties = new WithProperties().clear(TEST_DSE_MODES_ENABLED))
        {
            for (String value : new String[]{ "NONE", "HCD_3", "DSE_6_8", "DSE_6_9", "DSE_5_1" })
            {
                FileUtils.write(file(), Collections.singletonList(value));
                assertThatThrownBy(UpgradeSourceRecord::read).isInstanceOf(ConfigurationException.class)
                                                             .hasMessageContaining("holds '" + value + "', not a storage_compatibility_mode a node upgrades from");
            }
        }
    }

    @Test
    @BMRule(name = "record the size of the temporary file when it is synced",
            targetClass = "org.apache.cassandra.io.util.FileOutputStreamPlus",
            targetMethod = "sync",
            targetLocation = "AT ENTRY",
            condition = "callerEquals(\"UpgradeSourceRecord.record\", true)",
            action = "org.apache.cassandra.tcm.migration.UpgradeSourceRecordTest.sizeAtSync($0.getChannel().size())")
    public void testRecordSyncedWithItsContent()
    {
        sizeAtSync = -1;
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_1);
        assertEquals(StorageCompatibilityMode.HCD_1.name().length(), sizeAtSync);
    }

    public static void sizeAtSync(long size)
    {
        sizeAtSync = size;
    }

    @Test
    public void testRemovedAfterInitialization()
    {
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_2);
        UpgradeSourceRecord.removeAfterInitialization();
        assertFalse(file().exists());
        UpgradeSourceRecord.removeAfterInitialization();
    }

    @Test
    @BMRule(name = "fail the flushes of the local metadata log",
            targetClass = "org.apache.cassandra.db.memtable.Flushing$FlushRunnable",
            targetMethod = "writeSortedContents",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.tcm.migration.UpgradeSourceRecordTest.failFlushes && $0.toFlush.metadata().name.equals(\"local_metadata_log\")",
            action = "throw new java.lang.RuntimeException(\"injected flush failure\")")
    public void testKeptWhenFlushFails() throws Exception
    {
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_2);
        // an entry for the flush to write
        executeInternal(String.format("INSERT INTO %s.%s (epoch, entry_id, transformation, kind) VALUES (3, 3, ?, ?)",
                                      SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspaceStorage.NAME),
                        Transformation.Kind.PRE_INITIALIZE_CMS.toVersionedBytes(PreInitialize.blank()), Transformation.Kind.PRE_INITIALIZE_CMS.id);
        failFlushes = true;
        try
        {
            UpgradeSourceRecord.removeAfterInitialization();
        }
        finally
        {
            failFlushes = false;
        }
        assertTrue(file().exists());
    }

    private static File file()
    {
        return new File(DatabaseDescriptor.getMetadataDirectory(), UpgradeSourceRecord.FILE);
    }

    private static File temporaryFile()
    {
        return new File(DatabaseDescriptor.getMetadataDirectory(), UpgradeSourceRecord.FILE + ".tmp");
    }
}
