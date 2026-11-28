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

import java.nio.ByteBuffer;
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
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.log.Entry;
import org.apache.cassandra.tcm.log.SystemKeyspaceStorage;
import org.apache.cassandra.tcm.transformations.cms.Initialize;
import org.apache.cassandra.tcm.transformations.cms.PreInitialize;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class UpgradeSourceRecordTest
{
    private static final Epoch INITIALIZE_EPOCH = Epoch.FIRST.nextEpoch();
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

        for (StorageCompatibilityMode target : new StorageCompatibilityMode[]{ StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE })
            assertThatThrownBy(() -> UpgradeSourceRecord.record(target)).isInstanceOf(IllegalArgumentException.class);
        assertNull(UpgradeSourceRecord.read());
    }

    @Test
    public void testUnfinishedOrInvalidRecord()
    {
        // a write that stopped before the rename
        FileUtils.write(temporaryFile(), Collections.singletonList(StorageCompatibilityMode.HCD_1.name()));
        assertNull(UpgradeSourceRecord.read());
        UpgradeSourceRecord.record(StorageCompatibilityMode.CASSANDRA_4);
        assertEquals(StorageCompatibilityMode.CASSANDRA_4, UpgradeSourceRecord.read());

        for (String value : new String[]{ "NONE", "HCD_3" })
        {
            FileUtils.write(file(), Collections.singletonList(value));
            assertThatThrownBy(UpgradeSourceRecord::read).isInstanceOf(ConfigurationException.class)
                                                         .hasMessageContaining("holds '" + value + "', not a storage_compatibility_mode a node upgrades from");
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
    public void testRemovedWithInitialization()
    {
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_2);
        appendPreInitialize();
        assertFalse(UpgradeSourceRecord.removeAfterInitialization());
        assertFalse(UpgradeSourceRecord.removeIfInitializationInSSTables());
        appendInitialize();
        assertTrue(UpgradeSourceRecord.removeIfInitializationInSSTables());
        assertFalse(file().exists());
        assertTrue(UpgradeSourceRecord.removeAfterInitialization());
    }

    @Test
    public void testKeptWithoutFirstEpoch()
    {
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_2);
        appendInitialize();
        assertFalse(UpgradeSourceRecord.removeAfterInitialization());
        assertTrue(file().exists());
    }

    @Test
    public void testRemovedWithSnapshot() throws Exception
    {
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_1);
        SystemKeyspace.storeSnapshot(Epoch.create(3), MetadataSnapshots.toBytes(ClusterMetadata.current().forceEpoch(Epoch.create(5))));
        assertFalse(UpgradeSourceRecord.removeAfterInitialization());
        SystemKeyspace.storeSnapshot(Epoch.create(4), MetadataSnapshots.toBytes(ClusterMetadata.current().forceEpoch(Epoch.create(4))));
        assertTrue(UpgradeSourceRecord.removeAfterInitialization());
        assertFalse(file().exists());
    }

    @Test
    public void testUnreadableLatestSnapshot() throws Exception
    {
        // replay reads the log from its start, without the older snapshot
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_1);
        SystemKeyspace.storeSnapshot(Epoch.create(3), MetadataSnapshots.toBytes(ClusterMetadata.current().forceEpoch(Epoch.create(3))));
        SystemKeyspace.storeSnapshot(Epoch.create(4), ByteBuffer.wrap(new byte[]{ 1, 2, 3 }));
        assertFalse(UpgradeSourceRecord.removeAfterInitialization());
        appendPreInitialize();
        appendInitialize();
        assertTrue(UpgradeSourceRecord.removeAfterInitialization());
    }

    @Test
    public void testKeptWithUnsupportedLatestSnapshot()
    {
        // replay fails on a snapshot of a metadata version it doesn't know
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_1);
        appendPreInitialize();
        appendInitialize();
        SystemKeyspace.storeSnapshot(Epoch.create(3), ByteBuffer.wrap(new byte[]{ 127 }));
        assertFalse(UpgradeSourceRecord.removeAfterInitialization());
        assertTrue(file().exists());
    }

    @Test
    public void testKeptWithUnreadableEntries() throws Exception
    {
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_2);
        insertEntry(Epoch.FIRST, Transformation.Kind.PRE_INITIALIZE_CMS, ByteBuffer.allocate(1));
        insertEntry(INITIALIZE_EPOCH, Transformation.Kind.INITIALIZE_CMS, ByteBuffer.allocate(1));
        assertFalse(UpgradeSourceRecord.removeAfterInitialization());

        // without an entry id
        storage.truncate();
        String insert = String.format("INSERT INTO %s.%s (epoch, transformation, kind) VALUES (?, ?, ?)",
                                      SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspaceStorage.NAME);
        executeInternal(insert, Epoch.FIRST.getEpoch(), Transformation.Kind.PRE_INITIALIZE_CMS.toVersionedBytes(PreInitialize.blank()), Transformation.Kind.PRE_INITIALIZE_CMS.id);
        appendInitialize();
        assertFalse(UpgradeSourceRecord.removeAfterInitialization());
        assertTrue(file().exists());
    }

    @Test
    public void testFlushedBeforeRemoving() throws Exception
    {
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_2);
        insertEntry(Epoch.FIRST, Transformation.Kind.PRE_INITIALIZE_CMS, Transformation.Kind.PRE_INITIALIZE_CMS.toVersionedBytes(PreInitialize.blank()));
        insertEntry(INITIALIZE_EPOCH, Transformation.Kind.INITIALIZE_CMS, Transformation.Kind.INITIALIZE_CMS.toVersionedBytes(new Initialize(ClusterMetadata.current())));
        assertFalse(UpgradeSourceRecord.removeIfInitializationInSSTables());
        assertTrue(UpgradeSourceRecord.removeAfterInitialization());
        assertFalse(file().exists());
    }

    @Test
    @BMRule(name = "fail the flushes of the local metadata log",
            targetClass = "org.apache.cassandra.db.memtable.Flushing$FlushRunnable",
            targetMethod = "writeSortedContents",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.tcm.migration.UpgradeSourceRecordTest.failFlushes && $0.toFlush.metadata().name.equals(\"local_metadata_log\")",
            action = "throw new java.lang.RuntimeException(\"injected flush failure\")")
    public void testRemovedWhenFlushFails() throws Exception
    {
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_2);
        appendPreInitialize();
        appendInitialize();
        // an entry for the flush to write
        insertEntry(Epoch.create(3), Transformation.Kind.PRE_INITIALIZE_CMS, Transformation.Kind.PRE_INITIALIZE_CMS.toVersionedBytes(PreInitialize.blank()));
        failFlushes = true;
        try
        {
            assertTrue(UpgradeSourceRecord.removeAfterInitialization());
        }
        finally
        {
            failFlushes = false;
        }
    }

    @Test
    @BMRule(name = "fail the first flush of the local metadata log",
            targetClass = "org.apache.cassandra.db.memtable.Flushing$FlushRunnable",
            targetMethod = "writeSortedContents",
            targetLocation = "AT ENTRY",
            condition = "$0.toFlush.metadata().name.equals(\"local_metadata_log\") && flag(\"failed\")",
            action = "throw new java.lang.RuntimeException(\"injected flush failure\")")
    public void testKeptWhenFirstEpochNotFlushed()
    {
        // the epoch-1 flush fails after the memtable switch, and epoch 2 is flushed
        UpgradeSourceRecord.record(StorageCompatibilityMode.HCD_2);
        appendPreInitialize();
        appendInitialize();
        String select = String.format("SELECT epoch FROM %s.%s WHERE epoch = ?", SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspaceStorage.NAME);
        assertFalse(executeInternal(select, Epoch.FIRST.getEpoch()).isEmpty());

        assertFalse(UpgradeSourceRecord.removeAfterInitialization());
        assertFalse(UpgradeSourceRecord.removeIfInitializationInSSTables());
        assertTrue(file().exists());
    }

    private static void insertEntry(Epoch epoch, Transformation.Kind kind, ByteBuffer transformation)
    {
        String insert = String.format("INSERT INTO %s.%s (epoch, entry_id, transformation, kind) VALUES (?, ?, ?, ?)",
                                      SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspaceStorage.NAME);
        executeInternal(insert, epoch.getEpoch(), epoch.getEpoch(), transformation, kind.id);
    }

    private static void appendPreInitialize()
    {
        storage.append(new Entry(new Entry.Id(1), Epoch.FIRST, PreInitialize.blank()));
    }

    private static void appendInitialize()
    {
        storage.append(new Entry(new Entry.Id(2), INITIALIZE_EPOCH, new Initialize(ClusterMetadata.current())));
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
