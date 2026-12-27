/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.index;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.lang.reflect.Method;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import javax.annotation.Nullable;

import com.google.common.base.Throwables;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.restrictions.IndexRestrictions;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.internal.CustomCassandraIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.notifications.SSTableListChangedNotification;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.serializers.SerializationUtils;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.ClassLoadingTestNonAssignable;
import org.apache.cassandra.utils.ClassLoadingTestSupport;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMKiller;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.KillerForTests;
import org.apache.cassandra.utils.concurrent.Refs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class SecondaryIndexManagerTest extends CQLTester
{
    private static boolean backups;

    @BeforeClass
    public static void beforeClass()
    {
        backups = DatabaseDescriptor.isIncrementalBackupsEnabled();
        DatabaseDescriptor.setIncrementalBackupsEnabled(false);
    }

    @AfterClass
    public static void afterClass()
    {
        DatabaseDescriptor.setIncrementalBackupsEnabled(backups);
    }

    @After
    public void after()
    {
        TestingIndex.clear();
        BlockingBuildIndex.clear();
        FailingSecondBuilderIndex.clear();
        ThrowingWhenBuiltIndex.shouldThrow = false;
        UncreatableIndex.failure = null;
        UncreatableIndex.initializationFailure = null;
        ClientWarn.instance.resetWarnings();
    }

    @Test
    public void rejectsNonIndexClassWithoutInitializing()
    {
        ClassLoadingTestSupport.assertNotInitialized(ClassLoadingTestNonAssignable.class);
        assertThatThrownBy(() -> SecondaryIndexManager.loadIndexClass(ClassLoadingTestNonAssignable.class.getName()))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("must extend or implement " + Index.class.getName());

        assertFalse(ClassLoadingTestSupport.wasInitialized(ClassLoadingTestNonAssignable.class));
    }

    @Test
    public void creatingIndexMarksTheIndexAsBuilt()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);
    }

    /**
     * A build, write, flush or read that got an index group before its index was dropped can still use the group.
     */
    @Test
    public void singletonIndexGroupRemainsUsableAfterIndexIsDropped() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String indexName = createIndex("CREATE INDEX ON %s(v) USING 'legacy_local_table'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Index.Group group = cfs.indexManager.getIndexGroup(cfs.indexManager.getIndexByName(indexName));

        dropIndex("DROP INDEX %s." + indexName);
        assertTrue(cfs.indexManager.listIndexGroups().isEmpty());

        DecoratedKey key = cfs.decorateKey(ByteBufferUtil.bytes(0));
        try (WriteContext ctx = cfs.keyspace.getWriteHandler().createContextForIndexing())
        {
            assertNotNull(group.indexerFor(i -> true, key, cfs.metadata().regularAndStaticColumns(),
                                           FBUtilities.nowInSeconds(), ctx, IndexTransaction.Type.UPDATE, null));
        }
        assertNotNull(group.queryPlanFor(Util.cmd(cfs).filterOn("v", Operator.EQ, 0).build().rowFilter()));
        group.getFlushObserver(cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables()),
                               null, cfs.metadata(), 0);
    }

    @Test
    public void testIndexStatusPropagation()
    {
        assertFalse(Gossiper.instance.isEnabled());

        // create index with Gossiper not enabled: no index status propagation threads
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        createIndex("CREATE INDEX ON %s(b)");

        assertTrue(Thread.getAllStackTraces().keySet()
                         .stream()
                         .filter(t -> t.getName().contains("StatusPropagationExecutor"))
                         .findFirst().isEmpty());

        Gossiper.instance.start(0);
        try
        {
            // create index again with Gossiper started to submit index status propagation task
            createIndex("CREATE INDEX ON %s(c)");

            Thread statusPropagationThread = Thread.getAllStackTraces().keySet()
                                                   .stream()
                                                   .filter(t -> t.getName().contains("StatusPropagationExecutor"))
                                                   .findFirst().get();
            assertTrue(statusPropagationThread.isDaemon());
        }
        finally
        {
            Gossiper.instance.stop();
        }
    }

    @Test
    public void rebuilOrRecoveringIndexMarksTheIndexAsBuilt() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);
        
        assertTrue(tryRebuild(indexName, false));
        assertMarkedAsBuilt(indexName);
    }

    @Test
    public void recreatingIndexMarksTheIndexAsBuilt()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);

        // drop the index and verify that it has been removed from the built indexes table
        dropIndex("DROP INDEX %s." + indexName);
        assertNotMarkedAsBuilt(indexName);

        // create the index again and verify that it's added to the built indexes table
        createIndex(String.format("CREATE INDEX %s ON %%s(c)", indexName));
        assertMarkedAsBuilt(indexName);
    }

    @Test
    public void redefiningIndexInOneSchemaChangeReplacesIt() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, t text)");
        execute("INSERT INTO %s (k, t) VALUES (0, 'Quick')");
        flush();
        createIndex("CREATE CUSTOM INDEX t_idx ON %s (t) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        waitForTableIndexesQueryable();
        assertRows(execute("SELECT k FROM %s WHERE t = 'quick'"), row(0));

        // the index dropped and created again with other options, applied as one schema change
        TableMetadata table = currentTableMetadata();
        IndexMetadata old = table.indexes.get("t_idx").get();
        Map<String, String> options = new HashMap<>(old.options);
        options.put("case_sensitive", "true");
        IndexMetadata redefined = IndexMetadata.fromSchemaMetadata("t_idx", old.kind, options);
        SchemaTestUtil.announceTableUpdate(table.unbuild().indexes(table.indexes.replace(redefined)).build());
        waitForTableIndexesQueryable();

        assertEquals(redefined, getCurrentColumnFamilyStore().indexManager.getIndexByName("t_idx").getIndexMetadata());
        assertEmpty(execute("SELECT k FROM %s WHERE t = 'quick'"));
        assertRows(execute("SELECT k FROM %s WHERE t = 'Quick'"), row(0));
    }

    @Test
    public void addingSSTablesMarksTheIndexAsBuilt()
    {
        Util.assumeLegacySecondaryIndex();
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.markAllIndexesRemoved();
        assertNotMarkedAsBuilt(indexName);

        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null), cfs.getTracker());
            assertMarkedAsBuilt(indexName);
        }
    }

    @Test
    public void testIndexRebuildWhenAddingSStableViaRemoteReload()
    {
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");

        assertMarkedAsBuilt(indexName);

        execute("Insert into %s(a,b,c) VALUES(1,1,1)");
        assertRows(execute("SELECT * FROM %s WHERE c=1"), row(1, 1, 1));
        flush(KEYSPACE);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Collection<SSTableReader> sstables = cfs.getLiveSSTables();

        // unlink sstable and index context: expect no rows to be read by base and index
        cfs.clearUnsafe();
        IndexMetadata indexMetadata = cfs.metadata().indexes.iterator().next();
        ((StorageAttachedIndex) cfs.getIndexManager().getIndex(indexMetadata)).getIndexContext().prepareSSTablesForRebuild(sstables);
        assertEmpty(execute("SELECT * FROM %s WHERE a=1"));
        assertEmpty(execute("SELECT * FROM %s WHERE c=1"));

        // TODO why? This change reverts back to behavior from before https://github.com/datastax/cassandra/pull/1491,
        // but it seems invalid.
        // track sstable again: expect no rows to be read by index
        cfs.getTracker().addInitialSSTables(sstables);
        assertRows(execute("SELECT * FROM %s WHERE a=1"), row(1, 1, 1));
        assertEmpty(execute("SELECT * FROM %s WHERE c=1"));

        // remote reload should trigger index rebuild
        cfs.getTracker().notifySSTablesChanged(Collections.emptySet(), sstables, OperationType.REMOTE_RELOAD, Optional.empty(), null);
        waitForIndexBuilds(KEYSPACE, indexName); // this is needed because index build on remote reload is async
        assertRows(execute("SELECT * FROM %s WHERE a=1"), row(1, 1, 1));
        assertRows(execute("SELECT * FROM %s WHERE c=1"), row(1, 1, 1));
    }

    @Test
    public void testPartialIndexRebuild()
    {
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE CUSTOM INDEX ON %s(c) USING 'StorageAttachedIndex'");

        assertMarkedAsBuilt(indexName);

        execute("Insert into %s(a,b,c) VALUES(1,1,1)");
        assertRows(execute("SELECT * FROM %s WHERE c=1"), row(1, 1, 1));
        flush(KEYSPACE);

        execute("Insert into %s(a,b,c) VALUES(2,2,2)");
        flush(KEYSPACE);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        var sstables = cfs.getLiveSSTables().iterator();
        SSTableReader sstableToRebuild = sstables.next();
        assertTrue("Test needs two sstables to be valid", sstables.hasNext());

        // This test only partially covers building an index. The bug it covers was only reproducible when sstables
        // are not locally present due to logic in the StorageAttachedIndexGroup::prepareSSTablesToBuild method.
        // In order to simplify things, we just assert that the indexes still present in the view are not released.
        var indexMetadata = cfs.metadata().indexes.iterator().next();
        var indexContext = ((StorageAttachedIndex) cfs.getIndexManager().getIndex(indexMetadata)).getIndexContext();
        indexContext.prepareSSTablesForRebuild(Set.of(sstableToRebuild));

        // The indexes in the view must not be released
        for (var index : indexContext.getView().getIndexes())
            assertFalse(index.isReleased());
    }

    @Test
    public void remoteReloadOnSSTableAddMarksTheIndexAsBuilt()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c) USING 'legacy_local_table'");

        waitForAssert(() -> assertMarkedAsBuilt(indexName));

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.markAllIndexesRemoved();
        assertNotMarkedAsBuilt(indexName);

        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null, OperationType.REMOTE_RELOAD, Optional.empty()), cfs.getTracker());
            waitForIndexBuilds(KEYSPACE, indexName); // this is needed because index build on remote reload is async
            assertMarkedAsBuilt(indexName);
        }
    }

    @Test
    public void flushedSSTableDoesntBuildIndex()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);

        // Mark index removed to later chack the sstable added notification for a flushed sstable
        // doesn't build the index:
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.markAllIndexesRemoved();
        assertNotMarkedAsBuilt(indexName);

        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, Mockito.mock(Memtable.class), OperationType.FLUSH, Optional.empty()), cfs.getTracker());
            waitForIndexBuilds(KEYSPACE, indexName); // this is needed because index build on remote reload is async
            assertNotMarkedAsBuilt(indexName);
        }
    }

    @Test
    public void remoteReloadOnSSTableListChangeMarksTheIndexAsBuilt()
    {
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.markAllIndexesRemoved();
        assertNotMarkedAsBuilt(indexName);

        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableListChangedNotification(sstables, null, OperationType.REMOTE_RELOAD, Optional.empty()), cfs.getTracker());
            waitForIndexBuilds(KEYSPACE, indexName); // this is needed because index build on remote reload is async
            assertMarkedAsBuilt(indexName);
        }
    }

    @Test
    public void cannotRebuildRecoverWhileInitializationIsInProgress() throws Throwable
    {
        // create an index which blocks on creation
        TestingIndex.blockCreate();
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));

        // try to rebuild/recover the index before the index creation task has finished
        assertFalse(tryRebuild(defaultIndexName, false));
        assertFalse(tryRebuild(readOnlyIndexName, false));
        assertFalse(tryRebuild(writeOnlyIndexName, false));
        assertNotMarkedAsBuilt(defaultIndexName);
        assertNotMarkedAsBuilt(readOnlyIndexName);
        assertNotMarkedAsBuilt(writeOnlyIndexName);

        // check that the index is marked as built when the creation finishes
        TestingIndex.unblockCreate();
        waitForIndexQueryable(defaultIndexName);
        waitForIndexQueryable(readOnlyIndexName);
        waitForIndexQueryable(writeOnlyIndexName);
        assertMarkedAsBuilt(defaultIndexName);
        assertMarkedAsBuilt(readOnlyIndexName);
        assertMarkedAsBuilt(writeOnlyIndexName);

        // now verify you can rebuild/recover
        assertTrue(tryRebuild(defaultIndexName, false));
        assertTrue(tryRebuild(readOnlyIndexName, false));
        assertTrue(tryRebuild(readOnlyIndexName, false));
        assertMarkedAsBuilt(defaultIndexName);
        assertMarkedAsBuilt(readOnlyIndexName);
        assertMarkedAsBuilt(writeOnlyIndexName);
    }

    @Test
    public void cannotRebuildOrRecoverWhileAnotherRebuildIsInProgress() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));
        final AtomicBoolean error = new AtomicBoolean();

        // verify it's built after initialization:
        assertMarkedAsBuilt(defaultIndexName);
        assertMarkedAsBuilt(readOnlyIndexName);
        assertMarkedAsBuilt(writeOnlyIndexName);

        // rebuild the index in another thread, but make it block:
        TestingIndex.blockBuild();
        Thread asyncBuild = new Thread(() -> {
            try
            {
                tryRebuild(defaultIndexName, false);
            }
            catch (Throwable ex)
            {
                error.set(true);
            }
        });
        asyncBuild.start();

        // wait for the rebuild to block, so that we can proceed unblocking all further operations:
        TestingIndex.waitBlockedOnBuild();

        // do not block further builds:
        TestingIndex.shouldBlockBuild = false;

        // verify rebuilding the index before the previous index build task has finished fails
        assertFalse(tryRebuild(defaultIndexName, false));
        assertNotMarkedAsBuilt(defaultIndexName);

        // check that the index is marked as built when the build finishes
        TestingIndex.unblockBuild();
        asyncBuild.join();
        assertMarkedAsBuilt(defaultIndexName);
        assertMarkedAsBuilt(readOnlyIndexName);
        assertMarkedAsBuilt(writeOnlyIndexName);

        // now verify you can rebuild
        assertTrue(tryRebuild(defaultIndexName, false));
        assertTrue(tryRebuild(readOnlyIndexName, false));
        assertTrue(tryRebuild(writeOnlyIndexName, false));
        assertMarkedAsBuilt(defaultIndexName);
        assertMarkedAsBuilt(readOnlyIndexName);
        assertMarkedAsBuilt(writeOnlyIndexName);
    }

    @Test
    public void cannotRebuildWhileAnSSTableBuildIsInProgress() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        final AtomicBoolean error = new AtomicBoolean();

        // verify it's built after initialization:
        assertMarkedAsBuilt(indexName);

        // add sstables in another thread, but make it block:
        TestingIndex.blockBuild();
        Thread asyncBuild = new Thread(() -> {
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
            {
                cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null), cfs.getTracker());
            }
            catch (Throwable ex)
            {
                error.set(true);
            }
        });
        asyncBuild.start();

        // wait for the build to block, so that we can proceed unblocking all further operations:
        TestingIndex.waitBlockedOnBuild();

        // do not block further builds:
        TestingIndex.shouldBlockBuild = false;

        // verify rebuilding the index before the previous index build task has finished fails
        assertFalse(tryRebuild(indexName, false));
        assertNotMarkedAsBuilt(indexName);

        // check that the index is marked as built when the build finishes
        TestingIndex.unblockBuild();
        asyncBuild.join();
        assertMarkedAsBuilt(indexName);

        // now verify you can rebuild
        assertTrue(tryRebuild(indexName, false));
        assertMarkedAsBuilt(indexName);
    }

    @Test
    public void addingSSTableWhileRebuildIsInProgress() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        final AtomicBoolean error = new AtomicBoolean();

        // verify it's built after initialization:
        assertMarkedAsBuilt(indexName);

        // rebuild the index in another thread, but make it block:
        TestingIndex.blockBuild();
        Thread asyncBuild = new Thread(() -> {
            try
            {
                tryRebuild(indexName, false);
            }
            catch (Throwable ex)
            {
                error.set(true);
            }
        });
        asyncBuild.start();

        // wait for the rebuild to block, so that we can proceed unblocking all further operations:
        TestingIndex.waitBlockedOnBuild();

        // do not block further builds:
        TestingIndex.shouldBlockBuild = false;

        // try adding sstables and verify they are built but the index is not marked as built because of the pending build:
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null), cfs.getTracker());
            assertNotMarkedAsBuilt(indexName);
        }

        // unblock the pending build:
        TestingIndex.unblockBuild();
        asyncBuild.join();

        // verify the index is now built:
        assertMarkedAsBuilt(indexName);
        assertFalse(error.get());
    }

    @Test
    public void addingSSTableWithBuildFailureWhileRebuildIsInProgress() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        final AtomicBoolean error = new AtomicBoolean();

        // verify it's built:
        assertMarkedAsBuilt(indexName);

        // rebuild the index in another thread, but make it block:
        TestingIndex.blockBuild();
        Thread asyncBuild = new Thread(() -> {
            try
            {
                tryRebuild(indexName, false);
            }
            catch (Throwable ex)
            {
                error.set(true);
            }
        });
        asyncBuild.start();

        // wait for the rebuild to block, so that we can proceed unblocking all further operations:
        TestingIndex.waitBlockedOnBuild();

        // do not block further builds:
        TestingIndex.shouldBlockBuild = false;

        // try adding sstables but make the build fail:
        TestingIndex.shouldFailBuild = true;
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null), cfs.getTracker());
            fail("Should have failed!");
        }
        catch (Throwable ex)
        {
            assertTrue(ex.getMessage().contains("configured to fail"));
        }

        // disable failures:
        TestingIndex.shouldFailBuild = false;

        // unblock the pending build:
        TestingIndex.unblockBuild();
        asyncBuild.join();

        // verify the index is *not* built due to the failing sstable build:
        assertNotMarkedAsBuilt(indexName);
        assertFalse(error.get());
    }

    @Test
    public void addingSSTablesWithFlushFailure()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        waitForIndexBuilds(indexName);
        assertMarkedAsBuilt(indexName);

        // Build the index successfully but fail its flush, and verify it is not marked as built
        TestingIndex.shouldFailFlush = true;
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try (Refs<SSTableReader> sstables = Refs.ref(cfs.getSSTables(SSTableSet.CANONICAL)))
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(sstables, null), cfs.getTracker());
            fail("Should have failed!");
        }
        catch (Throwable ex)
        {
            assertTrue(ex.getMessage().contains("configured to fail"));
        }
        assertNotMarkedAsBuilt(indexName);

        // A full rebuild marks it as built again
        TestingIndex.shouldFailFlush = false;
        cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(indexName));
        assertMarkedAsBuilt(indexName);
    }

    @Test
    public void rebuildWithFailure()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));

        // Rebuild the index with failure and verify it is not marked as built
        TestingIndex.shouldFailBuild = true;
        try
        {
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(indexName));
            fail("Should have failed!");
        }
        catch (Throwable ex)
        {
            assertTrue(ex.getMessage().contains("configured to fail"));
        }
        assertNotMarkedAsBuilt(indexName);
    }

    /**
     * A write that an index fails after the memtable applied it stays in the memtable without the index; a rebuild
     * flushes the memtable first, so that it indexes the row from the sstable.
     */
    @Test
    public void rebuildIndexesRowsMissedInTheMemtable()
    {
        String[][] cases = { { "skiplist", "finish" }, { "trie", "finish" }, { "trie", "insertRow" } };
        for (String[] c : cases)
        {
            String memtable = c[0];
            String context = memtable + ", failing in " + c[1];
            createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b)) WITH memtable = '" + memtable + "'");
            String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", FailingIndex.class.getName()));
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            FailingIndex index = (FailingIndex) cfs.indexManager.getIndexByName(indexName);

            FailingIndex.failingMethod = c[1];
            try
            {
                execute("INSERT INTO %s (a, b, c) VALUES (0, 0, 0)");
                fail(context + ": expected the index failure");
            }
            catch (RuntimeException e)
            {
                assertTrue(context + ": " + e, Throwables.getStackTraceAsString(e).contains(FailingIndex.FAILURE));
            }
            finally
            {
                FailingIndex.failingMethod = null;
            }
            // the write is applied, and the index missed it
            assertRows(execute("SELECT a, b, c FROM %s"), row(0, 0, 0));
            assertEquals(context, 0, index.rowsInserted.size());
            assertEquals(context, 0, cfs.getLiveSSTables().size());

            cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(indexName));
            assertEquals(context, 1, cfs.getLiveSSTables().size());
            assertEquals(context, 1, index.rowsInserted.size());
        }
    }

    @Test
    public void rebuildWithFailureOfOneIndexWaitsForTheOthers() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String failingIndex = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String blockedIndex = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", BlockingBuildIndex.class.getName()));
        execute("INSERT INTO %s (a, b, c) VALUES (1, 1, 1)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        // the two indexes are built by different building supports: one fails while the other is blocked
        TestingIndex.shouldFailBuild = true;
        BlockingBuildIndex.blockBuild();
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread rebuild = rebuildInBackground(cfs, error, failingIndex, blockedIndex);
        BlockingBuildIndex.waitBlockedOnBuild();
        waitForAssert(() -> assertFalse(cfs.indexManager.isIndexBuilding(failingIndex)));
        assertStillRunning("the rebuild must wait for the blocked index", rebuild);

        BlockingBuildIndex.unblockBuild();
        assertEnds(rebuild);
        assertTrue(error.get().getMessage().contains("configured to fail"));
        assertNotMarkedAsBuilt(failingIndex);
        assertMarkedAsBuilt(blockedIndex);
        assertTrue(isQueryable(blockedIndex));
        assertFalse(cfs.indexManager.isIndexBuilding(blockedIndex));
    }

    @Test
    public void rebuildWithFailureOfOneBuilderWaitsForTheOthers() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", FailingSecondBuilderIndex.class.getName()));
        execute("INSERT INTO %s (a, b, c) VALUES (1, 1, 1)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        // the index is built by two builders: the second fails while the first is blocked
        FailingSecondBuilderIndex.failBuild();
        BlockingBuildIndex.blockBuild();
        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread rebuild = rebuildInBackground(cfs, error, indexName);
        BlockingBuildIndex.waitBlockedOnBuild();
        FailingSecondBuilderIndex.waitFailed();
        assertStillRunning("the rebuild must wait for the blocked builder", rebuild);

        BlockingBuildIndex.unblockBuild();
        assertEnds(rebuild);
        assertTrue(error.get().getMessage().contains("configured to fail"));
        assertNotMarkedAsBuilt(indexName);
        assertFalse(cfs.indexManager.isIndexBuilding(indexName));
    }

    @Test
    public void rebuildEndsWhenMarkingAnIndexBuiltFails() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String failingIndex = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String throwingIndex = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", ThrowingWhenBuiltIndex.class.getName()));
        execute("INSERT INTO %s (a, b, c) VALUES (1, 1, 1)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        // the build of one index fails, and marking the other one built throws
        TestingIndex.shouldFailBuild = true;
        ThrowingWhenBuiltIndex.shouldThrow = true;
        AtomicReference<Throwable> error = new AtomicReference<>();
        assertEnds(rebuildInBackground(cfs, error, failingIndex, throwingIndex));
        assertNotNull(error.get());
        assertNotMarkedAsBuilt(failingIndex);
        assertNotMarkedAsBuilt(throwingIndex);
        assertFalse(cfs.indexManager.isIndexBuilding(failingIndex));
        assertFalse(cfs.indexManager.isIndexBuilding(throwingIndex));
    }

    @Test
    public void rebuildEndsWhenTheBuildIsInterrupted() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        execute("INSERT INTO %s (a, b, c) VALUES (1, 1, 1)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        TestingIndex.shouldFailBuild = true;
        TestingIndex.failedBuildTrowable = new InterruptedException();
        AtomicReference<Throwable> error = new AtomicReference<>();
        assertEnds(rebuildInBackground(cfs, error, indexName));
        assertNotNull(error.get());
        assertNotMarkedAsBuilt(indexName);
        assertFalse(cfs.indexManager.isIndexBuilding(indexName));
    }

    @Test
    public void rebuildAfterFailureToCreateBuildTasks() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));

        TestingIndex.shouldFailCreateBuildTask = true;
        RuntimeException failure = assertThrows(RuntimeException.class, () -> tryRebuild(indexName, false));
        assertTrue(failure.getMessage().contains("configured to fail"));
        assertNotMarkedAsBuilt(indexName);

        // The index doesn't count as being built, so it can be rebuilt
        TestingIndex.shouldFailCreateBuildTask = false;
        assertTrue(tryRebuild(indexName, false));
        assertMarkedAsBuilt(indexName);
    }

    @Test
    public void rebuildWithFailureOfOneOfTwoIndexes() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        final String failingIndexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        final String indexName = createIndex("CREATE INDEX ON %s(b) USING 'legacy_local_table'");
        for (int i = 0; i < 1000; i++)
            execute("INSERT INTO %s (a, b, c) VALUES (?, ?, ?)", i, i, i);
        flush();

        TestingIndex.shouldFailCreateBuildTask = true;
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThrows(RuntimeException.class, () -> cfs.indexManager.rebuildIndexesBlocking(Sets.newHashSet(failingIndexName, indexName)));

        assertNotMarkedAsBuilt(failingIndexName);
        assertMarkedAsBuilt(indexName);
        assertTrue(isQueryable(indexName));
        assertTrue(tryRebuild(indexName, false));
    }

    @Test
    public void initializingIndexNotQueryableButMaybeWritable()
    {
        TestingIndex.blockCreate();
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));

        // the index shouldn't be queryable while the initialization hasn't finished
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertTrue(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));

        // the index should be queryable once the initialization has finished
        TestingIndex.unblockCreate();
        waitForIndexQueryable(defaultIndexName);
        waitForIndexQueryable(readOnlyIndexName);
        waitForIndexQueryable(writeOnlyIndexName);
        assertTrue(isQueryable(defaultIndexName));
        assertTrue(isQueryable(readOnlyIndexName));
        assertTrue(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertTrue(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));
    }

    @Test
    public void initializingIndexNotQueryableButMaybeNotWritableAfterPartialRebuild()
    {
        TestingIndex.blockCreate();
        String tableName = createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));

        // the index should never be queryable while the initialization hasn't finished
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));

        // the index should always we writable while the initialization hasn't finished
        assertTrue(isWritable(defaultIndexName));
        assertTrue(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));

        // a failing partial build doesn't set the index as queryable, but might set it as not writable
        TestingIndex.shouldFailBuild = true;
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        try
        {
            cfs.indexManager.handleNotification(new SSTableAddedNotification(cfs.getLiveSSTables(), null), this);
            fail("Should have failed!");
        }
        catch (Throwable ex)
        {
            ex.printStackTrace();
            assertTrue(ex.getMessage().contains("configured to fail"));
        }
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertFalse(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));

        // a successful partial build doesn't set the index as queryable nor writable
        TestingIndex.shouldFailBuild = false;
        cfs.indexManager.handleNotification(new SSTableAddedNotification(cfs.getLiveSSTables(), null), this);
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertFalse(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));

        // the index should be queryable once the initialization has finished
        TestingIndex.unblockCreate();
        waitForIndexQueryable(defaultIndexName);
        waitForIndexQueryable(readOnlyIndexName);
        waitForIndexQueryable(writeOnlyIndexName);
        assertTrue(isQueryable(defaultIndexName));
        assertTrue(isQueryable(readOnlyIndexName));
        assertTrue(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertTrue(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));
    }

    @Test
    public void indexWithFailedInitializationIsQueryableAndWritableAfterFullRebuild() throws Throwable
    {
        TestingIndex.shouldFailCreate = true;
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));
        waitForIndexBuilds(defaultIndexName);
        waitForIndexBuilds(readOnlyIndexName);
        waitForIndexBuilds(writeOnlyIndexName);

        tryRebuild(defaultIndexName, true);
        tryRebuild(readOnlyIndexName, true);
        tryRebuild(writeOnlyIndexName, true);
        TestingIndex.shouldFailCreate = false;

        // a successfull full rebuild should set the index as queryable/writable
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.rebuildIndexesBlocking(Sets.newHashSet(defaultIndexName, readOnlyIndexName, writeOnlyIndexName));
        assertTrue(isQueryable(defaultIndexName));
        assertTrue(isQueryable(readOnlyIndexName));
        assertTrue(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertTrue(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));
    }

    @Test
    public void indexWithFailedInitializationDoesNotChangeQueryabilityNorWritabilityAfterPartialRebuild()
    {
        TestingIndex.shouldFailCreate = true;
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String defaultIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        String readOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", ReadOnlyOnFailureIndex.class.getName()));
        String writeOnlyIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", WriteOnlyOnFailureIndex.class.getName()));
        waitForIndexBuilds(defaultIndexName);
        waitForIndexBuilds(readOnlyIndexName);
        waitForIndexBuilds(writeOnlyIndexName);
        TestingIndex.shouldFailCreate = false;

        // the index should never be queryable, but it could be writable after the failed initialization
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertFalse(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));

        // a successful partial build doesn't set the index as queryable nor writable
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.indexManager.handleNotification(new SSTableAddedNotification(cfs.getLiveSSTables(), null), this);
        waitForIndexBuilds(defaultIndexName);
        waitForIndexBuilds(readOnlyIndexName);
        waitForIndexBuilds(writeOnlyIndexName);
        assertFalse(isQueryable(defaultIndexName));
        assertFalse(isQueryable(readOnlyIndexName));
        assertFalse(isQueryable(writeOnlyIndexName));
        assertTrue(isWritable(defaultIndexName));
        assertFalse(isWritable(readOnlyIndexName));
        assertTrue(isWritable(writeOnlyIndexName));
    }

    @Test
    public void handleJVMStablityOnFailedCreate()
    {
        handleJVMStablityOnFailedCreate(new SocketException("Should not fail"), false);
        handleJVMStablityOnFailedCreate(new FileNotFoundException("Should not fail"), false);
        handleJVMStablityOnFailedCreate(new SocketException("Too many open files"), true);
        handleJVMStablityOnFailedCreate(new FileNotFoundException("Too many open files"), true);
        handleJVMStablityOnFailedCreate(new RuntimeException("Should not fail"), false);
    }

    private void handleJVMStablityOnFailedCreate(Throwable throwable, boolean shouldKillJVM)
    {
        KillerForTests killerForTests = new KillerForTests();
        JVMKiller originalKiller = JVMStabilityInspector.replaceKiller(killerForTests);

        try
        {
            TestingIndex.shouldFailCreate = true;
            TestingIndex.failedCreateThrowable = throwable;

            createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
            String indexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
            tryRebuild(indexName, true);
            fail("Should have failed!");
        }
        catch (Throwable t)
        {
            assertEquals(shouldKillJVM, killerForTests.wasKilled());
        }
        finally
        {
            JVMStabilityInspector.replaceKiller(originalKiller);
            TestingIndex.shouldFailCreate = false;
            TestingIndex.failedCreateThrowable = null;
        }
    }

    @Test
    public void handleJVMStablityOnFailedRebuild()
    {
        handleJVMStablityOnFailedRebuild(new SocketException("Should not fail"), false);
        handleJVMStablityOnFailedRebuild(new FileNotFoundException("Should not fail"), false);
        handleJVMStablityOnFailedRebuild(new SocketException("Too many open files"), true);
        handleJVMStablityOnFailedRebuild(new FileNotFoundException("Too many open files"), true);
        handleJVMStablityOnFailedRebuild(new RuntimeException("Should not fail"), false);
    }

    private void handleJVMStablityOnFailedRebuild(Throwable throwable, boolean shouldKillJVM)
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));

        KillerForTests killerForTests = new KillerForTests();
        JVMKiller originalKiller = JVMStabilityInspector.replaceKiller(killerForTests);

        try
        {
            TestingIndex.shouldFailBuild = true;
            TestingIndex.failedBuildTrowable = throwable;

            getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(indexName));
            fail("Should have failed!");
        }
        catch (Throwable t)
        {
            assertEquals(shouldKillJVM, killerForTests.wasKilled());
        }
        finally
        {
            JVMStabilityInspector.replaceKiller(originalKiller);
            TestingIndex.shouldFailBuild = false;
            TestingIndex.failedBuildTrowable = null;
        }
    }

    @Test
    public void unknownCustomIndexIgnored() throws Throwable
    {
        Boolean previous = CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.setBoolean(true);
        try
        {
            createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

            IndexMetadata indexMetadata = IndexMetadata
                    .fromSchemaMetadata("index_name",
                                        IndexMetadata.Kind.CUSTOM,
                                        Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, "org.apache.cassandra.index.sasi.SASIIndex",
                                               IndexTarget.TARGET_OPTION_NAME, "c"));

            cfs.indexManager.addIndex(indexMetadata, true);
        }
        finally
        {
            if (null != previous)
                CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.setBoolean((boolean)previous);
            else
                CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE.reset();
        }
    }

    /**
     * A build of an index is marked as building after the index is dropped: the index can be created again with the
     * same name, it is built, and the end of the build of the dropped index changes nothing for it.
     */
    @Test
    public void buildOfDroppedIndexMarkedBeforeCreateLeavesNewIndexBuilt() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        Index dropped = manager.getIndexByName(indexName);
        dropIndex("DROP INDEX %s." + indexName);
        manager.markIndexesBuilding(Collections.singleton(dropped), true, false);

        createIndex(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'", indexName, TestingIndex.class.getName()));
        assertFalse(manager.isIndexBuilding(indexName));
        assertMarkedAsBuilt(indexName);

        markIndexFailed(manager, dropped);
        assertFalse(manager.isIndexBuilding(indexName));
        assertFalse(manager.needsFullRebuild(indexName));
        assertTrue(tryRebuild(indexName, false));
        assertMarkedAsBuilt(indexName);
    }

    /**
     * Two builds of an index are marked as building, one before the index is dropped and a partial one after, and both
     * fail before the index is created again with the same name: the new index is built.
     */
    @Test
    public void buildsOfDroppedIndexMarkedAcrossDropEndBeforeCreate() throws Throwable
    {
        testBuildsOfDroppedIndexMarkedAcrossDrop(false);
    }

    /**
     * Same, with the index created again before the second build fails.
     */
    @Test
    public void buildsOfDroppedIndexMarkedAcrossDropEndAcrossCreate() throws Throwable
    {
        testBuildsOfDroppedIndexMarkedAcrossDrop(true);
    }

    private void testBuildsOfDroppedIndexMarkedAcrossDrop(boolean createBeforeSecondEnds) throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        Index dropped = manager.getIndexByName(indexName);
        manager.markIndexesBuilding(Collections.singleton(dropped), true, false);
        dropIndex("DROP INDEX %s." + indexName);
        manager.markIndexesBuilding(Collections.singleton(dropped), false, false);
        assertFalse(manager.isIndexBuilding(indexName));
        markIndexFailed(manager, dropped);
        assertFalse(manager.isIndexBuilding(indexName));

        String createQuery = String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'", indexName, TestingIndex.class.getName());
        if (createBeforeSecondEnds)
            createIndex(createQuery);
        markIndexFailed(manager, dropped);
        if (!createBeforeSecondEnds)
        {
            assertFalse(manager.isIndexBuilding(indexName));
            createIndex(createQuery);
        }
        assertFalse(manager.isIndexBuilding(indexName));
        assertFalse(manager.needsFullRebuild(indexName));
        assertMarkedAsBuilt(indexName);
        assertTrue(tryRebuild(indexName, false));
        assertMarkedAsBuilt(indexName);
    }

    /**
     * Builds of an index are marked as building, then the index is dropped and created again with an index of the same
     * name that doesn't register itself, whose build is marked as building: the ends of the builds of the dropped index
     * leave the new one building, and its own end marks it as built.
     */
    @Test
    public void buildsOfDroppedIndexEndWithoutChangingUnregisteredReplacement() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", TestingIndex.class.getName()));
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        Index dropped = manager.getIndexByName(indexName);
        manager.markIndexesBuilding(Collections.singleton(dropped), true, false);
        manager.markIndexesBuilding(Collections.singleton(dropped), false, false);
        dropIndex("DROP INDEX %s." + indexName);

        createIndexAsync(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'", indexName, UnregisteredIndex.class.getName()));
        Index replacement = UnregisteredIndex.lastInstance;
        waitForAssert(() -> assertFalse(manager.isIndexBuilding(indexName)), 60, TimeUnit.SECONDS);
        manager.markIndexesBuilding(Collections.singleton(replacement), true, false);

        manager.markIndexBuilt(dropped, true);
        assertTrue(manager.isIndexBuilding(indexName));
        markIndexFailed(manager, dropped);
        assertTrue(manager.isIndexBuilding(indexName));
        assertFalse(manager.needsFullRebuild(indexName));

        manager.markIndexBuilt(replacement, true);
        assertFalse(manager.isIndexBuilding(indexName));
        assertMarkedAsBuilt(indexName);
    }

    /**
     * An index that doesn't register itself is created while the initialization of another index holds the
     * initialization queue, and dropped before its own initialization ends: an index of the same name that registers
     * itself can then be created, and is built.
     */
    @Test
    public void droppedUnregisteredIndexLeavesRegisteredReplacementBuildable() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        TestingIndex.blockCreate();
        String blockingIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", TestingIndex.class.getName()));
        TestingIndex.waitBlockedOnCreate();
        String indexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", UnregisteredIndex.class.getName()));
        dropIndex("DROP INDEX %s." + indexName);

        createIndexAsync(String.format("CREATE CUSTOM INDEX %s ON %%s(c) USING '%s'", indexName, TestingIndex.class.getName()));
        assertTrue(manager.isIndexBuilding(blockingIndexName));
        TestingIndex.unblockCreate();
        waitForAssert(() -> assertFalse(manager.isIndexBuilding(blockingIndexName)), 60, TimeUnit.SECONDS);
        waitForAssert(() -> assertFalse(manager.isIndexBuilding(indexName)), 60, TimeUnit.SECONDS);
        assertFalse(manager.needsFullRebuild(indexName));
        assertMarkedAsBuilt(indexName);
        assertTrue(tryRebuild(indexName, false));
        assertMarkedAsBuilt(indexName);
    }

    /**
     * An index that doesn't register itself is created while the initialization of another index holds the
     * initialization queue, and replaced in one schema change by an index of the same name that registers itself: the
     * new index is built.
     */
    @Test
    public void unregisteredIndexReplacedInOneSchemaChangeLeavesReplacementBuildable() throws Throwable
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        TestingIndex.blockCreate();
        String blockingIndexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(b) USING '%s'", TestingIndex.class.getName()));
        TestingIndex.waitBlockedOnCreate();
        String indexName = createIndexAsync(String.format("CREATE CUSTOM INDEX ON %%s(c) USING '%s'", UnregisteredIndex.class.getName()));

        // as reload adds the new definition when one schema change drops the index and creates it again
        IndexMetadata replacement = IndexMetadata.fromSchemaMetadata(indexName,
                                                                     IndexMetadata.Kind.CUSTOM,
                                                                     Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, TestingIndex.class.getName(),
                                                                            IndexTarget.TARGET_OPTION_NAME, "c"));
        manager.addIndex(replacement, false);
        assertTrue(manager.isIndexBuilding(blockingIndexName));
        TestingIndex.unblockCreate();
        waitForAssert(() -> assertFalse(manager.isIndexBuilding(blockingIndexName)), 60, TimeUnit.SECONDS);
        waitForAssert(() -> assertFalse(manager.isIndexBuilding(indexName)), 60, TimeUnit.SECONDS);
        assertFalse(manager.needsFullRebuild(indexName));
        assertMarkedAsBuilt(indexName);
        assertTrue(tryRebuild(indexName, false));
        assertMarkedAsBuilt(indexName);
    }

    @Test
    public void indexThatCantBeCreatedIsUnavailable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");

        ClientWarn.instance.captureWarnings();
        String indexName = createUnavailableIndex();
        assertThat(ClientWarn.instance.getWarnings()).hasSize(1).allMatch(w -> w.contains(indexName) && w.contains("no index today"));

        // the node goes on with the schema and with writes
        alterTable("ALTER TABLE %s ADD w int");
        execute("INSERT INTO %s (k, v, w) VALUES (2, 1, 1)");

        assertUnavailable(indexName);
        assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE, "SELECT k FROM %s WHERE v = 1");
        assertInvalidMessage(String.format(IndexRestrictions.UNAVAILABLE_INDEX, indexName), "SELECT k FROM %s WHERE expr(" + indexName + ", 1)");
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v = 1 ALLOW FILTERING"), row(1), row(2));
    }

    @Test
    public void rebuildCreatesUnavailableIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        String indexName = createUnavailableIndex();
        execute("INSERT INTO %s (k, v) VALUES (2, 1)");

        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        assertThatThrownBy(() -> manager.rebuildIndexesBlocking(Collections.singleton(indexName))).hasStackTraceContaining("no index today");
        assertUnavailable(indexName);

        UncreatableIndex.failure = new FSWriteError(new IOException("no space today"), new File("somewhere"));
        assertThatThrownBy(() -> manager.rebuildIndexesBlocking(Collections.singleton(indexName))).hasRootCauseMessage("no space today");
        assertUnavailable(indexName);

        UncreatableIndex.failure = null;
        manager.rebuildIndexesBlocking(Collections.singleton(indexName));
        assertAvailable(indexName);
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v = 1"), row(1), row(2));
    }

    @Test
    public void rebuildOfUnavailableIndexIndexesMemtable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        UncreatableIndex.failure = new IllegalStateException("no index today");
        String indexName = createIndexAsync("CREATE CUSTOM INDEX ON %s(v) USING '" + UncreatableCassandraIndex.class.getName() + '\'');
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");

        UncreatableIndex.failure = null;
        getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(indexName));
        assertRows(execute("SELECT k FROM %s WHERE v = 1"), row(1));
    }

    @Test
    public void unavailableIndexWithFailedInitialization() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String indexName = createUnavailableIndex();
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;

        // the index can be created, but not built
        UncreatableIndex.failure = null;
        UncreatableIndex.initializationFailure = new IllegalStateException("no build today");
        assertThatThrownBy(() -> manager.rebuildIndexesBlocking(Collections.singleton(indexName))).hasStackTraceContaining("no build today");
        assertNull(manager.getUnavailabilityReason(indexName));
        assertFalse(isQueryable(indexName));

        dropIndex("DROP INDEX %s." + indexName);
        assertNull(manager.getIndexByName(indexName));
        assertThat(manager.listIndexGroups()).isEmpty();
    }

    @Test
    public void alterTableCreatesUnavailableIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String indexName = createUnavailableIndex();
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        flush();

        UncreatableIndex.failure = null;
        alterTable("ALTER TABLE %s ADD w int");
        waitForIndexQueryable(indexName);
        assertAvailable(indexName);
        assertRows(execute("SELECT k FROM %s WHERE v = 1"), row(1));
    }

    @Test
    public void indexOnColumnAddedInSameStep()
    {
        IndexMetadata index = createIndexWithColumn();

        waitForIndexQueryable(index.name);
        assertAvailable(index.name);
        execute("UPDATE %s SET v = 1 WHERE k = 1");
        assertRows(execute("SELECT k FROM %s WHERE v = 1"), row(1));
    }

    private IndexMetadata createIndexWithColumn()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        execute("INSERT INTO %s (k) VALUES (1)");
        IndexMetadata index = failingIndex("v");

        // a node that catches up from a metadata snapshot gets both changes at once
        SchemaTestUtil.submit(metadata -> {
            KeyspaceMetadata keyspace = metadata.schema.getKeyspaces().getNullable(KEYSPACE);
            TableMetadata table = keyspace.getTableOrViewNullable(currentTable());
            TableMetadata changed = table.unbuild().addRegularColumn("v", Int32Type.instance).indexes(table.indexes.with(index)).build();
            return metadata.schema.getKeyspaces().withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(changed)));
        });
        return index;
    }

    @Test
    public void statementPreparedWhileIndexIsUnavailable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (k, v) VALUES (1, 'ABC')");
        UncreatableIndex.failure = new IllegalStateException("no index today");
        String indexName = createIndexAsync("CREATE CUSTOM INDEX ON %s(v) USING '" + UncreatableIndex.class.getName() + "' WITH OPTIONS = { 'case_sensitive' : false }");

        String query = "SELECT k FROM %s WHERE k = 1 AND v IN ? ALLOW FILTERING";
        assertInvalidMessage(String.format(IndexRestrictions.UNAVAILABLE_INDEX, indexName), query, list("abc", "x"));

        UncreatableIndex.failure = null;
        getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(indexName));
        assertRows(execute(query, list("abc", "x")), row(1));
    }

    /**
     * A read is refused for each expression that would get the analyzer of the unavailable index, and not for the
     * expressions that always compare raw values.
     */
    @Test
    public void everyUseOfAnAnalyzerIsRecognized() throws Throwable
    {
        int recognized = 0;
        Set<Operator> rawOperators = Set.of(Operator.LT, Operator.LTE, Operator.GT, Operator.GTE, Operator.BETWEEN, Operator.IN, Operator.NOT_IN,
                                            Operator.LIKE, Operator.LIKE_PREFIX, Operator.LIKE_SUFFIX, Operator.LIKE_CONTAINS, Operator.LIKE_MATCHES,
                                            Operator.NOT_LIKE, Operator.NOT_LIKE_PREFIX, Operator.NOT_LIKE_SUFFIX, Operator.NOT_LIKE_CONTAINS, Operator.NOT_LIKE_MATCHES);
        for (String behaviour : new String[]{ "match", "unsupported" })
        {
            for (String target : new String[]{ "v", "values(s)", "values(l)", "keys(m)", "values(m)" })
            {
                createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, s set<text>, l list<text>, m map<text, text>)");
                String indexName = createIndex("CREATE CUSTOM INDEX ON %s(" + target + ") USING 'StorageAttachedIndex' " +
                                               "WITH OPTIONS = { 'case_sensitive' : false, 'equals_behaviour_when_analyzed' : '" + behaviour + "' }");
                SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
                IndexMetadata index = manager.getIndexByName(indexName).getIndexMetadata();
                ColumnMetadata column = TargetParser.parse(currentTableMetadata(), index).left;
                for (Operator operator : Operator.values())
                {
                    String description = target + ' ' + behaviour + ' ' + operator;
                    // RowFilter gives no analyzer to an IN
                    if (operator != Operator.IN && manager.getAnalyzerFor(column, operator, ByteBufferUtil.bytes("a"), IndexHints.NONE).isPresent())
                    {
                        assertTrue(description, SecondaryIndexManager.mayUseAnalyzer(operator, index.options, false));
                        assertTrue(description, SecondaryIndexManager.mayUseAnalyzer(operator, index.options, true));
                        recognized++;
                    }
                    else if (rawOperators.contains(operator))
                    {
                        assertFalse(description, SecondaryIndexManager.mayUseAnalyzer(operator, index.options, false));
                    }
                }

                boolean matches = behaviour.equals("match");
                for (Operator operator : new Operator[]{ Operator.EQ, Operator.NEQ, Operator.IN, Operator.NOT_IN })
                    assertEquals(matches, SecondaryIndexManager.mayUseAnalyzer(operator, index.options, true));
            }
        }
        assertTrue(recognized > 0);

        Map<String, String> unknownBehaviour = Map.of("case_sensitive", "false", "equals_behaviour_when_analyzed", "unknown");
        assertTrue(SecondaryIndexManager.mayUseAnalyzer(Operator.EQ, unknownBehaviour, false));
    }

    @Test
    public void unavailableIndexCanBeDropped() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String indexName = createUnavailableIndex();

        dropIndex("DROP INDEX %s." + indexName);
        assertNull(getCurrentColumnFamilyStore().indexManager.getUnavailabilityReason(indexName));
        assertEquals(Index.Status.UNKNOWN, localIndexStatus(indexName));

        UncreatableIndex.failure = null;
        createIndex("CREATE CUSTOM INDEX " + indexName + " ON %s(v) USING '" + UncreatableIndex.class.getName() + '\'');
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        assertRows(execute("SELECT k FROM %s WHERE v = 1"), row(1));
    }

    @Test
    public void diskErrorDoesntMakeIndexUnavailable()
    {
        assertDiskErrorIsThrown(new FSWriteError(new IOException("no space today"), new File("somewhere")));
        assertDiskErrorIsThrown(new CorruptSSTableException(new IOException("no space today"), "somewhere"));
    }

    private void assertDiskErrorIsThrown(Throwable failure)
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        IndexMetadata index = failingIndex("v");

        UncreatableIndex.failure = failure;
        assertThatThrownBy(() -> manager.addIndex(index, false)).hasRootCauseMessage("no space today");
        assertNull(manager.getUnavailabilityReason(index.name));
    }

    @Test
    public void indexOfLocalSystemTableHasToBeCreated()
    {
        SecondaryIndexManager manager = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.LOCAL).indexManager;
        IndexMetadata index = failingIndex("cluster_name");

        UncreatableIndex.failure = new IllegalStateException("no index today");
        assertThatThrownBy(() -> manager.addIndex(index, false)).hasRootCauseMessage("no index today");
        assertNull(manager.getUnavailabilityReason(index.name));
    }

    private static IndexMetadata failingIndex(String column)
    {
        return IndexMetadata.fromSchemaMetadata("failing_idx", IndexMetadata.Kind.CUSTOM,
                                                Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, UncreatableIndex.class.getName(),
                                                       IndexTarget.TARGET_OPTION_NAME, column));
    }

    private String createUnavailableIndex()
    {
        UncreatableIndex.failure = new IllegalStateException("no index today");
        return createIndexAsync("CREATE CUSTOM INDEX ON %s(v) USING '" + UncreatableIndex.class.getName() + '\'');
    }

    private void assertUnavailable(String indexName)
    {
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        assertThat(manager.getUnavailabilityReason(indexName)).contains("no index today");
        assertNull(manager.getIndexByName(indexName));
        assertNotMarkedAsBuilt(indexName);
        assertEquals(Index.Status.BUILD_FAILED, localIndexStatus(indexName));
    }

    private void assertAvailable(String indexName)
    {
        assertNull(getCurrentColumnFamilyStore().indexManager.getUnavailabilityReason(indexName));
        assertTrue(isQueryable(indexName));
        assertEquals(Index.Status.BUILD_SUCCEEDED, localIndexStatus(indexName));
    }

    private static Index.Status localIndexStatus(String indexName)
    {
        return IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, indexName);
    }

    private static void assertMarkedAsBuilt(String indexName)
    {
        List<String> indexes = SystemKeyspace.getBuiltIndexes(KEYSPACE, Collections.singleton(indexName));
        assertEquals(1, indexes.size());
        assertEquals(indexName, indexes.get(0));
    }

    private static void assertNotMarkedAsBuilt(String indexName)
    {
        List<String> indexes = SystemKeyspace.getBuiltIndexes(KEYSPACE, Collections.singleton(indexName));
        assertTrue(indexes.isEmpty());
    }

    private static void markIndexFailed(SecondaryIndexManager manager, Index index) throws Exception
    {
        Method markIndexFailed = SecondaryIndexManager.class.getDeclaredMethod("markIndexFailed", Index.class, boolean.class);
        markIndexFailed.setAccessible(true);
        markIndexFailed.invoke(manager, index, false);
    }

    private boolean tryRebuild(String indexName, boolean wait) throws Throwable
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        boolean done = false;
        do
        {
            try
            {
                cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(indexName));
                done = true;
            }
            catch (IllegalStateException e)
            {
                assertTrue(e.getMessage().contains("currently in progress"));
            }
            Thread.sleep(500);
        }
        while (!done && wait);

        return done;
    }

    /** Starts the blocking rebuild of the given indexes in another thread, which keeps its failure. */
    private static Thread rebuildInBackground(ColumnFamilyStore cfs, AtomicReference<Throwable> error, String... indexNames)
    {
        Thread rebuild = new Thread(() -> {
            try
            {
                cfs.indexManager.rebuildIndexesBlocking(Sets.newHashSet(indexNames));
            }
            catch (Throwable t)
            {
                error.set(t);
            }
        });
        rebuild.start();
        return rebuild;
    }

    private static void assertStillRunning(String message, Thread thread) throws InterruptedException
    {
        thread.join(1000);
        assertTrue(message, thread.isAlive());
    }

    private static void assertEnds(Thread thread) throws InterruptedException
    {
        thread.join(TimeUnit.MINUTES.toMillis(1));
        assertFalse("the rebuild doesn't end", thread.isAlive());
    }

    private boolean isQueryable(String indexName)
    {
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        Index index = manager.getIndexByName(indexName);
        return manager.isIndexQueryable(index);
    }

    private boolean isWritable(String indexName)
    {
        SecondaryIndexManager manager = getCurrentColumnFamilyStore().indexManager;
        Index index = manager.getIndexByName(indexName);
        return manager.isIndexWritable(index);
    }

    /**
     * A rewrite of a value with the same timestamp keeps its entry in a legacy index, also when only the TTL changes and
     * the rewrite is deserialized from a message.
     */
    @Test
    public void rewriteWithSameTimestampKeepsTheIndexEntry() throws Throwable
    {
        for (String memtable : new String[]{ "trie", "skiplist" })
        {
            for (int ttl : new int[]{ 0, 1000 })
            {
                for (boolean deserialized : new boolean[]{ false, true })
                {
                    createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = '" + memtable + "'");
                    createIndex("CREATE INDEX ON %s(v)");
                    TableMetadata metadata = currentTableMetadata();
                    new RowUpdateBuilder(metadata, 10, 0).add("v", 1).build().apply();

                    Mutation rewrite = new RowUpdateBuilder(metadata, 10, ttl, 0).add("v", 1).build();
                    (deserialized ? SerializationUtils.cycleSerialization(rewrite, Mutation.serializer, MessagingService.current_version) : rewrite).apply();
                    beforeAndAfterFlush(() -> assertRows(execute("SELECT k FROM %s WHERE v = 1"), row(0)));
                }
            }
        }
    }

    /**
     * An index whose indexer records the rows inserted when it finishes, and fails in {@link #failingMethod} (insertRow
     * or finish) if set, so that it misses the rows of that update.
     */
    public static class FailingIndex extends StubIndex
    {
        static final String FAILURE = "Injected failure of FailingIndex";
        @Nullable
        static volatile String failingMethod;

        public FailingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean shouldBuildBlocking()
        {
            return true;
        }

        @Override
        public Indexer indexerFor(DecoratedKey key,
                                  RegularAndStaticColumns columns,
                                  long nowInSec,
                                  WriteContext ctx,
                                  IndexTransaction.Type transactionType,
                                  Memtable memtable)
        {
            List<Row> inserted = new ArrayList<>();
            return new Indexer()
            {
                @Override
                public void insertRow(Row row)
                {
                    maybeFail("insertRow");
                    inserted.add(row);
                }

                @Override
                public void finish()
                {
                    maybeFail("finish");
                    rowsInserted.addAll(inserted);
                }
            };
        }

        private static void maybeFail(String method)
        {
            if (method.equals(failingMethod))
                throw new RuntimeException(FAILURE);
        }
    }

    /**
     * A storage-attached index that can't be created while {@link #failure} is set.
     */
    public static class UncreatableIndex extends StorageAttachedIndex
    {
        static volatile Throwable failure;
        static volatile RuntimeException initializationFailure;

        public UncreatableIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            maybeFail();
        }

        static void maybeFail()
        {
            if (failure != null)
                throw org.apache.cassandra.utils.Throwables.unchecked(failure);
        }

        @Override
        public Callable<?> getInitializationTask()
        {
            if (initializationFailure != null)
                throw initializationFailure;
            return super.getInitializationTask();
        }
    }

    /**
     * An index with a hidden table that can't be created while {@link UncreatableIndex#failure} is set.
     */
    public static class UncreatableCassandraIndex extends CustomCassandraIndex
    {
        public UncreatableCassandraIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, checked(metadata));
        }

        private static IndexMetadata checked(IndexMetadata metadata)
        {
            UncreatableIndex.maybeFail();
            return metadata;
        }
    }

    public static class TestingIndex extends StubIndex
    {
        private static volatile CountDownLatch createLatch;
        private static volatile CountDownLatch buildLatch;
        private static volatile CountDownLatch createWaitLatch;
        private static volatile CountDownLatch buildWaitLatch;
        static volatile boolean shouldBlockCreate = false;
        static volatile boolean shouldBlockBuild = false;
        static volatile boolean shouldFailCreate = false;
        static volatile boolean shouldFailCreateBuildTask = false;
        static volatile boolean shouldFailBuild = false;
        static volatile boolean shouldFailFlush = false;
        static volatile Throwable failedCreateThrowable;
        static volatile Throwable failedBuildTrowable;

        @SuppressWarnings("WeakerAccess")
        public TestingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        static void blockCreate()
        {
            shouldBlockCreate = true;
            createLatch = new CountDownLatch(1);
            createWaitLatch = new CountDownLatch(1);
        }

        static void blockBuild()
        {
            shouldBlockBuild = true;
            buildLatch = new CountDownLatch(1);
            buildWaitLatch = new CountDownLatch(1);
        }

        static void unblockCreate()
        {
            createLatch.countDown();
        }

        static void unblockBuild()
        {
            buildLatch.countDown();
        }

        static void waitBlockedOnCreate() throws InterruptedException
        {
            createWaitLatch.await();
        }

        static void waitBlockedOnBuild() throws InterruptedException
        {
            buildWaitLatch.await();
        }

        static void clear()
        {
            reset(createLatch);
            reset(createWaitLatch);
            reset(buildLatch);
            reset(buildWaitLatch);
            createLatch = null;
            createWaitLatch = null;
            buildLatch = null;
            buildWaitLatch = null;
            shouldBlockCreate = false;
            shouldBlockBuild = false;
            shouldFailCreate = false;
            shouldFailCreateBuildTask = false;
            shouldFailBuild = false;
            shouldFailFlush = false;
            failedCreateThrowable = null;
            failedBuildTrowable = null;
        }

        private static void reset(CountDownLatch latch)
        {
            if (latch == null)
                return;

            while (0L < latch.getCount())
                latch.countDown();
        }

        public Callable<?> getInitializationTask()
        {
            return () ->
            {
                if (shouldBlockCreate && createLatch != null)
                {
                    createWaitLatch.countDown();
                    createLatch.await();
                }

                if (shouldFailCreate)
                {
                    throw failedCreateThrowable == null
                          ? new IllegalStateException("Index is configured to fail.")
                          : new RuntimeException(failedCreateThrowable);
                }

                return null;
            };
        }

        public IndexBuildingSupport getBuildTaskSupport()
        {
            return new CollatedViewIndexBuildingSupport()
            {
                public SecondaryIndexBuilder getIndexBuildTask(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstables, boolean isFullRebuild)
                {
                    try
                    {
                        if (shouldBlockBuild && buildLatch != null)
                        {
                            buildWaitLatch.countDown();
                            buildLatch.await();
                        }
                        if (shouldFailCreateBuildTask)
                            throw new RuntimeException("Index is configured to fail.");

                        final SecondaryIndexBuilder builder = super.getIndexBuildTask(cfs, indexes, sstables, isFullRebuild);
                        return new SecondaryIndexBuilder()
                        {

                            @Override
                            public void build()
                            {
                                if (shouldFailBuild)
                                {
                                    throw failedBuildTrowable == null
                                          ? new IllegalStateException("Index is configured to fail.")
                                          : new RuntimeException(failedBuildTrowable);
                                }
                                builder.build();
                            }

                            @Override
                            public Progress getProgress()
                            {
                                return builder.getProgress();
                            }
                        };
                    }
                    catch (InterruptedException ex)
                    {
                        throw new RuntimeException(ex);
                    }
                }
            };
        }

        public Callable<?> getBlockingFlushTask()
        {
            return () ->
            {
                if (shouldFailFlush)
                    throw new IllegalStateException("Index is configured to fail.");
                return null;
            };
        }

        public boolean shouldBuildBlocking()
        {
            return true;
        }
    }

    /** An index that doesn't register itself. */
    public static class UnregisteredIndex extends StubIndex
    {
        static volatile Index lastInstance;

        public UnregisteredIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            lastInstance = this;
        }

        @Override
        public void register(IndexRegistry registry)
        {
        }
    }

    /**
     * Index whose builds wait, once {@link #blockBuild()} is called, until {@link #unblockBuild()}.
     */
    public static class BlockingBuildIndex extends StubIndex
    {
        private static volatile CountDownLatch buildLatch;
        private static volatile CountDownLatch buildWaitLatch;

        public BlockingBuildIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        static void blockBuild()
        {
            buildLatch = new CountDownLatch(1);
            buildWaitLatch = new CountDownLatch(1);
        }

        static void unblockBuild()
        {
            buildLatch.countDown();
        }

        static void clear()
        {
            if (buildLatch != null)
                buildLatch.countDown();
            buildLatch = null;
            buildWaitLatch = null;
        }

        static boolean isBlocked()
        {
            return buildLatch != null && buildLatch.getCount() > 0;
        }

        static void waitBlockedOnBuild() throws InterruptedException
        {
            assertTrue(buildWaitLatch.await(1, TimeUnit.MINUTES));
        }

        public IndexBuildingSupport getBuildTaskSupport()
        {
            return new CollatedViewIndexBuildingSupport()
            {
                public SecondaryIndexBuilder getIndexBuildTask(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstables, boolean isFullRebuild)
                {
                    SecondaryIndexBuilder builder = super.getIndexBuildTask(cfs, indexes, sstables, isFullRebuild);
                    return new SecondaryIndexBuilder()
                    {
                        @Override
                        public void build()
                        {
                            CountDownLatch latch = buildLatch;
                            if (latch != null)
                            {
                                buildWaitLatch.countDown();
                                Uninterruptibles.awaitUninterruptibly(latch);
                            }
                            builder.build();
                        }

                        @Override
                        public Progress getProgress()
                        {
                            return builder.getProgress();
                        }
                    };
                }
            };
        }

        public boolean shouldBuildBlocking()
        {
            return true;
        }
    }

    /**
     * {@link BlockingBuildIndex} whose builds have a second builder, which fails once {@link #failBuild()} is called.
     */
    public static class FailingSecondBuilderIndex extends BlockingBuildIndex
    {
        private static volatile CountDownLatch failedLatch;

        public FailingSecondBuilderIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        static void failBuild()
        {
            failedLatch = new CountDownLatch(1);
        }

        static void waitFailed() throws InterruptedException
        {
            assertTrue(failedLatch.await(1, TimeUnit.MINUTES));
        }

        static void clear()
        {
            failedLatch = null;
        }

        @Override
        public IndexBuildingSupport getBuildTaskSupport()
        {
            IndexBuildingSupport support = super.getBuildTaskSupport();
            return new IndexBuildingSupport()
            {
                public SecondaryIndexBuilder getIndexBuildTask(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstables, boolean isFullRebuild)
                {
                    return support.getIndexBuildTask(cfs, indexes, sstables, isFullRebuild);
                }

                @Override
                public List<SecondaryIndexBuilder> getParallelIndexBuildTasks(ColumnFamilyStore cfs, Set<Index> indexes, Collection<SSTableReader> sstables, boolean isFullRebuild)
                {
                    SecondaryIndexBuilder builder = support.getIndexBuildTask(cfs, indexes, sstables, isFullRebuild);
                    SecondaryIndexBuilder failing = new SecondaryIndexBuilder()
                    {
                        @Override
                        public void build()
                        {
                            CountDownLatch latch = failedLatch;
                            if (latch == null)
                                return;
                            latch.countDown();
                            throw new IllegalStateException("Second builder is configured to fail.");
                        }

                        @Override
                        public Progress getProgress()
                        {
                            return builder.getProgress();
                        }
                    };
                    return Arrays.asList(builder, failing);
                }
            };
        }
    }

    /**
     * Index whose {@link #isQueryable} throws for a successful build once {@link #shouldThrow} is set.
     */
    public static class ThrowingWhenBuiltIndex extends StubIndex
    {
        static volatile boolean shouldThrow = false;

        public ThrowingWhenBuiltIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public boolean isQueryable(Status status)
        {
            if (shouldThrow && status == Status.BUILD_SUCCEEDED)
                throw new IllegalStateException("Index is configured to fail when built.");
            return super.isQueryable(status);
        }

        public boolean shouldBuildBlocking()
        {
            return true;
        }
    }

    /**
     * <code>TestingIndex</code> that only supports reads when initial build or full rebuild has failed.
     */
    public static class ReadOnlyOnFailureIndex extends TestingIndex
    {
        public ReadOnlyOnFailureIndex(ColumnFamilyStore baseCfs, IndexMetadata indexDef)
        {
            super(baseCfs, indexDef);
        }

        @Override
        public LoadType getSupportedLoadTypeOnFailure(boolean isInitialBuild)
        {
            return LoadType.READ;
        }
    }

    /**
     * <code>TestingIndex</code> that only supports writes when initial build or full rebuild has failed.
     */
    public static class WriteOnlyOnFailureIndex extends TestingIndex
    {
        public WriteOnlyOnFailureIndex(ColumnFamilyStore baseCfs, IndexMetadata indexDef)
        {
            super(baseCfs, indexDef);
        }

        @Override
        public LoadType getSupportedLoadTypeOnFailure(boolean isInitialBuild)
        {
            return LoadType.WRITE;
        }
    }
}
