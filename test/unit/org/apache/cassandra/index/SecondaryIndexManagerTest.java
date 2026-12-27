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
import java.net.SocketException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.collect.Sets;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.restrictions.IndexRestrictions;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.CompactionInfo;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sasi.SASIIndex;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.notifications.SSTableAddedNotification;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.utils.ClassLoadingTestNonAssignable;
import org.apache.cassandra.utils.ClassLoadingTestSupport;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.KillerForTests;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.Refs;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class SecondaryIndexManagerTest extends CQLTester
{
    @After
    public void after()
    {
        TestingIndex.clear();
        HeldInitializationIndex.releaseAll();
        FailingIndex.failure = null;
        FailingIndex.initializationFailure = null;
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
    public void createSasiAfterSai()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, val text)");
        createIndex("CREATE INDEX idx0 ON %s (val) USING 'sai'");
        execute("INSERT INTO %s (id, val) VALUES (1, 'a')");
        execute("SELECT * FROM %s WHERE val = 'a'");
        flush();
        createIndex("CREATE CUSTOM INDEX idx1 ON %s (val) USING 'org.apache.cassandra.index.sasi.SASIIndex'");
        execute("SELECT * FROM %s WHERE val = 'a'");
    }

    @Test
    public void creatingIndexMarksTheIndexAsBuilt()
    {
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
        String indexName = createIndex("CREATE INDEX ON %s(c)");

        assertMarkedAsBuilt(indexName);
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
    public void recreatingIndexMarksTheIndexAsBuilt() throws Throwable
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
    public void recreatedIndexIsNotMarkedBuiltByTheBuildOfTheDroppedIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        HeldInitializationIndex.resetLatches();
        createIndexAsync(heldIndex("old", false));
        assertTrue(HeldInitializationIndex.oldStarted.await(30, TimeUnit.SECONDS));
        dropIndex("DROP INDEX %s.v_idx");
        createIndexAsync(heldIndex("new", false));

        // the initial build of the dropped index succeeds while the one of the recreated index is still running
        HeldInitializationIndex.oldRelease.countDown();
        for (int i = 0; i < 40; i++)
        {
            assertFalse(SystemKeyspace.isIndexBuilt(KEYSPACE, "v_idx"));
            Thread.sleep(50);
        }

        HeldInitializationIndex.newRelease.countDown();
        Util.spinAssertEquals(true, () -> SystemKeyspace.isIndexBuilt(KEYSPACE, "v_idx"), 30);
    }

    @Test
    public void recreatedIndexIsNotFailedByTheBuildOfTheDroppedIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        HeldInitializationIndex.resetLatches();
        createIndexAsync(heldIndex("old", true));
        assertTrue(HeldInitializationIndex.oldStarted.await(30, TimeUnit.SECONDS));
        dropIndex("DROP INDEX %s.v_idx");
        createIndexAsync(heldIndex("new", false));

        // the initial build of the dropped index fails while the one of the recreated index is still running
        HeldInitializationIndex.oldRelease.countDown();
        HeldInitializationIndex.newRelease.countDown();
        Util.spinAssertEquals(true, () -> SystemKeyspace.isIndexBuilt(KEYSPACE, "v_idx"), 30);
        assertTrue(getCurrentColumnFamilyStore().indexManager.isIndexQueryable(getCurrentColumnFamilyStore().indexManager.getIndexByName("v_idx")));
    }

    private static String heldIndex(String build, boolean fail)
    {
        return String.format("CREATE CUSTOM INDEX v_idx ON %%s (v) USING '%s' WITH OPTIONS = {'build': '%s', 'fail': '%s'}",
                             HeldInitializationIndex.class.getName(), build, fail);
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
    public void cannotRebuildRecoverWhileInitializationIsInProgress() throws Throwable
    {
        // create an index which blocks on creation
        TestingIndex.blockCreate();
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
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
        createTable("CREATE TABLE %s (a int, b int, c int, PRIMARY KEY (a, b))");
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
        JVMStabilityInspector.Killer originalKiller = JVMStabilityInspector.replaceKiller(killerForTests);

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
        JVMStabilityInspector.Killer originalKiller = JVMStabilityInspector.replaceKiller(killerForTests);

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

        FailingIndex.failure = new FSWriteError(new IOException("no space today"), new File("somewhere"));
        assertThatThrownBy(() -> manager.rebuildIndexesBlocking(Collections.singleton(indexName))).hasRootCauseMessage("no space today");
        assertUnavailable(indexName);

        FailingIndex.failure = null;
        manager.rebuildIndexesBlocking(Collections.singleton(indexName));
        assertAvailable(indexName);
        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE v = 1"), row(1), row(2));
    }

    @Test
    public void rebuildOfUnavailableIndexIndexesMemtable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        FailingIndex.failure = new IllegalStateException("no index today");
        String indexName = createIndexAsync("CREATE CUSTOM INDEX ON %s(v) USING '" + FailingSASIIndex.class.getName() + '\'');
        execute("INSERT INTO %s (k, v) VALUES (1, 1)");

        FailingIndex.failure = null;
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
        FailingIndex.failure = null;
        FailingIndex.initializationFailure = new IllegalStateException("no build today");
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

        FailingIndex.failure = null;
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

    @Test
    public void indexOnColumnAddedInSameStepWithDiskError()
    {
        FailingIndex.failure = new FSWriteError(new IOException("no space today"), new File("somewhere"));
        IndexMetadata index = createIndexWithColumn();
        execute("UPDATE %s SET v = 1 WHERE k = 1");

        FailingIndex.failure = null;
        getCurrentColumnFamilyStore().indexManager.rebuildIndexesBlocking(Collections.singleton(index.name));
        assertAvailable(index.name);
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
    public void unavailableIndexCanBeDropped() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String indexName = createUnavailableIndex();

        dropIndex("DROP INDEX %s." + indexName);
        assertNull(getCurrentColumnFamilyStore().indexManager.getUnavailabilityReason(indexName));
        assertEquals(Index.Status.UNKNOWN, localIndexStatus(indexName));

        FailingIndex.failure = null;
        createIndex("CREATE CUSTOM INDEX " + indexName + " ON %s(v) USING '" + FailingIndex.class.getName() + '\'');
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

        FailingIndex.failure = failure;
        assertThatThrownBy(() -> manager.addIndex(index, false)).hasRootCauseMessage("no space today");
        assertNull(manager.getUnavailabilityReason(index.name));
    }

    @Test
    public void indexOfLocalSystemTableHasToBeCreated()
    {
        SecondaryIndexManager manager = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.LOCAL).indexManager;
        IndexMetadata index = failingIndex("cluster_name");

        FailingIndex.failure = new IllegalStateException("no index today");
        assertThatThrownBy(() -> manager.addIndex(index, false)).hasRootCauseMessage("no index today");
        assertNull(manager.getUnavailabilityReason(index.name));
    }

    private static IndexMetadata failingIndex(String column)
    {
        return IndexMetadata.fromSchemaMetadata("failing_idx", IndexMetadata.Kind.CUSTOM,
                                                Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, FailingIndex.class.getName(),
                                                       IndexTarget.TARGET_OPTION_NAME, column));
    }

    private String createUnavailableIndex()
    {
        FailingIndex.failure = new IllegalStateException("no index today");
        return createIndexAsync("CREATE CUSTOM INDEX ON %s(v) USING '" + FailingIndex.class.getName() + '\'');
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
     * A storage-attached index that can't be created while {@link #failure} is set.
     */
    public static class FailingIndex extends StorageAttachedIndex
    {
        static volatile Throwable failure;
        static volatile RuntimeException initializationFailure;

        public FailingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
            maybeFail();
        }

        static void maybeFail()
        {
            if (failure != null)
                throw Throwables.unchecked(failure);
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
     * A SASI index that can't be created while {@link FailingIndex#failure} is set.
     */
    public static class FailingSASIIndex extends SASIIndex
    {
        public FailingSASIIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, checked(metadata));
        }

        private static IndexMetadata checked(IndexMetadata metadata)
        {
            FailingIndex.maybeFail();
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
                            public CompactionInfo getCompactionInfo()
                            {
                                return builder.getCompactionInfo();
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

    /**
     * A <code>StubIndex</code> whose initial build waits to be released: the one of the index with the option
     * {@code build = old} also fails if its option {@code fail} is {@code true}.
     */
    public static class HeldInitializationIndex extends StubIndex
    {
        static volatile CountDownLatch oldStarted;
        static volatile CountDownLatch oldRelease;
        static volatile CountDownLatch newRelease;

        public HeldInitializationIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        static void resetLatches()
        {
            oldStarted = new CountDownLatch(1);
            oldRelease = new CountDownLatch(1);
            newRelease = new CountDownLatch(1);
        }

        static void releaseAll()
        {
            if (oldRelease != null)
            {
                oldRelease.countDown();
                newRelease.countDown();
            }
        }

        @Override
        public Callable<?> getInitializationTask()
        {
            boolean old = "old".equals(getIndexMetadata().options.get("build"));
            boolean fail = Boolean.parseBoolean(getIndexMetadata().options.get("fail"));
            return () -> {
                if (old)
                {
                    oldStarted.countDown();
                    oldRelease.await();
                    if (fail)
                        throw new RuntimeException("Initial build of the dropped index failed");
                }
                else
                {
                    newRelease.await();
                }
                return null;
            };
        }
    }
}
