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
package org.apache.cassandra.db.compaction;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.nio.ByteBuffer;
import java.nio.file.FileStore;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.commons.lang3.StringUtils;
import org.assertj.core.api.Assertions;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.compaction.unified.Controller;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.db.compaction.writers.MaxSSTableSizeWriter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.LegacySSTableTest;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.snapshot.SnapshotManager;
import org.apache.cassandra.utils.NonThrowingCloseable;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class CompactionsCQLTest extends CQLTester
{
    public static final int SLEEP_TIME = 5000;

    private Config.CorruptedTombstoneStrategy strategy;
    private static String NEGATIVE_LDTS_INVALID_DELETES_TEST_DIR = "test/data/negative-ldts-invalid-deletions-test/";
    private static File testSStablesDir = new File(NEGATIVE_LDTS_INVALID_DELETES_TEST_DIR);


    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
        StorageService.instance.initServer();
    }

    @Before
    public void before() throws IOException
    {
        strategy = DatabaseDescriptor.getCorruptedTombstoneStrategy();

        CommitLog.instance.resetUnsafe(true);
    }

    @After
    public void after()
    {
        DatabaseDescriptor.setCorruptedTombstoneStrategy(strategy);
    }

    @Test
    public void testTriggerMinorCompactionSTCS() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY)  WITH compaction = {'class':'SizeTieredCompactionStrategy', 'min_threshold':2};");
        assertTrue(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        execute("insert into %s (id) values ('1')");
        flush();
        execute("insert into %s (id) values ('1')");
        flush();
        waitForMinor(KEYSPACE, currentTable(), SLEEP_TIME, true);
    }

    @Test
    public void testTriggerMinorCompactionLCS() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY) WITH compaction = {'class':'LeveledCompactionStrategy', 'sstable_size_in_mb':1, 'fanout_size':5};");
        assertTrue(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        execute("insert into %s (id) values ('1')");
        flush();
        execute("insert into %s (id) values ('1')");
        flush();
        waitForMinor(KEYSPACE, currentTable(), SLEEP_TIME, true);
    }

    @Test
    public void testTriggerMinorCompactionTWCS() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY) WITH compaction = {'class':'TimeWindowCompactionStrategy', 'min_threshold':2};");
        assertTrue(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        execute("insert into %s (id) values ('1')");
        flush();
        execute("insert into %s (id) values ('1')");
        flush();
        waitForMinor(KEYSPACE, currentTable(), SLEEP_TIME, true);
    }


    @Test
    public void testTriggerNoMinorCompactionSTCSDisabled() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY)  WITH compaction = {'class':'SizeTieredCompactionStrategy', 'min_threshold':2, 'enabled':false};");
        assertFalse(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        execute("insert into %s (id) values ('1')");
        flush();
        execute("insert into %s (id) values ('1')");
        flush();
        waitForMinor(KEYSPACE, currentTable(), SLEEP_TIME, false);
    }

    @Test
    public void testTriggerMinorCompactionSTCSNodetoolEnabled() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY)  WITH compaction = {'class':'SizeTieredCompactionStrategy', 'min_threshold':2, 'enabled':false};");
        assertFalse(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        getCurrentColumnFamilyStore().enableAutoCompaction();
        assertTrue(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());

        // Alter keyspace replication settings to force compaction strategy reload and check strategy is still enabled
        execute("alter keyspace "+keyspace()+" with replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 3 }");
        assertTrue(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());

        execute("insert into %s (id) values ('1')");
        flush();
        execute("insert into %s (id) values ('1')");
        flush();
        waitForMinor(KEYSPACE, currentTable(), SLEEP_TIME, true);
    }

    @Test
    public void testTriggerNoMinorCompactionSTCSNodetoolDisabled() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY)  WITH compaction = {'class':'SizeTieredCompactionStrategy', 'min_threshold':2, 'enabled':true};");
        assertTrue(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        getCurrentColumnFamilyStore().disableAutoCompaction();
        assertFalse(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        execute("insert into %s (id) values ('1')");
        flush();
        execute("insert into %s (id) values ('1')");
        flush();
        waitForMinor(KEYSPACE, currentTable(), SLEEP_TIME, false);
    }

    @Test
    public void testTriggerNoMinorCompactionSTCSAlterTable() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY)  WITH compaction = {'class':'SizeTieredCompactionStrategy', 'min_threshold':2, 'enabled':true};");
        assertTrue(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        execute("ALTER TABLE %s WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
        assertFalse(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        execute("insert into %s (id) values ('1')");
        flush();
        execute("insert into %s (id) values ('1')");
        flush();
        waitForMinor(KEYSPACE, currentTable(), SLEEP_TIME, false);
    }

    @Test
    public void testAlterTableWhileCompactionsArePaused()
    {
        testAlterTableWhileCompactionsArePaused("'class': 'SizeTieredCompactionStrategy', 'min_threshold': '%d'");
        testAlterTableWhileCompactionsArePaused("'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T%d'");
    }

    /**
     * A change of the compaction strategy between the two kinds of containers while an operation runs with compactions
     * disabled leaves compaction paused until the operation ends, and enabled after it.
     */
    @Test
    public void testSwitchStrategyWhileCompactionsArePaused()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        alterTableWithCompactionsDisabled(cfs, "'class': 'UnifiedCompactionStrategy'");
        assertTrue(cfs.getCompactionStrategyContainer() instanceof UnifiedCompactionContainer);
        assertTrue(cfs.getCompactionStrategyContainer().isEnabled());

        alterTableWithCompactionsDisabled(cfs, "'class': 'SizeTieredCompactionStrategy'");
        assertTrue(cfs.getCompactionStrategyContainer() instanceof CompactionStrategyManager);
        assertTrue(cfs.getCompactionStrategyContainer().isEnabled());
    }

    /**
     * A change of the compaction parameters while an operation runs with compactions disabled leaves compaction as it
     * was before: enabled, disabled by an operator, or enabled by an operator on a table whose parameters disable it.
     */
    private void testAlterTableWhileCompactionsArePaused(String compactionFormat)
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY) WITH compaction = {" + String.format(compactionFormat, 4) + '}');
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        alterTableWithCompactionsDisabled(cfs, String.format(compactionFormat, 2));
        assertTrue(cfs.getCompactionStrategyContainer().isEnabled());

        cfs.disableAutoCompaction();
        alterTableWithCompactionsDisabled(cfs, String.format(compactionFormat, 8));
        assertFalse(cfs.getCompactionStrategyContainer().isEnabled());

        alterTable("ALTER TABLE %s WITH compaction = {" + String.format(compactionFormat, 4) + ", 'enabled': false}");
        cfs.enableAutoCompaction();
        alterTableWithCompactionsDisabled(cfs, String.format(compactionFormat, 2) + ", 'enabled': false");
        assertTrue(cfs.getCompactionStrategyContainer().isEnabled());
    }

    /**
     * An operation with compactions disabled that ends while a reload replaces the paused container leaves the
     * replacement active.
     */
    @Test
    public void testResumeDuringReplacementOfPausedContainer() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithTestCompactionClass();
        CountDownLatch inShutdown = new CountDownLatch(1);
        // the reload goes on once the end of the operation waits for it
        blockFirstShutdown(cfs, inShutdown, Thread.currentThread());

        FutureTask<Void> reload = setCompactionParametersAsync(cfs, ImmutableMap.of("class", "UnifiedCompactionStrategy"));
        Boolean ran = cfs.runWithCompactionsDisabled(() -> {
                                                         new Thread(reload).start();
                                                         assertTrue(inShutdown.await(1, TimeUnit.MINUTES));
                                                         return true;
                                                     },
                                                     OperationType.P0,
                                                     false,
                                                     false,
                                                     TableOperation.StopTrigger.UNIT_TESTS);
        assertEquals(Boolean.TRUE, ran);
        reload.get(1, TimeUnit.MINUTES);

        assertTrue(cfs.getCompactionStrategyContainer() instanceof UnifiedCompactionContainer);
        assertTrue(cfs.getCompactionStrategyContainer().isActive());
        assertTrue(cfs.getCompactionStrategyContainer().isEnabled());
    }

    /**
     * An operation with compactions disabled that starts while a reload replaces the container pauses the replacement
     * until it ends.
     */
    @Test
    public void testPauseDuringReplacementOfContainer() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithTestCompactionClass();
        CountDownLatch inShutdown = new CountDownLatch(1);
        // the reload goes on once the start of the operation waits for it
        blockFirstShutdown(cfs, inShutdown, Thread.currentThread());

        FutureTask<Void> reload = setCompactionParametersAsync(cfs, ImmutableMap.of("class", "UnifiedCompactionStrategy"));
        new Thread(reload).start();
        assertTrue(inShutdown.await(1, TimeUnit.MINUTES));
        Boolean ran = cfs.runWithCompactionsDisabled(() -> {
                                                         reload.get(1, TimeUnit.MINUTES);
                                                         assertTrue(cfs.getCompactionStrategyContainer() instanceof UnifiedCompactionContainer);
                                                         assertFalse(cfs.getCompactionStrategyContainer().isActive());
                                                         return true;
                                                     },
                                                     OperationType.P0,
                                                     false,
                                                     false,
                                                     TableOperation.StopTrigger.UNIT_TESTS);
        assertEquals(Boolean.TRUE, ran);

        assertTrue(cfs.getCompactionStrategyContainer().isActive());
        assertTrue(cfs.getCompactionStrategyContainer().isEnabled());
    }

    /**
     * Two concurrent reloads that replace the container leave the last replacement active.
     */
    @Test
    public void testConcurrentReplacementsOfContainer() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithTestCompactionClass();
        CountDownLatch inShutdown = new CountDownLatch(1);
        CountDownLatch firstReloadDone = new CountDownLatch(1);
        FutureTask<Void> first = new FutureTask<>(() -> {
            try
            {
                cfs.setCompactionParameters(ImmutableMap.of("class", "UnifiedCompactionStrategy", "scaling_parameters", "T4"));
            }
            finally
            {
                firstReloadDone.countDown();
            }
        }, null);
        FutureTask<Void> second = setCompactionParametersAsync(cfs, ImmutableMap.of("class", "UnifiedCompactionStrategy", "scaling_parameters", "T8"));
        Thread secondThread = new Thread(second);
        AtomicInteger shutdowns = new AtomicInteger();
        ((TestCompactionClass) cfs.getCompactionStrategyContainer().getStrategies().get(0)).onShutdown = () -> {
            if (shutdowns.incrementAndGet() == 1)
            {
                // the first reload goes on once the second waits for it
                inShutdown.countDown();
                awaitWaitingForCurrentThread(secondThread);
            }
            else
            {
                // a later shutdown of the same strategy waits until the first reload ends
                assertTrue(Uninterruptibles.awaitUninterruptibly(firstReloadDone, 1, TimeUnit.MINUTES));
            }
        };

        new Thread(first).start();
        assertTrue(inShutdown.await(1, TimeUnit.MINUTES));
        secondThread.start();
        first.get(1, TimeUnit.MINUTES);
        second.get(1, TimeUnit.MINUTES);

        assertTrue(cfs.getCompactionStrategyContainer() instanceof UnifiedCompactionContainer);
        assertTrue(cfs.getCompactionStrategyContainer().isActive());
        assertTrue(cfs.getCompactionStrategyContainer().isEnabled());
    }

    /**
     * A reload after one that failed once it had shut the container down leaves the replacement active.
     */
    @Test
    public void testReloadAfterFailedReplacement()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY) WITH compaction = {'class': 'UnifiedCompactionStrategy'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Assertions.assertThatThrownBy(() -> cfs.setCompactionParametersJson("{\"class\": \"UnifiedCompactionStrategy\", \"base_shard_count\": null}"))
                  .isInstanceOf(IllegalArgumentException.class);

        cfs.setCompactionParameters(ImmutableMap.of("class", "UnifiedCompactionStrategy"));
        assertTrue(cfs.getCompactionStrategyContainer().isActive());
        assertTrue(cfs.getCompactionStrategyContainer().isEnabled());
    }

    private ColumnFamilyStore createTableWithTestCompactionClass()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY) WITH compaction = {'class': 'TestCompactionClass'}");
        return getCurrentColumnFamilyStore();
    }

    /**
     * Holds the first shutdown of the table's first strategy until the waiter waits for a lock or a monitor that the
     * shutting down thread holds.
     */
    private static void blockFirstShutdown(ColumnFamilyStore cfs, CountDownLatch inShutdown, Thread waiter)
    {
        AtomicBoolean blocked = new AtomicBoolean();
        ((TestCompactionClass) cfs.getCompactionStrategyContainer().getStrategies().get(0)).onShutdown = () -> {
            if (blocked.compareAndSet(false, true))
            {
                inShutdown.countDown();
                awaitWaitingForCurrentThread(waiter);
            }
        };
    }

    private static void awaitWaitingForCurrentThread(Thread thread)
    {
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        Long owner = Thread.currentThread().getId();
        Util.spinAssertEquals(owner, () -> {
            ThreadInfo info = threads.getThreadInfo(thread.getId());
            return info == null ? null : info.getLockOwnerId();
        }, 60);
    }

    private static FutureTask<Void> setCompactionParametersAsync(ColumnFamilyStore cfs, Map<String, String> options)
    {
        return new FutureTask<>(() -> cfs.setCompactionParameters(options), null);
    }

    private void alterTableWithCompactionsDisabled(ColumnFamilyStore cfs, String compaction)
    {
        Boolean altered = cfs.runWithCompactionsDisabled(() -> {
                                                             alterTable("ALTER TABLE %s WITH compaction = {" + compaction + '}');
                                                             // still paused until the operation ends
                                                             assertFalse(cfs.getCompactionStrategyContainer().isActive());
                                                             assertFalse(cfs.getCompactionStrategyContainer().isEnabled());
                                                             return true;
                                                         },
                                                         OperationType.P0,
                                                         false,
                                                         false,
                                                         TableOperation.StopTrigger.UNIT_TESTS);
        assertEquals(Boolean.TRUE, altered);
    }

    @Test
    public void testTriggerMinorCompactionSTCSAlterTable() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY)  WITH compaction = {'class':'SizeTieredCompactionStrategy', 'min_threshold':2, 'enabled':false};");
        assertFalse(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        execute("ALTER TABLE %s WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'min_threshold': 2, 'enabled': true}");
        assertTrue(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        execute("insert into %s (id) values ('1')");
        flush();
        execute("insert into %s (id) values ('1')");
        flush();
        waitForMinor(KEYSPACE, currentTable(), SLEEP_TIME, true);
    }

    @Test
    public void testSetLocalCompactionStrategySTCS() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY)");
        testSetLocalCompactionStrategy(SizeTieredCompactionStrategy.class);
    }

    @Test
    public void testSetLocalCompactionStrategyUCS() throws Throwable
    {
        testSetLocalCompactionStrategy(UnifiedCompactionStrategy.class);
    }

    private void testSetLocalCompactionStrategy(Class<? extends CompactionStrategy> strategy) throws Throwable
    {
        createTable(String.format("CREATE TABLE %%s (id text PRIMARY KEY) with compaction = {'class': '%s'}", strategy.getSimpleName()));
        Map<String, String> localOptions = new HashMap<>();
        localOptions.put("class", "SizeTieredCompactionStrategy");
        getCurrentColumnFamilyStore().setCompactionParameters(localOptions);
        assertTrue(verifyStrategies(getCurrentColumnFamilyStore().getCompactionStrategyContainer(), SizeTieredCompactionStrategy.class));
        // Invalidate disk boundaries to ensure that boundary invalidation will not cause the old strategy to be reloaded
        getCurrentColumnFamilyStore().invalidateLocalRangesAndDiskBoundaries();
        // altering something non-compaction related
        execute("ALTER TABLE %s WITH gc_grace_seconds = 1000");
        // should keep the local compaction strat
        assertTrue(verifyStrategies(getCurrentColumnFamilyStore().getCompactionStrategyContainer(), SizeTieredCompactionStrategy.class));
        // Alter keyspace replication settings to force compaction strategy reload
        execute("alter keyspace "+keyspace()+" with replication = { 'class' : 'SimpleStrategy', 'replication_factor' : 3 }");
        // should keep the local compaction strat
        assertTrue(verifyStrategies(getCurrentColumnFamilyStore().getCompactionStrategyContainer(), SizeTieredCompactionStrategy.class));
        // altering a compaction option
        execute("ALTER TABLE %s WITH compaction = {'class':'SizeTieredCompactionStrategy', 'min_threshold': 3}");
        // will use the new option
        assertTrue(verifyStrategies(getCurrentColumnFamilyStore().getCompactionStrategyContainer(), SizeTieredCompactionStrategy.class));
    }

    @Test
    public void testSetLocalCompactionStrategyDisable() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY)");
        Map<String, String> localOptions = new HashMap<>();
        localOptions.put("class", "SizeTieredCompactionStrategy");
        localOptions.put("enabled", "false");
        getCurrentColumnFamilyStore().setCompactionParameters(localOptions);
        assertFalse(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
        localOptions.clear();
        localOptions.put("class", "SizeTieredCompactionStrategy");
        // localOptions.put("enabled", "true"); - this is default!
        getCurrentColumnFamilyStore().setCompactionParameters(localOptions);
        assertTrue(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
    }

    @Test
    public void testSetLocalCompactionStrategyEnable() throws Throwable
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY)");
        Map<String, String> localOptions = new HashMap<>();
        localOptions.put("class", "LeveledCompactionStrategy");

        getCurrentColumnFamilyStore().disableAutoCompaction();
        assertFalse(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());

        getCurrentColumnFamilyStore().setCompactionParameters(localOptions);
        assertTrue(getCurrentColumnFamilyStore().getCompactionStrategyContainer().isEnabled());
    }

    @Test(expected = IllegalArgumentException.class)
    public void testBadLocalCompactionStrategyOptions()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY)");
        Map<String, String> localOptions = new HashMap<>();
        localOptions.put("class","SizeTieredCompactionStrategy");
        localOptions.put("sstable_size_in_mb","1234"); // not for STCS
        getCurrentColumnFamilyStore().setCompactionParameters(localOptions);
    }

    @Test
    public void testPerCFSNeverPurgeTombstonesCell() throws Throwable
    {
        testPerCFSNeverPurgeTombstonesHelper(true);
    }

    @Test
    public void testPerCFSNeverPurgeTombstones() throws Throwable
    {
        testPerCFSNeverPurgeTombstonesHelper(false);
    }

    @Test
    public void testCompactionInvalidRTs() throws Throwable
    {
        // set the corruptedTombstoneStrategy to exception since these tests require it - if someone changed the default
        // in test/conf/cassandra.yaml they would start failing
        DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.exception);
        String cfsName = "invalid_range_tombstone_compaction";
        prepareTable(cfsName);
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(cfsName);

//        // To generate the sstables with corrupted data, run this commented code in some pre-c14227 branch that allows for negative ldts
//        // write a range tombstone with negative local deletion time (LDTs are not set by user and should not be negative):
//        RangeTombstone rt = new RangeTombstone(Slice.ALL, DeletionTime.build(System.currentTimeMillis(), -1));
//        RowUpdateBuilder rub = new RowUpdateBuilder(cfs.metadata(), System.currentTimeMillis() * 1000, 22).clustering(33).addRangeTombstone(rt);
//        rub.build().apply();
//        flush();

        // Copy sstables back and reload them
        loadTestSStables(cfs, testSStablesDir);

        compactAndValidate(cfs);
        readAndValidate(true, cfs);
        readAndValidate(false, cfs);
    }

    @Test
    public void testCompactionInvalidTombstone() throws Throwable
    {
        // Set-up
        DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.exception);
        String cfsName = "invalid_tombstones";
        prepareTable(cfsName);
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(cfsName);

//        // To generate the sstables with corrupted data, run this commented code in some pre-c14227 branch that allows for negative ldts
//        // write a standard tombstone with negative local deletion time (LDTs are not set by user and should not be negative):
//        RowUpdateBuilder rub = new RowUpdateBuilder(cfs.metadata(), -1, System.currentTimeMillis() * 1000, 22).clustering(33).delete("b");
//        rub.build().apply();
//        flush();

//        // Store sstables for later use
//        StorageService.instance.forceKeyspaceFlush(cfs.keyspace.getName(), ColumnFamilyStore.FlushReason.UNIT_TESTS);
//        File ksDir = new File("test/data/negative-ldts-invalid-deletions-test/");
//        ksDir.tryCreateDirectories();
//        LegacySSTableTest.copySstablesFromTestData(cfs.name, ksDir, cfs.keyspace.getName());

        // Copy sstables back and reload them
        loadTestSStables(cfs, testSStablesDir);

        // Verify
        compactAndValidate(cfs);
        readAndValidate(true, cfs);
        readAndValidate(false, cfs);
    }

    @Test
    public void testCompactionInvalidPartitionDeletion() throws Throwable
    {
        DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.exception);
        String cfsName = "invalid_partition_deletion";
        prepareTable(cfsName);
        // write a partition deletion with negative local deletion time (LDTs are not set by user and should not be negative)::
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(cfsName);

//        // To generate the sstables with corrupted data, run this commented code in some pre-c14227 branch that allows for negative ldts
//        PartitionUpdate pu = PartitionUpdate.simpleBuilder(cfs.metadata(), 22).nowInSec(-1).delete().build();
//        new Mutation(pu).apply();
//        flush();
//
//        // Store sstables for later use
//        StorageService.instance.forceKeyspaceFlush(cfs.keyspace.getName(), ColumnFamilyStore.FlushReason.UNIT_TESTS);
//        File ksDir = new File("test/data/negative-ldts-invalid-deletions-test/");
//        ksDir.tryCreateDirectories();
//        LegacySSTableTest.copySstablesFromTestData(cfs.name, ksDir, cfs.keyspace.getName());

        // Copy sstables back and reload them
        loadTestSStables(cfs, testSStablesDir);

        // Verify
        compactAndValidate(cfs);
        readAndValidate(true, cfs);
        readAndValidate(false, cfs);
    }

    @Test
    public void testCompactionInvalidRowDeletion() throws Throwable
    {
        DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.exception);
        prepare();
        // write a row deletion with negative local deletion time (LDTs are not set by user and should not be negative):
        RowUpdateBuilder.deleteRowAt(getCurrentColumnFamilyStore().metadata(), System.currentTimeMillis() * 1000, -1, 22, 33).apply();
        flush();
        compactAndValidate();
        readAndValidate(true);
        readAndValidate(false);
    }

    private void prepareTable(String table) throws Throwable
    {
        schemaChange(String.format("CREATE TABLE %s.%s (id int, id2 int, b text, primary key (id, id2))", KEYSPACE, table));
        for (int i = 0; i < 2; i++)
            execute(String.format("INSERT INTO %s.%s (id, id2, b) VALUES (?, ?, ?)", KEYSPACE, table), i, i, String.valueOf(i));
    }

    private void prepare() throws Throwable
    {
        createTable("CREATE TABLE %s (id int, id2 int, b text, primary key (id, id2))");
        for (int i = 0; i < 2; i++)
            execute("INSERT INTO %s (id, id2, b) VALUES (?, ?, ?)", i, i, String.valueOf(i));
    }

    @Test
    public void testIndexedReaderRowDeletion() throws Throwable
    {
        // write enough data to make sure we use an IndexedReader when doing a read, and make sure it fails when reading a corrupt row deletion
        DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.exception);
        int maxSizePre = DatabaseDescriptor.getColumnIndexSizeInKiB();
        DatabaseDescriptor.setColumnIndexSizeInKiB(1024);
        prepareWide();
        RowUpdateBuilder.deleteRowAt(getCurrentColumnFamilyStore().metadata(), System.currentTimeMillis() * 1000, -1, 22, 33).apply();
        flush();
        readAndValidate(true);
        readAndValidate(false);
        DatabaseDescriptor.setColumnIndexSizeInKiB(maxSizePre);
    }

    @Test
    public void testIndexedReaderTombstone() throws Throwable
    {
        // write enough data to make sure we use an IndexedReader when doing a read, and make sure it fails when reading a corrupt standard tombstone
        DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.exception);
        int maxSizePre = DatabaseDescriptor.getColumnIndexSizeInKiB();
        DatabaseDescriptor.setColumnIndexSizeInKiB(1024);
        prepareWide();

        Assertions.assertThatThrownBy(() -> {
            new RowUpdateBuilder(getCurrentColumnFamilyStore().metadata(),
                                 -1,
                                 System.currentTimeMillis() * 1000,
                                 22).clustering(33).delete("b");
        }).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("out of range");

        DatabaseDescriptor.setColumnIndexSizeInKiB(maxSizePre);
    }

    @Test
    public void testIndexedReaderRT() throws Throwable
    {
        // write enough data to make sure we use an IndexedReader when doing a read, and make sure it fails when reading a corrupt range tombstone
        DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.exception);
        final int maxSizePreKiB = DatabaseDescriptor.getColumnIndexSizeInKiB();
        DatabaseDescriptor.setColumnIndexSizeInKiB(1024);

        String cfsName = "invalid_range_tombstone_reader";
        prepareWide(cfsName);
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(cfsName);

//      // To generate the sstables with corrupted data, run this commented code in some pre-c14227 branch that allows for negative ldts
//      prepareWide(cfsName);
//      RangeTombstone rt = new RangeTombstone(Slice.ALL, DeletionTime.build(System.currentTimeMillis(), -1));
//      RowUpdateBuilder rub = new RowUpdateBuilder(cfs.metadata(), System.currentTimeMillis() * 1000, 22).clustering(33).addRangeTombstone(rt);
//      rub.build().apply();
//      flush();
//
//      // Store sstables for later use
//      StorageService.instance.forceKeyspaceFlush(cfs.keyspace.getName(), ColumnFamilyStore.FlushReason.UNIT_TESTS);
//      File ksDir = new File("test/data/negative-ldts-invalid-deletions-test/");
//      ksDir.tryCreateDirectories();
//      LegacySSTableTest.copySstablesFromTestData(cfs.name, ksDir, cfs.keyspace.getName());

        // Copy sstables back and reload them
        loadTestSStables(cfs, testSStablesDir);

        readAndValidate(true, cfs);
        readAndValidate(false, cfs);
        DatabaseDescriptor.setColumnIndexSizeInKiB(maxSizePreKiB);
    }


    @Test
    public void testLCSThresholdParams() throws Throwable
    {
        createTable("create table %s (id int, id2 int, t blob, primary key (id, id2)) with compaction = {'class':'LeveledCompactionStrategy', 'sstable_size_in_mb':'1', 'max_threshold':'60'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        byte [] b = new byte[100 * 1024];
        new Random().nextBytes(b);
        ByteBuffer value = ByteBuffer.wrap(b);
        for (int i = 0; i < 50; i++)
        {
            for (int j = 0; j < 10; j++)
            {
                execute("insert into %s (id, id2, t) values (?, ?, ?)", i, j, value);
            }
            Util.flush(cfs);
        }
        assertEquals(50, cfs.getLiveSSTables().size());
        LeveledCompactionStrategy lcs = (LeveledCompactionStrategy) ((CompactionStrategyManager) cfs.getCompactionStrategyContainer())
                                                                    .getUnrepairedUnsafe().first();
        Collection<AbstractCompactionTask> tasks = lcs.getNextBackgroundTasks(0);
        assertEquals(1, tasks.size());
        AbstractCompactionTask act = tasks.iterator().next();
        // we should be compacting all 50 sstables:
        assertEquals(50, act.transaction.originals().size());
        act.execute();
    }

    @Test
    public void testSTCSinL0() throws Throwable
    {
        createTable("create table %s (id int, id2 int, t blob, primary key (id, id2)) with compaction = {'class':'LeveledCompactionStrategy', 'sstable_size_in_mb':'1', 'max_threshold':'60'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        execute("insert into %s (id, id2, t) values (?, ?, ?)", 1,1,"L1");
        Util.flush(cfs);
        cfs.forceMajorCompaction();
        SSTableReader l1sstable = cfs.getLiveSSTables().iterator().next();
        assertEquals(1, l1sstable.getSSTableLevel());
        // now we have a single L1 sstable, create many L0 ones:
        byte [] b = new byte[100 * 1024];
        new Random().nextBytes(b);
        ByteBuffer value = ByteBuffer.wrap(b);
        for (int i = 0; i < 50; i++)
        {
            for (int j = 0; j < 10; j++)
            {
                execute("insert into %s (id, id2, t) values (?, ?, ?)", i, j, value);
            }
            Util.flush(cfs);
        }
        assertEquals(51, cfs.getLiveSSTables().size());

        // mark the L1 sstable as compacting to make sure we trigger STCS in L0:
        LifecycleTransaction txn = cfs.getTracker().tryModify(l1sstable, OperationType.COMPACTION);
        LeveledCompactionStrategy lcs = (LeveledCompactionStrategy) ((CompactionStrategyManager) cfs.getCompactionStrategyContainer())
                                                                    .getUnrepairedUnsafe()
                                                                    .first();
        Collection<AbstractCompactionTask> tasks = lcs.getNextBackgroundTasks(0);
        assertEquals(1, tasks.size());
        AbstractCompactionTask act = tasks.iterator().next();
        // note that max_threshold is 60 (more than the amount of L0 sstables), but MAX_COMPACTING_L0 is 32, which means we will trigger STCS with at most max_threshold sstables
        assertEquals(50, act.transaction.originals().size());
        assertEquals(0, ((LeveledCompactionTask)act).getLevel());
        assertTrue(act.transaction.originals().stream().allMatch(s -> s.getSSTableLevel() == 0));
        txn.abort(); // unmark the l1 sstable compacting
        act.execute();
    }

    @Test
    public void testABAReloadUCS()
    {
        testABAReload(UnifiedCompactionStrategy.class);
    }

    @Test
    public void testABAReloadSTCS()
    {
        testABAReload(SizeTieredCompactionStrategy.class);
    }

    @Test
    public void testABAReloadLCS()
    {
        testABAReload(LeveledCompactionStrategy.class);
    }

    @Test
    public void testAddVectorColumnReloadsUCS()
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, v int) WITH compaction = {'class':'UnifiedCompactionStrategy'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertFalse(ucsController(cfs).hasVectorType());
        alterTable("ALTER TABLE %s ADD vec vector<float, 3>");
        assertTrue(ucsController(cfs).hasVectorType());
        alterTable("ALTER TABLE %s DROP vec");
        assertFalse(ucsController(cfs).hasVectorType());
    }

    private static Controller ucsController(ColumnFamilyStore cfs)
    {
        return ((UnifiedCompactionStrategy) cfs.getCompactionStrategyContainer().getStrategies().get(0)).getController();
    }

    private void testABAReload(Class<? extends CompactionStrategy> strategyClass)
    {
        createTable(String.format("CREATE TABLE %%s (id text PRIMARY KEY) WITH compaction = {'class':'%s'};", strategyClass.getSimpleName()));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(strategyClass, cfs.getCompactionStrategyContainer().getCompactionParams().klass());
        alterTable("ALTER TABLE %s WITH compaction = {'class': 'TimeWindowCompactionStrategy'}");
        assertEquals(TimeWindowCompactionStrategy.class, cfs.getCompactionStrategyContainer().getCompactionParams().klass());
        alterTable(String.format("ALTER TABLE %%s WITH compaction = {'class': '%s'}", strategyClass.getSimpleName()));
        assertEquals(strategyClass, cfs.getCompactionStrategyContainer().getCompactionParams().klass());
    }

    @Test
    public void testWithSecondaryIndexUCS() throws Throwable
    {
        testWithSecondaryIndex(UnifiedCompactionStrategy.class);
    }

    @Test
    public void testWithSecondaryIndexSTCS() throws Throwable
    {
        testWithSecondaryIndex(SizeTieredCompactionStrategy.class);
    }

    @Test
    public void testWithSecondaryIndexLCS() throws Throwable
    {
        testWithSecondaryIndex(LeveledCompactionStrategy.class);
    }

    public void testWithSecondaryIndex(Class<? extends CompactionStrategy> strategyClass) throws Throwable
    {
        createTable(String.format("CREATE TABLE %%s (pk int, c int, s int static, v int, PRIMARY KEY(pk, c)) WITH compaction = {'class':'%s'};", strategyClass.getSimpleName()));
        createIndex("CREATE INDEX ON %s (v)");

        execute("INSERT INTO %s (pk, c, s, v) VALUES (?, ?, ?, ?)", 1, 1, 9, 1);
        execute("INSERT INTO %s (pk, c, s, v) VALUES (?, ?, ?, ?)", 1, 2, 9, 2);
        execute("INSERT INTO %s (pk, c, s, v) VALUES (?, ?, ?, ?)", 3, 1, 9, 1);
        execute("INSERT INTO %s (pk, c, s, v) VALUES (?, ?, ?, ?)", 4, 1, 9, 1);
        flush();

        compact();
    }

    @Test
    public void testAbortNotifications() throws Throwable
    {
        createTable("create table %s (id int primary key, x blob) with compaction = {'class':'LeveledCompactionStrategy', 'sstable_size_in_mb':1}");
        Random r = new Random();
        byte [] b = new byte[100 * 1024];
        for (int i = 0; i < 1000; i++)
        {
            r.nextBytes(b);
            execute("insert into %s (id, x) values (?, ?)", i, ByteBuffer.wrap(b));
        }
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        getCurrentColumnFamilyStore().disableAutoCompaction();
        for (int i = 0; i < 1000; i++)
        {
            r.nextBytes(b);
            execute("insert into %s (id, x) values (?, ?)", i, ByteBuffer.wrap(b));
        }
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        LeveledCompactionStrategy lcs = (LeveledCompactionStrategy) ((CompactionStrategyManager) getCurrentColumnFamilyStore().getCompactionStrategyContainer())
                                                                    .getUnrepairedUnsafe()
                                                                    .first();
        AbstractCompactionTask lcsTask;
        while (true)
        {
            Collection<AbstractCompactionTask> tasks = lcs.getNextBackgroundTasks(0);
            if (tasks.size() > 0)
            {
                lcsTask = tasks.iterator().next();
                lcsTask.execute(CompactionManager.instance.active);
                break;
            }
            Thread.sleep(1000);
        }
        // now all sstables are non-overlapping in L1 - we need them to be in L2:
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            lcs.removeSSTable(sstable);
            sstable.mutateLevelAndReload(2);
            lcs.addSSTable(sstable);
        }

        for (int i = 0; i < 1000; i++)
        {
            r.nextBytes(b);
            execute("insert into %s (id, x) values (?, ?)", i, ByteBuffer.wrap(b));
        }
        getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        // now we have a bunch of sstables in L2 and one in L0 - bump the L0 one to L1:
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            if (sstable.getSSTableLevel() == 0)
            {
                lcs.removeSSTable(sstable);
                sstable.mutateLevelAndReload(1);
                lcs.addSSTable(sstable);
            }
        }
        // at this point we have a single sstable in L1, and a bunch of sstables in L2 - a background compaction should
        // trigger an L1 -> L2 compaction which we abort after creating 5 sstables - this notifies LCS that MOVED_START
        // sstables have been removed.
        try
        {
            Collection<AbstractCompactionTask> tasks = lcs.getNextBackgroundTasks(0);
            assertEquals(1, tasks.size());
            AbstractCompactionTask task = new NotifyingCompactionTask(lcs, (LeveledCompactionTask) tasks.iterator().next());
            task.execute(CompactionManager.instance.active);
            fail("task should throw exception");
        }
        catch (Exception ignored)
        {
            // ignored
        }

        Collection<AbstractCompactionTask> tasks = lcs.getNextBackgroundTasks(0);
        assertEquals(1, tasks.size());
        lcsTask = tasks.iterator().next();
        lcsTask.transaction.abort();
    }

    private static class NotifyingCompactionTask extends LeveledCompactionTask
    {
        public NotifyingCompactionTask(LeveledCompactionStrategy lcs, LeveledCompactionTask task)
        {
            super(lcs, task.transaction, task.getLevel(), task.gcBefore, task.getLevel(), false);
        }

        @Override
        public CompactionAwareWriter getCompactionAwareWriter(CompactionRealm realm,
                                                              Directories directories,
                                                              Set<SSTableReader> nonExpiredSSTables)
        {
            return new MaxSSTableSizeWriter(realm, directories, transaction, nonExpiredSSTables, 1 << 20, 1)
            {
                int switchCount = 0;
                public SSTableWriter switchCompactionWriter(Directories.DataDirectory directory, DecoratedKey nextKey)
                {
                    switchCount++;
                    if (switchCount > 5)
                        throw new RuntimeException("Throw after a few sstables have had their starts moved");
                    return super.switchCompactionWriter(directory, nextKey);
                }
            };
        }
    }

    private void prepareWide() throws Throwable
    {
        createTable("CREATE TABLE %s (id int, id2 int, b text, primary key (id, id2))");
        for (int i = 0; i < 100; i++)
            execute("INSERT INTO %s (id, id2, b) VALUES (?, ?, ?)", 22, i, StringUtils.repeat("ABCDEFG", 10));
    }

    private void prepareWide(String table) throws Throwable
    {
        schemaChange(String.format("CREATE TABLE %s.%s (id int, id2 int, b text, primary key (id, id2))", KEYSPACE, table));
        for (int i = 0; i < 100; i++)
            execute(String.format("INSERT INTO %s.%s (id, id2, b) VALUES (?, ?, ?)", KEYSPACE, table), 22, i, StringUtils.repeat("ABCDEFG", 10));
    }

    private void compactAndValidate()
    {
        compactAndValidate(getCurrentColumnFamilyStore());
    }

    private void compactAndValidate(ColumnFamilyStore cfs)
    {
        boolean gotException = false;
        try
        {
            cfs.forceMajorCompaction();
        }
        catch(Throwable t)
        {
            gotException = true;
            Throwable cause = t;
            while (cause != null && !(cause instanceof MarshalException))
                cause = cause.getCause();
            if (cause == null) {
                t.printStackTrace();
            }
            assertNotNull(cause);
            MarshalException me = (MarshalException) cause;
            assertTrue(me.getMessage().contains(cfs.metadata.keyspace+"."+cfs.metadata.name));
            assertTrue(me.getMessage().contains("Key 22"));
        }
        assertTrue(gotException);
        assertSuspectAndReset(cfs.getLiveSSTables());
    }

    private void readAndValidate(boolean asc) throws Throwable
    {
        readAndValidate(asc, getCurrentColumnFamilyStore());
    }

    private void readAndValidate(boolean asc, ColumnFamilyStore cfs) throws Throwable
    {
        String kscf = cfs.getKeyspaceName() + "." + cfs.name;
        executeFormattedQuery("select * from " + kscf + " where id = 0 order by id2 "+(asc ? "ASC" : "DESC"));

        boolean gotException = false;
        try
        {
            for (UntypedResultSet.Row r : executeFormattedQuery("select * from " + kscf)) {}
        }
        catch (Throwable t)
        {
            assertTrue(t instanceof CorruptSSTableException);
            gotException = true;
            Throwable cause = t;
            while (cause != null && !(cause instanceof MarshalException))
                cause = cause.getCause();
            assertNotNull(cause);
            MarshalException me = (MarshalException) cause;
            assertTrue(me.getMessage().contains("Key 22"));
        }
        assertSuspectAndReset(cfs.getLiveSSTables());
        assertTrue(gotException);
        gotException = false;
        try
        {
            executeFormattedQuery("select * from " + kscf + " where id = 22 order by id2 "+(asc ? "ASC" : "DESC"));
        }
        catch (Throwable t)
        {
            assertTrue(t instanceof CorruptSSTableException);
            gotException = true;
            Throwable cause = t;
            while (cause != null && !(cause instanceof MarshalException))
                cause = cause.getCause();
            assertNotNull(cause);
            MarshalException me = (MarshalException) cause;
            assertTrue(me.getMessage().contains("Key 22"));
        }
        assertTrue(gotException);
        assertSuspectAndReset(cfs.getLiveSSTables());
    }

    public void testPerCFSNeverPurgeTombstonesHelper(boolean deletedCell) throws Throwable
    {
        createTable("CREATE TABLE %s (id int primary key, b text) with gc_grace_seconds = 0");
        for (int i = 0; i < 100; i++)
        {
            execute("INSERT INTO %s (id, b) VALUES (?, ?)", i, String.valueOf(i));
        }
        flush();

        assertTombstones(getCurrentColumnFamilyStore().getLiveSSTables().iterator().next(), false);
        if (deletedCell)
            execute("UPDATE %s SET b=null WHERE id = ?", 50);
        else
            execute("DELETE FROM %s WHERE id = ?", 50);
        getCurrentColumnFamilyStore().setNeverPurgeTombstones(false);
        flush();
        Thread.sleep(2000); // wait for gcgs to pass
        getCurrentColumnFamilyStore().forceMajorCompaction();
        assertTombstones(getCurrentColumnFamilyStore().getLiveSSTables().iterator().next(), false);
        if (deletedCell)
            execute("UPDATE %s SET b=null WHERE id = ?", 44);
        else
            execute("DELETE FROM %s WHERE id = ?", 44);
        getCurrentColumnFamilyStore().setNeverPurgeTombstones(true);
        flush();
        Thread.sleep(1100);
        getCurrentColumnFamilyStore().forceMajorCompaction();
        assertTombstones(getCurrentColumnFamilyStore().getLiveSSTables().iterator().next(), true);
        // disable it again and make sure the tombstone is gone:
        getCurrentColumnFamilyStore().setNeverPurgeTombstones(false);
        getCurrentColumnFamilyStore().forceMajorCompaction();
        assertTombstones(getCurrentColumnFamilyStore().getLiveSSTables().iterator().next(), false);
        getCurrentColumnFamilyStore().truncateBlocking();
    }

    private void assertSuspectAndReset(Collection<SSTableReader> sstables)
    {
        assertFalse(sstables.isEmpty());
        for (SSTableReader sstable : sstables)
        {
            assertTrue(sstable.isMarkedSuspect());
            sstable.unmarkSuspect();
        }
    }

    private void assertTombstones(SSTableReader sstable, boolean expectTS)
    {
        boolean foundTombstone = false;
        try(ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator iter = scanner.next())
                {
                    if (!iter.partitionLevelDeletion().isLive())
                        foundTombstone = true;
                    while (iter.hasNext())
                    {
                        Unfiltered unfiltered = iter.next();
                        assertTrue(unfiltered instanceof Row);
                        for (Cell<?> c : ((Row)unfiltered).cells())
                        {
                            if (c.isTombstone())
                                foundTombstone = true;
                        }

                    }
                }
            }
        }
        assertEquals(expectTS, foundTombstone);
    }

     @Test(expected = IllegalArgumentException.class)
     public void testBadProvidesTombstoneOption()
     {
         createTable("CREATE TABLE %s (id text PRIMARY KEY)");
         Map<String, String> localOptions = new HashMap<>();
         localOptions.put("class","SizeTieredCompactionStrategy");
         localOptions.put("provide_overlapping_tombstones","IllegalValue");

         getCurrentColumnFamilyStore().setCompactionParameters(localOptions);
     }
     @Test
     public void testProvidesTombstoneOptionverifiation()
     {
         createTable("CREATE TABLE %s (id text PRIMARY KEY)");
         Map<String, String> localOptions = new HashMap<>();
         localOptions.put("class","SizeTieredCompactionStrategy");
         localOptions.put("provide_overlapping_tombstones","row");

         getCurrentColumnFamilyStore().setCompactionParameters(localOptions);
         assertEquals(CompactionParams.TombstoneOption.ROW, getCurrentColumnFamilyStore().getCompactionParams().tombstoneOption());
     }

    public boolean verifyStrategies(CompactionStrategyContainer strategyContainer, Class<? extends AbstractCompactionStrategy> expected)
    {
        boolean found = false;
        for (CompactionStrategy strategy : strategyContainer.getStrategies())
        {
            if (!strategy.getClass().equals(expected))
                return false;
            found = true;
        }
        return found;
    }

    private void waitForMinor(String keyspace, String cf, long maxWaitTime, boolean shouldFind) throws Throwable
    {
        long startTime = System.currentTimeMillis();
        while (System.currentTimeMillis() - startTime < maxWaitTime)
        {
            UntypedResultSet res = execute("SELECT * FROM system.compaction_history");
            for (UntypedResultSet.Row r : res)
            {
                if (r.getString("keyspace_name").equals(keyspace) && r.getString("columnfamily_name").equals(cf))
                    if (shouldFind)
                        return;
                    else
                        fail("Found minor compaction");
            }
            Thread.sleep(100);
        }
        if (shouldFind)
            fail("No minor compaction triggered in "+maxWaitTime+"ms");
    }

    @Test
    public void testNoDiskspace() throws Throwable
    {
        createTable("create table %s (id int primary key, i int) with compaction={'class':'SizeTieredCompactionStrategy'}");
        getCurrentColumnFamilyStore().disableAutoCompaction();
        for (int i = 0; i < 10; i++)
        {
            execute("insert into %s (id, i) values (?,?)", i, i);
            getCurrentColumnFamilyStore().forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        }
        // When we have an existing compaction with sstables of total size more than double the available space,
        // we should not be able to then run a major compaction
        AbstractTableOperation holder = holder(OperationType.COMPACTION, 2);
        try (NonThrowingCloseable c = CompactionManager.instance.active.onOperationStart(holder))
        {
            getCurrentColumnFamilyStore().forceMajorCompaction();
            fail("Exception expected");
        }
        catch (Exception ignored)
        {
            // expected
        }
        // don't block compactions if there is a huge validation
        holder = holder(OperationType.VALIDATION, 2);
        try (NonThrowingCloseable c = CompactionManager.instance.active.onOperationStart(holder))
        {
            getCurrentColumnFamilyStore().forceMajorCompaction();
        }

        // Should be able to run when the sstables in question are 90% of the total available space
        holder = holder(OperationType.COMPACTION, 0.9);
        try (NonThrowingCloseable c = CompactionManager.instance.active.onOperationStart(holder))
        {
            getCurrentColumnFamilyStore().forceMajorCompaction();
        }
    }

    private AbstractTableOperation holder(OperationType opType, double availableSpaceMultiplier)
    {
        AbstractTableOperation holder = new AbstractTableOperation()
        {
            public OperationProgress getProgress()
            {
                long availableSpace = 0;
                for (File f : getCurrentColumnFamilyStore().getDirectories().getCFDirectories())
                    availableSpace += PathUtils.tryGetSpace(f.toPath(), FileStore::getUsableSpace);

                Set<SSTableReader> liveSSTables = getCurrentColumnFamilyStore().getLiveSSTables();
                long totalDiskUsage = (long)(availableSpace * availableSpaceMultiplier);
                // Arbitrary compression ratio of 3.4
                long totalUncompressedSize = (long) ((double) totalDiskUsage * 3.4);
                return new OperationProgress(getCurrentColumnFamilyStore().metadata(),
                                             opType,
                                             +0,
                                             totalUncompressedSize,
                                             nextTimeUUID(),
                                             liveSSTables).withTotalCompressed(totalDiskUsage);
            }

            public boolean isGlobal()
            {
                return false;
            }

            // an operation the major compaction doesn't stop, whose disk space it counts
            public boolean shouldStop(Predicate<SSTableReader> predicate)
            {
                return false;
            }
        };
        return holder;
    }

    @Test
    public void testPeriodicCompactionsCall()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY) WITH compaction = {'class': 'TestCompactionClass'}");
        TestCompactionClass cs = (TestCompactionClass) getCurrentColumnFamilyStore().getCompactionStrategyContainer().getStrategies().get(0);
        int prCount = cs.periodicReportsCalled;
        CompactionManager.periodicReports();
        assertTrue(cs.periodicReportsCalled > prCount);
    }

    @Test
    public void testScrubSplitsAtUCSShards() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (int k = 0; k < 100; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, k);
        flush();
        assertEquals(1, cfs.getLiveSSTables().size());

        execute("ALTER TABLE %s WITH compaction = {'class': 'UnifiedCompactionStrategy', 'base_shard_count': '4', 'min_sstable_size': '0B'}");
        cfs.disableAutoCompaction();
        assertEquals(CompactionManager.AllSSTableOpStatus.SUCCESSFUL, cfs.scrub(true, IScrubber.options().checkData().build(), 1));

        assertEquals(4, cfs.getLiveSSTables().size());
        assertEquals(100, execute("SELECT * FROM %s").size());
        assertTrue(CompactionManager.instance.active.getScheduledTasks().stream().noneMatch(task -> task.affectsAny(cfs, sstable -> true)));
    }

    @Test
    public void testSnapshotBeforeParallelMajorCompaction() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'base_shard_count': '8', 'min_sstable_size': '0B'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        boolean snapshotBeforeCompaction = DatabaseDescriptor.getRawConfig().snapshot_before_compaction;
        try
        {
            for (int i = 0; i < 4; i++)
            {
                for (int k = 0; k < 2000; k++)
                    execute("INSERT INTO %s (k, v) VALUES (?, ?)", i * 2000 + k, i);
                flush();
            }
            Set<SSTableReader> before = cfs.getLiveSSTables();

            DatabaseDescriptor.getRawConfig().snapshot_before_compaction = true;
            cfs.forceMajorCompaction(true, 8);

            assertTrue(Collections.disjoint(before, cfs.getLiveSSTables()));
            // one snapshot per task
            List<String> snapshots = SnapshotManager.instance.getSnapshots(s -> s.getKeyspaceName().equals(KEYSPACE) && s.getTableName().equals(cfs.name))
                                                             .stream()
                                                             .map(s -> s.getTag())
                                                             .collect(Collectors.toList());
            assertTrue(snapshots.size() > 1);
            assertTrue(snapshots.toString(), snapshots.stream().allMatch(tag -> tag.matches("\\d+-compact-[0-9a-f-]{36}")));
            assertEquals(8000, execute("SELECT * FROM %s").size());
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().snapshot_before_compaction = snapshotBeforeCompaction;
            SnapshotManager.instance.clearAllSnapshots(KEYSPACE, cfs.name);
        }
    }

    /**
     * A table whose periodic compaction report fails doesn't stop the reports of the other tables.
     */
    @Test
    public void testPeriodicCompactionsCallAfterFailingReport()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY) WITH compaction = {'class': 'TestCompactionClass'}");
        ColumnFamilyStore first = getCurrentColumnFamilyStore();
        createTable("CREATE TABLE %s (pk int PRIMARY KEY) WITH compaction = {'class': 'TestCompactionClass'}");
        ColumnFamilyStore second = getCurrentColumnFamilyStore();

        // the report of the table reported first fails, and the other table is still reported after it
        Thread testThread = Thread.currentThread();
        AtomicBoolean failed = new AtomicBoolean();
        AtomicBoolean reportedAfterFailure = new AtomicBoolean();
        for (ColumnFamilyStore cfs : Arrays.asList(first, second))
        {
            for (CompactionStrategy strategy : cfs.getCompactionStrategyContainer().getStrategies())
            {
                ((TestCompactionClass) strategy).onPeriodicReport = () -> {
                    if (Thread.currentThread() != testThread)
                        return;
                    if (failed.compareAndSet(false, true))
                        throw new RuntimeException("Report failure");
                    reportedAfterFailure.set(true);
                };
            }
        }

        CompactionManager.periodicReports();
        assertTrue(failed.get());
        assertTrue(reportedAfterFailure.get());
    }

    private void loadTestSStables(ColumnFamilyStore cfs, File ksDir) throws IOException
    {
        Keyspace.open(cfs.getKeyspaceName()).getColumnFamilyStore(cfs.name).truncateBlocking();
        // truncate deletes the flushed sstables asynchronously; loadNewSSTables() must not find them half-deleted
        LifecycleTransaction.waitForDeletions();
        for (File cfDir : cfs.getDirectories().getCFDirectories())
        {
            File tableDir = new File(ksDir, cfs.name);
            Assert.assertTrue("The table directory " + tableDir + " was not found", tableDir.isDirectory());
            for (File file : tableDir.tryList())
                LegacySSTableTest.copyFileToDir(file, cfDir);
        }
        cfs.loadNewSSTables();
    }
}
