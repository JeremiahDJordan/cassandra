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
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import com.google.common.collect.ImmutableList;

import org.junit.After;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.db.ColumnFamilyStore.FlushReason.UNIT_TESTS;
import static org.mockito.ArgumentMatchers.any;

public class LegacyAbstractCompactionStrategyTest
{
    private static final String KEYSPACE1 = "Keyspace1";
    private static final String LCS_TABLE = "LCS_TABLE";
    private static final String STCS_TABLE = "STCS_TABLE";
    private static final String DTCS_TABLE = "DTCS_TABLE";
    private static final String TWCS_TABLE = "TWCS_TABLE";

    @BeforeClass
    public static void loadData() throws ConfigurationException
    {
        Map<String, String> stcsOptions = new HashMap<>();
        stcsOptions.put("tombstone_compaction_interval", "1");

        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE1,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE1, LCS_TABLE)
                                                .compaction(CompactionParams.lcs(Collections.emptyMap())),
                                    SchemaLoader.standardCFMD(KEYSPACE1, STCS_TABLE)
                                                .compaction(CompactionParams.stcs(Collections.emptyMap())),
                                    SchemaLoader.standardCFMD(KEYSPACE1, DTCS_TABLE)
                                                .compaction(CompactionParams.create(DateTieredCompactionStrategy.class, Collections.emptyMap())),
                                    SchemaLoader.standardCFMD(KEYSPACE1, TWCS_TABLE)
                                                .compaction(CompactionParams.create(TimeWindowCompactionStrategy.class, Collections.emptyMap())));
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(LCS_TABLE).disableAutoCompaction();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(STCS_TABLE).disableAutoCompaction();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(DTCS_TABLE).disableAutoCompaction();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(TWCS_TABLE).disableAutoCompaction();
    }

    @After
    public void tearDown()
    {

        Keyspace.open(KEYSPACE1).getColumnFamilyStore(LCS_TABLE).truncateBlocking();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(STCS_TABLE).truncateBlocking();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(DTCS_TABLE).truncateBlocking();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(TWCS_TABLE).truncateBlocking();
    }

    @Test(timeout=30000)
    public void testGetNextBackgroundTaskDoesNotBlockLCS()
    {
        testGetNextBackgroundTaskDoesNotBlock(LCS_TABLE);
    }

    @Test(timeout=30000)
    public void testGetNextBackgroundTaskDoesNotBlockSTCS()
    {
        testGetNextBackgroundTaskDoesNotBlock(STCS_TABLE);
    }

    @Test(timeout=30000)
    public void testGetNextBackgroundTaskDoesNotBlockDTCS()
    {
        testGetNextBackgroundTaskDoesNotBlock(DTCS_TABLE);
    }

    @Test(timeout=30000)
    public void testGetNextBackgroundTaskDoesNotBlockTWCS()
    {
        testGetNextBackgroundTaskDoesNotBlock(TWCS_TABLE);
    }

    public void testGetNextBackgroundTaskDoesNotBlock(String table)
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(table);
        CompactionStrategy strategy = cfs.getCompactionStrategyContainer()
                                         .getStrategies(false, null)
                                         .get(0);

        // Add 4 sstables
        for (int i = 1; i <= 4; i++)
        {
            insertKeyAndFlush(table, i);
        }

        // Check they are returned on the next background task
        Collection<AbstractCompactionTask> tasks = strategy.getNextBackgroundTasks(FBUtilities.nowInSeconds());
        Assert.assertEquals(1, tasks.size());
        AbstractCompactionTask task = tasks.iterator().next();
        Assert.assertNotNull(task);
        try (var txn = task.transaction)
        {
            Assert.assertEquals(cfs.getLiveSSTables(), txn.originals());
        }

        // now remove sstables on the tracker, to simulate a concurrent transaction
        cfs.getTracker().removeUnsafe(cfs.getLiveSSTables());

        // verify the compaction strategy will return null
        Assert.assertTrue(strategy.getNextBackgroundTasks(FBUtilities.nowInSeconds()).isEmpty());
    }

    @Test(timeout=30000)
    public void testGetNextBackgroundTaskWithoutTransactionLCS()
    {
        testGetNextBackgroundTaskWithoutTransaction(LCS_TABLE, factory -> new LeveledCompactionStrategy(factory, Collections.emptyMap()));
    }

    @Test(timeout=30000)
    public void testGetNextBackgroundTaskWithoutTransactionSTCS()
    {
        testGetNextBackgroundTaskWithoutTransaction(STCS_TABLE, factory -> new SizeTieredCompactionStrategy(factory, Collections.emptyMap()));
    }

    @Test(timeout=30000)
    public void testGetNextBackgroundTaskWithoutTransactionTWCS()
    {
        testGetNextBackgroundTaskWithoutTransaction(TWCS_TABLE, factory -> new TimeWindowCompactionStrategy(factory, Collections.emptyMap()));
    }

    /**
     * The strategy can never acquire the sstables that it picks.
     */
    private void testGetNextBackgroundTaskWithoutTransaction(String table, Function<CompactionStrategyFactory, LegacyAbstractCompactionStrategy> create)
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(table);
        for (int i = 1; i <= 4; i++)
            insertKeyAndFlush(table, i);

        CompactionRealm realm = Mockito.mock(CompactionRealm.class, AdditionalAnswers.delegatesTo(cfs));
        Mockito.doReturn(null).when(realm).tryModify(any(), any(), any());
        LegacyAbstractCompactionStrategy strategy = create.apply(new CompactionStrategyFactory(realm));
        strategy.addSSTables(ImmutableList.copyOf(cfs.getLiveSSTables()));

        Assert.assertTrue(strategy.getNextBackgroundTasks(FBUtilities.nowInSeconds()).isEmpty());
        Mockito.verify(realm, Mockito.atLeastOnce()).tryModify(any(), any(), any());
    }

    @Test(timeout=30000)
    public void testReloadBeforeSSTableIsUnmarkedCompactingLCS()
    {
        testReloadBeforeSSTableIsUnmarkedCompacting(LCS_TABLE);
    }

    @Test(timeout=30000)
    public void testReloadBeforeSSTableIsUnmarkedCompactingSTCS()
    {
        testReloadBeforeSSTableIsUnmarkedCompacting(STCS_TABLE);
    }

    @Test(timeout=30000)
    public void testReloadBeforeSSTableIsUnmarkedCompactingDTCS()
    {
        testReloadBeforeSSTableIsUnmarkedCompacting(DTCS_TABLE);
    }

    @Test(timeout=30000)
    public void testReloadBeforeSSTableIsUnmarkedCompactingTWCS()
    {
        testReloadBeforeSSTableIsUnmarkedCompacting(TWCS_TABLE);
    }

    /**
     * The strategies are reloaded when a transaction has announced a new instance of an sstable, but still has the
     * sstable marked as compacting.
     */
    private void testReloadBeforeSSTableIsUnmarkedCompacting(String table)
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(table);
        for (int i = 1; i <= 4; i++)
            insertKeyAndFlush(table, i);

        for (boolean major : new boolean[]{ false, true })
        {
            INotificationConsumer reload = (notification, sender) -> cfs.setCompactionParameters(cfs.getCompactionParameters());
            cfs.getTracker().subscribe(reload);
            SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
            try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstable, OperationType.COMPACTION))
            {
                txn.update(sstable.cloneWithRestoredStart(sstable.first), true);
                txn.finish();
            }
            finally
            {
                cfs.getTracker().unsubscribe(reload);
                cfs.disableAutoCompaction();
            }

            CompactionStrategy strategy = cfs.getCompactionStrategyContainer().getStrategies(false, null).get(0);
            try (CompactionTasks tasks = major ? strategy.getMaximalTasks(FBUtilities.nowInSeconds(), false, 1)
                                               : CompactionTasks.create(strategy.getNextBackgroundTasks(FBUtilities.nowInSeconds())))
            {
                Assert.assertEquals(1, tasks.size());
                Assert.assertEquals(cfs.getLiveSSTables(), tasks.iterator().next().transaction.originals());
            }
        }
    }

    @Test(timeout=30000)
    public void testReloadBeforeCompactionResultIsUnmarkedCompactingLCS()
    {
        testReloadBeforeCompactionResultIsUnmarkedCompacting(LCS_TABLE);
    }

    @Test(timeout=30000)
    public void testReloadBeforeCompactionResultIsUnmarkedCompactingSTCS()
    {
        testReloadBeforeCompactionResultIsUnmarkedCompacting(STCS_TABLE);
    }

    @Test(timeout=30000)
    public void testReloadBeforeCompactionResultIsUnmarkedCompactingDTCS()
    {
        testReloadBeforeCompactionResultIsUnmarkedCompacting(DTCS_TABLE);
    }

    @Test(timeout=30000)
    public void testReloadBeforeCompactionResultIsUnmarkedCompactingTWCS()
    {
        testReloadBeforeCompactionResultIsUnmarkedCompacting(TWCS_TABLE);
    }

    /**
     * The strategies are reloaded at every notification of a compaction, when its sstables are still marked as compacting.
     */
    private void testReloadBeforeCompactionResultIsUnmarkedCompacting(String table)
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(table);

        int openInterval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMB();
        try
        {
            compactWithReloads(cfs);
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMB(-1);
            compactWithReloads(cfs);
        }
        finally
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMB(openInterval);
        }
    }

    private void compactWithReloads(ColumnFamilyStore cfs)
    {
        // LCS has the result of this compaction in level 1
        for (int i = 1; i <= 4; i++)
            insertKeyAndFlush(cfs.getTableName(), i);
        cfs.forceMajorCompaction();
        for (int i = 1; i <= 4; i++)
            insertKeyAndFlush(cfs.getTableName(), i);

        Map<SSTableReader, Integer> levels = new HashMap<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            levels.put(sstable, sstable.getSSTableLevel());
        Assert.assertEquals(cfs.getTableName().equals(LCS_TABLE), levels.containsValue(1));

        INotificationConsumer reload = (notification, sender) -> cfs.setCompactionParameters(cfs.getCompactionParameters());
        cfs.getTracker().subscribe(reload);
        try
        {
            cfs.forceMajorCompaction();
        }
        finally
        {
            cfs.getTracker().unsubscribe(reload);
            cfs.disableAutoCompaction();
        }

        CompactionStrategy strategy = cfs.getCompactionStrategyContainer().getStrategies(false, null).get(0);
        Assert.assertEquals(1, cfs.getLiveSSTables().size());
        Assert.assertEquals(cfs.getLiveSSTables(), strategy.getSSTables());
        levels.forEach((sstable, level) -> Assert.assertEquals((int) level, sstable.getSSTableLevel()));
    }

    @Test(timeout=30000)
    public void testReloadKeepsLevelOfOldestOverlappingSSTable() throws IOException
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(LCS_TABLE);
        for (int i = 0; i < 4; i++)
            insertKeyAndFlush(LCS_TABLE, 1);

        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
        sstables.sort(CompactionSSTable.idComparator);
        for (SSTableReader sstable : sstables)
            sstable.mutateSSTableLevelAndReload(1);

        cfs.setCompactionParameters(cfs.getCompactionParameters());
        cfs.disableAutoCompaction();

        for (int i = 0; i < 4; i++)
            Assert.assertEquals(i == 0 ? 1 : 0, sstables.get(i).getSSTableLevel());
    }

    private static void insertKeyAndFlush(String table, int key)
    {
        long timestamp = System.currentTimeMillis();
        DecoratedKey dk = Util.dk(String.format("%03d", key));
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(table);
        new RowUpdateBuilder(cfs.metadata(), timestamp, dk.getKey())
        .clustering(String.valueOf(key))
        .add("val", "val")
        .build()
        .applyUnsafe();
        cfs.forceBlockingFlush(UNIT_TESTS);
    }
}
