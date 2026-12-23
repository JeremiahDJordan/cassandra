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
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.Iterables;

import org.junit.After;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.lifecycle.ILifecycleTransaction;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.notifications.INotificationConsumer;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.utils.FBUtilities;

public class AbstractCompactionStrategyTest
{
    private static final String KEYSPACE1 = "Keyspace1";
    private static final String LCS_TABLE = "LCS_TABLE";
    private static final String STCS_TABLE = "STCS_TABLE";
    private static final String TWCS_TABLE = "TWCS_TABLE";
    private static final String UCS_TABLE = "UCS_TABLE";

    private static final AtomicInteger tombstoneCompactionInterval = new AtomicInteger(86400);

    @BeforeClass
    public static void loadData() throws ConfigurationException
    {
        SchemaLoader.prepareServer();
        SchemaLoader.createKeyspace(KEYSPACE1,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE1, LCS_TABLE)
                                                .compaction(CompactionParams.lcs(Collections.emptyMap())),
                                    SchemaLoader.standardCFMD(KEYSPACE1, STCS_TABLE)
                                                .compaction(CompactionParams.stcs(Collections.emptyMap())),
                                    SchemaLoader.standardCFMD(KEYSPACE1, TWCS_TABLE)
                                                .compaction(CompactionParams.create(TimeWindowCompactionStrategy.class, Collections.emptyMap())),
                                    SchemaLoader.standardCFMD(KEYSPACE1, UCS_TABLE)
                                                .compaction(CompactionParams.create(UnifiedCompactionStrategy.class,
                                                                                   Collections.singletonMap("parallelize_output_shards", "false"))));
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(LCS_TABLE).disableAutoCompaction();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(STCS_TABLE).disableAutoCompaction();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(TWCS_TABLE).disableAutoCompaction();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(UCS_TABLE).disableAutoCompaction();
    }

    @After
    public void tearDown()
    {

        Keyspace.open(KEYSPACE1).getColumnFamilyStore(LCS_TABLE).truncateBlocking();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(STCS_TABLE).truncateBlocking();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(TWCS_TABLE).truncateBlocking();
        Keyspace.open(KEYSPACE1).getColumnFamilyStore(UCS_TABLE).truncateBlocking();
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
    public void testGetNextBackgroundTaskDoesNotBlockTWCS()
    {
        testGetNextBackgroundTaskDoesNotBlock(TWCS_TABLE);
    }

    public void testGetNextBackgroundTaskDoesNotBlock(String table)
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(table);
        AbstractCompactionStrategy strategy = cfs.getCompactionStrategyManager().getStrategies().get(1).get(0);

        // Add 4 sstables
        for (int i = 1; i <= 4; i++)
        {
            insertKeyAndFlush(table, i);
        }

        // Check they are returned on the next background task
        long gcBefore1 = FBUtilities.nowInSeconds();
        try (ILifecycleTransaction txn = Iterables.getOnlyElement(strategy.getNextBackgroundTasks(gcBefore1), null).transaction)
        {
            Assert.assertEquals(cfs.getLiveSSTables(), txn.originals());
        }

        // now remove sstables on the tracker, to simulate a concurrent transaction
        cfs.getTracker().removeUnsafe(cfs.getLiveSSTables());

        // verify the compaction strategy will return null
        long gcBefore = FBUtilities.nowInSeconds();
        Assert.assertNull(Iterables.<AbstractCompactionTask>getOnlyElement(strategy.getNextBackgroundTasks(gcBefore), null));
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
        reloadStrategies(cfs);
        for (int i = 1; i <= 4; i++)
            insertKeyAndFlush(table, i);

        for (boolean major : new boolean[]{ false, true })
        {
            INotificationConsumer reload = (notification, sender) -> reloadStrategies(cfs);
            cfs.getTracker().subscribe(reload);
            SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
            try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstable, OperationType.COMPACTION))
            {
                txn.update(sstable.cloneWithRestoredStart(sstable.getFirst()), true);
                txn.finish();
            }
            finally
            {
                cfs.getTracker().unsubscribe(reload);
            }

            AbstractCompactionStrategy strategy = cfs.getCompactionStrategyManager().getStrategies().get(1).get(0);
            long gcBefore = FBUtilities.nowInSeconds();
            AbstractCompactionTask task = Iterables.getOnlyElement(major ? strategy.getMaximalTasks(gcBefore, false)
                                                                         : strategy.getNextBackgroundTasks(gcBefore));
            try (ILifecycleTransaction txn = task.transaction)
            {
                Assert.assertEquals(cfs.getLiveSSTables(), txn.originals());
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
    public void testReloadBeforeCompactionResultIsUnmarkedCompactingTWCS()
    {
        testReloadBeforeCompactionResultIsUnmarkedCompacting(TWCS_TABLE);
    }

    @Test(timeout=30000)
    public void testReloadBeforeCompactionResultIsUnmarkedCompactingUCS()
    {
        testReloadBeforeCompactionResultIsUnmarkedCompacting(UCS_TABLE);
    }

    /**
     * The strategies are reloaded at every notification of a compaction, when its sstables are still marked as compacting.
     */
    private void testReloadBeforeCompactionResultIsUnmarkedCompacting(String table)
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(table);
        reloadStrategies(cfs);
        int openInterval = DatabaseDescriptor.getSSTablePreemptiveOpenIntervalInMiB();
        try
        {
            compactWithReloads(cfs);
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(-1);
            compactWithReloads(cfs);
        }
        finally
        {
            DatabaseDescriptor.setSSTablePreemptiveOpenIntervalInMiB(openInterval);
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

        INotificationConsumer reload = (notification, sender) -> reloadStrategies(cfs);
        cfs.getTracker().subscribe(reload);
        try
        {
            cfs.forceMajorCompaction();
        }
        finally
        {
            cfs.getTracker().unsubscribe(reload);
        }

        AbstractCompactionStrategy strategy = cfs.getCompactionStrategyManager().getStrategies().get(1).get(0);
        Assert.assertTrue(Collections.disjoint(levels.keySet(), cfs.getLiveSSTables()));
        Assert.assertEquals(cfs.getLiveSSTables(), strategy.getSSTables());
        levels.forEach((sstable, level) -> Assert.assertEquals((int) level, sstable.getSSTableLevel()));
    }

    @Test(timeout=30000)
    public void testReloadKeepsLevelOfOldestOverlappingSSTable() throws IOException
    {
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE1).getColumnFamilyStore(LCS_TABLE);
        insertKeyAndFlush(LCS_TABLE, 1);
        SSTableReader oldest = Iterables.getOnlyElement(cfs.getLiveSSTables());
        for (int i = 0; i < 9; i++)
            insertKeyAndFlush(LCS_TABLE, 1);
        for (SSTableReader sstable : cfs.getLiveSSTables())
            sstable.mutateLevelAndReload(1);

        reloadStrategies(cfs);

        for (SSTableReader sstable : cfs.getLiveSSTables())
            Assert.assertEquals(sstable.equals(oldest) ? 1 : 0, sstable.getSSTableLevel());
    }

    /**
     * This also removes the sstables that testGetNextBackgroundTaskDoesNotBlock leaves in the strategies.
     */
    private static void reloadStrategies(ColumnFamilyStore cfs)
    {
        // the strategies are only reloaded if an option changes
        Map<String, String> options = new HashMap<>(cfs.getCompactionParameters());
        options.put(AbstractCompactionStrategy.TOMBSTONE_COMPACTION_INTERVAL_OPTION, Integer.toString(tombstoneCompactionInterval.incrementAndGet()));
        options.put(CompactionParams.Option.ENABLED.toString(), "false");
        cfs.setCompactionParameters(options);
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
        Util.flush(cfs);
    }
}
