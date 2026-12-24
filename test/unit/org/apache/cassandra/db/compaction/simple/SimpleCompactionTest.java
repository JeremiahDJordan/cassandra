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

package org.apache.cassandra.db.compaction.simple;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutionException;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.Config.DiskAccessMode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionStatistics;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TestHelper;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;


@Ignore
@RunWith(Parameterized.class)
public abstract class SimpleCompactionTest extends CQLTester
{
    /** The settings for one run of a scenario: the compaction read mode, the compaction path, and the output format. */
    public static final class Params
    {
        public final DiskAccessMode diskAccessMode;
        public final boolean cursorCompaction;
        public final String sstableFormat;

        Params(DiskAccessMode diskAccessMode, boolean cursorCompaction, String sstableFormat)
        {
            this.diskAccessMode = diskAccessMode;
            this.cursorCompaction = cursorCompaction;
            this.sstableFormat = sstableFormat;
        }

        @Override
        public String toString()
        {
            return "diskAccessMode=" + diskAccessMode + ",cursor=" + cursorCompaction + ",format=" + sstableFormat;
        }
    }

    @Parameterized.Parameter
    public Params params;

    /** Every scenario runs on every combination of disk access mode, compaction path, and output format. */
    @Parameterized.Parameters(name = "{0}")
    public static Collection<Params> params()
    {
        List<Params> all = new ArrayList<>();
        for (String format : new String[]{ "big", "bti" })
            for (DiskAccessMode mode : new DiskAccessMode[]{ DiskAccessMode.standard, DiskAccessMode.direct })
                for (boolean cursor : new boolean[]{ true, false })
                    all.add(new Params(mode, cursor, format));
        return all;
    }

    private DiskAccessMode originalDiskAccessMode;
    private WithProperties properties;
    private SSTableFormat<?, ?> originalFormat;

    @Before
    public void setCompactionParams()
    {
        originalDiskAccessMode = DatabaseDescriptor.getCompactionReadDiskAccessMode();
        DatabaseDescriptor.setCompactionReadDiskAccessMode(params.diskAccessMode);
        properties = new WithProperties().set(ALLOW_CURSOR_COMPACTION, params.cursorCompaction);
        originalFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(params.sstableFormat);
    }

    @After
    public void restoreCompactionParams()
    {
        DatabaseDescriptor.setCompactionReadDiskAccessMode(originalDiskAccessMode);
        properties.close();
        DatabaseDescriptor.setSelectedSSTableFormat(originalFormat);
    }

    @AfterClass
    public static void teardown() throws IOException, InterruptedException, ExecutionException
    {
        TestHelper.teardown();
    }

    /**
     * Compacts the table to one sstable, by cursors or by iterators as the parameter says.
     */
    protected void majorCompact(ColumnFamilyStore cfs) throws Throwable
    {
        Injections.Counter cursors = newSourceCounter("cursor_compactions", "CompactionOperationCursor");
        Injections.Counter iterators = newSourceCounter("iterator_compactions", "CompactionOperationIterator");
        Injections.inject(cursors, iterators);
        try
        {
            cfs.forceMajorCompaction();
        }
        finally
        {
            Injections.deleteAll();
        }
        if (params.cursorCompaction)
        {
            assertTrue(cursors.get() > 0);
        }
        else
        {
            assertEquals(0, cursors.get());
            assertTrue(iterators.get() > 0);
        }
    }

    /** A time an hour ahead, so short TTLs have expired and gc_grace_seconds=0 tombstones can be purged. */
    protected static long anHourFromNow()
    {
        return FBUtilities.nowInSeconds() + 3600;
    }

    /**
     * Compacts all live sstables into one as if the time were nowInSec, so tests need not sleep
     * for TTLs or gc_grace_seconds to pass. Asserts the expected path ran.
     */
    protected void majorCompactAt(ColumnFamilyStore cfs, long nowInSec)
    {
        long gcBefore = cfs.getDefaultGcBefore(nowInSec);
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION))
        {
            assertNotNull("could not mark the live sstables as compacting", txn);
            CompactionStatistics statistics = new CompactionStatistics();
            CompactionTask task = new CompactionTask(cfs, txn, gcBefore, false, null).setNowInSecondsSupplier(() -> nowInSec);
            task.addObserver(statistics.observer());
            task.execute();
            statistics.assertPathRan(params.cursorCompaction);
        }
    }

    private static Injections.Counter newSourceCounter(String name, String operation)
    {
        return Injections.newCounter(name)
                         .add(InvokePointBuilder.newInvokePoint()
                                                .onClass(CompactionTask.class, operation)
                                                .onMethod("initializeSource"))
                         .build();
    }
}
