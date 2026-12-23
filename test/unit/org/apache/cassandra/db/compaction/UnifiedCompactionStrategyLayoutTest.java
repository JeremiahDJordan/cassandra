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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Random;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.compaction.unified.Controller;
import org.apache.cassandra.db.compaction.unified.Reservations;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Overlaps;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.when;

/**
 * The compactions the unified compaction strategy selects for a level with many more sstables than its fanout.
 */
public class UnifiedCompactionStrategyLayoutTest extends BaseCompactionStrategyTest
{
    @BeforeClass
    public static void setUpClass()
    {
        BaseCompactionStrategyTest.setUpClass();
    }

    @Before
    public void setUp()
    {
        super.setUp();
    }

    @After
    public void tearDown()
    {
        Mockito.framework().clearInlineMocks();
    }

    private Controller mockController()
    {
        Controller controller = Mockito.mock(Controller.class, Mockito.withSettings().stubOnly());
        when(controller.getScalingParameter(anyInt(), any())).thenCallRealMethod();
        when(controller.getFanout(anyInt(), any())).thenCallRealMethod();
        when(controller.getThreshold(anyInt(), any())).thenCallRealMethod();
        when(controller.getMaxLevelDensity(anyInt(), anyDouble(), any())).thenCallRealMethod();
        return controller;
    }

    @Test
    public void testPreserveLayout_W2_947()
    {
        testPreserveLayout(2, 947);
    }

    @Test
    public void testPreserveLayout_WM2_947()
    {
        testPreserveLayout(-2, 947);
    }

    @Test
    public void testPreserveLayout_W2_251()
    {
        testPreserveLayout(2, 251);
    }

    @Test
    public void testPreserveLayout_WM2_251()
    {
        testPreserveLayout(-2, 251);
    }

    @Test
    public void testPreserveLayout_W2_320()
    {
        testPreserveLayout(2, 320);
    }

    @Test
    public void testPreserveLayout_WM2_320()
    {
        testPreserveLayout(-2, 320);
    }

    @Test
    public void testPreserveLayout_WM2_947_128()
    {
        testLayout(-2, 947, 128);
    }

    @Test
    public void testPreserveLayout_WM2_947_64()
    {
        testLayout(-2, 947, 64);
    }

    private void testPreserveLayout(int W, int numSSTables)
    {
        testLayout(W, numSSTables, 10000);
    }

    @Test
    public void testMaxSSTablesToCompact()
    {
        testLayout(2, 944,  60);
        testLayout(2, 944, 1000);
        testLayout(2, 944,  100);
        testLayout(2, 803,  200);
    }

    private void testLayout(int W, int numSSTables, int maxSSTablesToCompact)
    {
        int F = 2 + Math.abs(W);
        int T = W < 0 ? 2 : F;
        final long minSstableSizeBytes = 2L << 20; // 2 MB
        final int numShards = 1;
        final int levels = (int) Math.floor(Math.log(numSSTables) / Math.log(F)) + 1;

        Controller controller = mockController();
        when(controller.getMinSstableSizeBytes()).thenReturn(minSstableSizeBytes);
        when(controller.getScalingParameter(anyInt())).thenReturn(W);
        when(controller.getFanout(anyInt())).thenCallRealMethod();
        when(controller.getThreshold(anyInt())).thenCallRealMethod();
        when(controller.getMaxLevelDensity(anyInt(), anyDouble())).thenCallRealMethod();
        when(controller.getSurvivalFactor(anyInt())).thenReturn(1.0);
        when(controller.getNumShards(anyDouble())).thenReturn(numShards);
        when(controller.getMaxSpaceOverhead()).thenReturn(1.0);
        when(controller.getBaseSstableSize(anyInt())).thenReturn((double) minSstableSizeBytes);
        when(controller.prioritize(anyList())).thenAnswer(answ -> answ.getArgument(0));
        when(controller.getReservedThreads()).thenReturn(Integer.MAX_VALUE);
        when(controller.getReservationsType()).thenReturn(Reservations.Type.PER_LEVEL);
        when(controller.overlapInclusionMethod()).thenReturn(Overlaps.InclusionMethod.SINGLE);
        when(controller.parallelizeOutputShards()).thenReturn(true);

        if (maxSSTablesToCompact >= numSSTables)
            when(controller.maxConcurrentCompactions()).thenReturn(levels * (W < 0 ? 1 : F)); // make sure the work is assigned to different levels
        else
            when(controller.maxConcurrentCompactions()).thenReturn(1000); // make sure the work is assigned to different levels

        when(controller.maxCompactionSpaceBytes()).thenCallRealMethod();
        when(controller.maxThroughput()).thenReturn(Double.MAX_VALUE);
        when(controller.getDataSetSizeBytes()).thenReturn(minSstableSizeBytes * numSSTables * numShards);
        when(controller.maxSSTablesToCompact()).thenReturn(maxSSTablesToCompact);
        Random random = Mockito.mock(Random.class, Mockito.withSettings().stubOnly());
        when(random.nextInt(anyInt())).thenReturn(0);
        when(controller.random()).thenReturn(random);

        UnifiedCompactionStrategy strategy = new UnifiedCompactionStrategy(strategyFactory, controller);
        List<SSTableReader> allSstables = new ArrayList<>();

        List<SSTableReader> sstables = mockSSTables(numSSTables,
                                                    minSstableSizeBytes,
                                                    0,
                                                    System.currentTimeMillis(),
                                                    0,
                                                    true,
                                                    null);
        allSstables.addAll(sstables);
        dataTracker.addInitialSSTables(allSstables);

        int num = numSSTables;
        Collection<AbstractCompactionTask> tasks;
        boolean headerPrinted = false;
        while (true)
        {
            tasks = strategy.getNextBackgroundTasks(FBUtilities.nowInSeconds());
            if (tasks.isEmpty())
                break;

            for (CompactionAggregate aggregate : strategy.getAggregates())
            {
                if (!headerPrinted)
                    System.out.println(aggregate.getStatistics().header());
                headerPrinted = true;
                System.out.println(aggregate.getStatistics().data());
            }

            boolean layout = Math.min(num, maxSSTablesToCompact) > F * F;
            int limit;
            if (layout)
            {
                int forLimitLevel = (int) (Math.pow(F, Math.floor(Math.log(maxSSTablesToCompact) / Math.log(F))));
                // for clarification see W < 0 case in layoutCompactions method
                limit = W < 0 ? maxSSTablesToCompact / forLimitLevel * forLimitLevel : forLimitLevel;
            }
            else
                limit = maxSSTablesToCompact;

            for (AbstractCompactionTask task : tasks)
            {
                int expected = num;
                if (layout)
                {
                    int forTopLevel = (int) (Math.pow(F, Math.floor(Math.log(num) / Math.log(F))));
                    expected = W > 0
                               ? forTopLevel
                               : num / forTopLevel * forTopLevel;

                }
                expected = Math.min(expected, limit);

                int count = task.transaction.originals().size();
                assertEquals(expected, count);
                num -= count;
            }
        }
        // Check that we issue all the compactions
        assertTrue(num < T);
    }
}
