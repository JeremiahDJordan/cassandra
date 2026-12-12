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

package org.apache.cassandra.db.compaction.unified;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SortedLocalRanges;
import org.apache.cassandra.db.compaction.AbstractCompactionTask;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.CompactionStrategyFactory;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.ShardManager;
import org.apache.cassandra.db.compaction.ShardManagerDiskAware;
import org.apache.cassandra.db.compaction.ShardManagerNoDisks;
import org.apache.cassandra.db.compaction.SharedCompactionObserver;
import org.apache.cassandra.db.compaction.SharedCompactionProgress;
import org.apache.cassandra.db.compaction.SharedTableOperation;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.compaction.UnifiedCompactionStrategy;
import org.apache.cassandra.db.lifecycle.CompositeLifecycleTransaction;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.lifecycle.PartialLifecycleTransaction;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Transactional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ParallelizedTasksTest extends ShardingTestBase
{
    @Test
    public void testOneSSTablePerShardIterators() throws Throwable
    {
        int numShards = 5;
        testParallelized(numShards, PARTITIONS, numShards, true, false);
    }

    @Test
    public void testMultipleInputSSTablesIterators() throws Throwable
    {
        int numShards = 3;
        testParallelized(numShards, PARTITIONS, numShards, false, false);
    }

    @Test
    public void testOneSSTablePerShardCursors() throws Throwable
    {
        int numShards = 5;
        testParallelized(numShards, PARTITIONS, numShards, true, true);
    }

    @Test
    public void testMultipleInputSSTablesCursors() throws Throwable
    {
        int numShards = 3;
        testParallelized(numShards, PARTITIONS, numShards, false, true);
    }

    @Test
    public void testInputOutsideLocalRanges() throws Throwable
    {
        int rowCount = 100;
        ColumnFamilyStore cfs = getColumnFamilyStore();
        cfs.disableAutoCompaction();

        populate(rowCount, false);

        // the sstables cover the whole ring, the node owns less of it
        for (Range<Token> owned : List.of(new Range<>(new Murmur3Partitioner.LongToken(0), new Murmur3Partitioner.LongToken(1L << 62)),
                                          new Range<>(new Murmur3Partitioner.LongToken(0), new Murmur3Partitioner.LongToken(2))))
        {
            SortedLocalRanges localRanges = SortedLocalRanges.forTesting(cfs, List.of(new Splitter.WeightedRange(1.0, owned)));
            for (ShardManager shardManager : List.of(new ShardManagerNoDisks(localRanges),
                                                     new ShardManagerDiskAware(localRanges, localRanges.split(2))))
            {
                for (boolean useCursors : new boolean[]{ false, true })
                {
                    CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION.setBoolean(useCursors);
                    compactParallelized(cfs, shardManager, 4);
                    validateData(rowCount);
                }
            }
        }
        cfs.truncateBlocking();
    }

    @Test
    public void testRejectedTask() throws Throwable
    {
        ColumnFamilyStore cfs = getColumnFamilyStore();
        cfs.disableAutoCompaction();

        populate(PARTITIONS, false);

        ShardManager shardManager = new ShardManagerNoDisks(SortedLocalRanges.forTestingFull(cfs));
        LifecycleTransaction transaction = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION, UnifiedCompactionStrategy.nextTimeUUID());
        List<AbstractCompactionTask> tasks = createParallelizedTasks(cfs, transaction, shardManager, 3);
        for (AbstractCompactionTask task : tasks.subList(1, tasks.size()))
            task.execute(CompactionManager.instance.active);
        tasks.get(0).rejected(new CompactionInterruptedException(transaction.opId(), TableOperation.StopTrigger.UNIT_TESTS));

        assertEquals(Transactional.AbstractTransactional.State.ABORTED, transaction.state());
        assertEquals(List.of(), CompactionManager.instance.getOperationsInvolving(List.of(cfs.metadata()), sstable -> true));
        cfs.truncateBlocking();
    }

    private void testParallelized(int numShards, int rowCount, int numOutputSSTables, boolean compact, boolean useCursors) throws Throwable
    {
        CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION.setBoolean(useCursors);
        ColumnFamilyStore cfs = getColumnFamilyStore();
        cfs.disableAutoCompaction();

        populate(rowCount, compact);

        ShardManager shardManager = new ShardManagerNoDisks(SortedLocalRanges.forTestingFull(cfs));
        assertEquals(numOutputSSTables, compactParallelized(cfs, shardManager, numShards));

        verifySharding(numShards, rowCount, numOutputSSTables, cfs);
        cfs.truncateBlocking();
    }

    private int compactParallelized(ColumnFamilyStore cfs, ShardManager shardManager, int numShards)
    {
        LifecycleTransaction transaction = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION, UnifiedCompactionStrategy.nextTimeUUID());
        List<AbstractCompactionTask> tasks = createParallelizedTasks(cfs, transaction, shardManager, numShards);

        List<Future<?>> futures = tasks.stream()
                                       .map(t -> ForkJoinPool.commonPool()
                                                             .submit(() -> {
                                                                 t.execute(CompactionManager.instance.active);
                                                             }))
                                       .collect(Collectors.toList());

        FBUtilities.waitOnFutures(futures);
        assertTrue(transaction.state() == Transactional.AbstractTransactional.State.COMMITTED);
        return tasks.size();
    }

    private List<AbstractCompactionTask> createParallelizedTasks(ColumnFamilyStore cfs, LifecycleTransaction transaction, ShardManager shardManager, int numShards)
    {
        Controller mockController = Mockito.mock(Controller.class);
        Mockito.when(mockController.getNumShards(Mockito.anyDouble())).thenReturn(numShards);
        Mockito.when(mockController.getScalingParameter(Mockito.anyInt(), Mockito.any())).thenCallRealMethod();
        Mockito.when(mockController.getFanout(Mockito.anyInt(), Mockito.any())).thenCallRealMethod();
        Mockito.when(mockController.getThreshold(Mockito.anyInt(), Mockito.any())).thenCallRealMethod();
        Mockito.when(mockController.getMaxLevelDensity(Mockito.anyInt(), Mockito.anyDouble(), Mockito.any())).thenCallRealMethod();

        Collection<SSTableReader> sstables = transaction.originals();
        CompositeLifecycleTransaction compositeTransaction = new CompositeLifecycleTransaction(transaction);

        UnifiedCompactionStrategy strategy = new UnifiedCompactionStrategy(new CompactionStrategyFactory(cfs), mockController);
        UnifiedCompactionStrategy mockStrategy = strategy;
        strategy.getCompactionLogger().enable();
        SharedCompactionProgress sharedProgress = new SharedCompactionProgress(transaction.opId(), transaction.opType(), TableOperation.Unit.BYTES);
        SharedCompactionObserver sharedObserver = new SharedCompactionObserver(transaction.opId(), strategy);
        SharedTableOperation sharedOperation = new SharedTableOperation(sharedProgress);

        List<AbstractCompactionTask> tasks = shardManager.splitSSTablesInShards(
            sstables,
            numShards,
            (rangeSSTables, range) ->
            new UnifiedCompactionTask(cfs,
                                      mockStrategy,
                                      new PartialLifecycleTransaction(compositeTransaction),
                                      0,
                                      false,
                                      shardManager,
                                      new UnifiedCompactionStrategy.ShardingStats(rangeSSTables, shardManager, mockController),
                                      range,
                                      rangeSSTables,
                                      sharedProgress,
                                      sharedObserver,
                                      sharedOperation)
        );
        compositeTransaction.completeInitialization();
        return tasks;
    }
}