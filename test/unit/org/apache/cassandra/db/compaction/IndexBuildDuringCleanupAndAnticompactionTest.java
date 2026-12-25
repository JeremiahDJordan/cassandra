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

package org.apache.cassandra.db.compaction;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.UUIDGen;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The initial build of an index stops the operations that rewrite the sstables of the table and waits for them, because
 * their writers don't have the index.
 */
public class IndexBuildDuringCleanupAndAnticompactionTest extends SAITester
{
    private static final int ROWS = 100;

    @After
    public void removeInjections()
    {
        Injections.deleteAll();
    }

    @Test
    public void testCreateIndexDuringCleanup() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithOneSSTable();
        testCreateIndexDuring(OperationType.CLEANUP, () -> cleanup(cfs));
    }

    @Test
    public void testCreateIndexDuringAnticompaction() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithOneSSTable();
        Token min = cfs.getPartitioner().getMinimumToken();
        RangesAtEndpoint ranges = RangesAtEndpoint.of(Replica.fullReplica(FBUtilities.getBroadcastAddressAndPort(), new Range<>(min, min)));
        testCreateIndexDuring(OperationType.ANTICOMPACTION, () -> {
            try (LifecycleTransaction txn = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.ANTICOMPACTION))
            {
                CompactionManager.instance.antiCompactGroup(cfs, ranges, txn, UUIDGen.getTimeUUID(), () -> false);
            }
        });
    }

    /**
     * Creates an index once the operation has written its result, but not committed it.
     */
    private void testCreateIndexDuring(OperationType type, Runnable operation) throws Throwable
    {
        Injections.Barrier hold = hold("doPrepare");
        CompletableFuture<Void> running = CompletableFuture.runAsync(operation);
        waitForAssert(() -> assertThat(hold.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);

        String index = createIndexAsync(String.format(CREATE_INDEX_TEMPLATE, "v"));
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        waitForAssert(() -> assertThat(cfs.indexManager.isIndexQueryable(index) || isStopRequested(type)).isTrue(), 10, TimeUnit.SECONDS);

        hold.countDown();
        hold.disable();
        running.get(1, TimeUnit.MINUTES);
        waitForAssert(() -> assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue(), 60, TimeUnit.SECONDS);
        assertThat(execute("SELECT k FROM %s WHERE v >= 0")).hasSize(ROWS);
    }

    @Test
    public void testStopCleanup() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithOneSSTable();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        Injections.Barrier hold = hold("append");
        CompletableFuture<Void> running = CompletableFuture.runAsync(() -> cleanup(cfs));
        waitForAssert(() -> assertThat(hold.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);

        assertThat(CompactionManager.instance.getCompactions()).anyMatch(c -> OperationType.CLEANUP.toString().equals(c.get(TableOperation.Progress.OPERATION_TYPE)));
        CompactionManager.instance.stopCompaction(OperationType.CLEANUP.name());
        hold.countDown();
        hold.disable();

        assertThatThrownBy(() -> running.get(1, TimeUnit.MINUTES)).hasCauseInstanceOf(CompactionInterruptedException.class);
        assertThat(cfs.getLiveSSTables()).containsExactly(sstable);
    }

    private ColumnFamilyStore createTableWithOneSSTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        for (int k = 0; k < ROWS; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, k);
        flush();
        return getCurrentColumnFamilyStore();
    }

    private static void cleanup(ColumnFamilyStore cfs)
    {
        CompactionManager.instance.forceUserDefinedCleanup(Iterables.getOnlyElement(cfs.getLiveSSTables()).getFilename());
    }

    private static Injections.Barrier hold(String rewriterMethod) throws Throwable
    {
        Injections.Barrier hold = Injections.newBarrier("hold_" + rewriterMethod, 2, false)
                                            .add(InvokePointBuilder.newInvokePoint().onClass(SSTableRewriter.class).onMethod(rewriterMethod))
                                            .build();
        Injections.inject(hold);
        return hold;
    }

    private static boolean isStopRequested(OperationType type)
    {
        for (TableOperation operation : CompactionManager.instance.active.getTableOperations())
        {
            if (operation.getProgress().operationType() == type && operation.isStopRequested())
                return true;
        }
        return false;
    }
}
