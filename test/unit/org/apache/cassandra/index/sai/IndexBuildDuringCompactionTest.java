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

package org.apache.cassandra.index.sai;

import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A compaction result is opened early, and put in the live set of sstables, before the compaction has finished writing
 * its index components. Index builds and the index group must not use that early reader, as its components
 * are incomplete, and the final reader that the compaction adds when it completes is equal to it.
 */
public class IndexBuildDuringCompactionTest extends SAITester
{
    private static final int SSTABLES = 4;
    private static final int ROWS_PER_SSTABLE = 10;

    @After
    public void cleanUp()
    {
        Injections.deleteAll();
    }

    /**
     * Updating the index group with the live sstables while a compaction result is opened early must not leave the group
     * with the result's incomplete descriptor, as the result would then be missing from every index once the compaction
     * completes.
     */
    @Test
    public void testLiveSSTablesScannedWhileCompactionResultIsOpenedEarly() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        String index = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitForTableIndexesQueryable();
        writeSSTables();

        Injections.Barrier holdCompaction = holdCompactionBeforeItCompletesItsResult();
        CompletableFuture<Void> compaction = CompletableFuture.runAsync(cfs::forceMajorCompaction);
        waitForAssert(() -> assertThat(holdCompaction.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);
        assertThat(cfs.getLiveSSTables()).anyMatch(sstable -> sstable.openReason == SSTableReader.OpenReason.EARLY);

        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        group.onSSTableChanged(Collections.emptyList(), cfs.getLiveSSTables(), group.getIndexes(), false);

        holdCompaction.countDown();
        holdCompaction.disable();
        compaction.get(60, TimeUnit.SECONDS);

        assertThat(cfs.getLiveSSTables()).hasSize(1);
        assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue();
        assertAllRowsFound("v", SSTABLES * ROWS_PER_SSTABLE);
    }

    /**
     * An index created while a major compaction completes its result, which its writer created without the index, must not
     * become queryable without that result. The initial build waits for the compaction, and then builds the index on the
     * result.
     */
    @Test
    public void testIndexCreatedWhileMajorCompactionCompletes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitForTableIndexesQueryable();
        writeSSTables();

        Injections.Barrier holdCompaction = holdCompactionBeforeItCompletesItsResult();
        CompletableFuture<Void> compaction = CompletableFuture.runAsync(cfs::forceMajorCompaction);
        waitForAssert(() -> assertThat(holdCompaction.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);

        String index = createIndexAsync(String.format(CREATE_INDEX_TEMPLATE, "w"));
        // the initial build of the new index is over, or waits for the compaction it has stopped
        waitForAssert(() -> assertThat(!cfs.indexManager.isIndexBuilding(index)
                                       || CompactionManager.instance.active.getTableOperations().stream().anyMatch(TableOperation::isStopRequested)).isTrue(),
                      60, TimeUnit.SECONDS);
        holdCompaction.countDown();
        holdCompaction.disable();
        compaction.get(60, TimeUnit.SECONDS);
        waitForAssert(() -> assertThat(cfs.indexManager.isIndexBuilding(index)).isFalse(), 60, TimeUnit.SECONDS);

        assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue();
        assertAllRowsFound("v", SSTABLES * ROWS_PER_SSTABLE);
        assertAllRowsFound("w", SSTABLES * ROWS_PER_SSTABLE);
    }

    /**
     * Holds compactions once their final result is opened early (and in the live set), before its writer completes
     * the result, with its index components.
     */
    private static Injections.Barrier holdCompactionBeforeItCompletesItsResult() throws Throwable
    {
        Injections.Barrier barrier = Injections.newBarrier("hold_compaction_result", 2, false)
                                               .add(InvokePointBuilder.newInvokePoint()
                                                                      .onClass(SSTableRewriter.class)
                                                                      .onMethod("doPrepare")
                                                                      .atInvoke("prepareToCommit"))
                                               .build();
        Injections.inject(barrier);
        return barrier;
    }

    private void writeSSTables()
    {
        for (int s = 0; s < SSTABLES; s++)
        {
            for (int k = s * ROWS_PER_SSTABLE; k < (s + 1) * ROWS_PER_SSTABLE; k++)
                execute("INSERT INTO %s (k, v, w) VALUES (?, ?, ?)", k, k % 2, k % 2);
            flush();
        }
    }

    private void assertAllRowsFound(String column, int expected)
    {
        int found = execute("SELECT k FROM %s WHERE " + column + " = 0").size() + execute("SELECT k FROM %s WHERE " + column + " = 1").size();
        assertThat(found).describedAs("rows found through the index on %s", column).isEqualTo(expected);
    }
}
