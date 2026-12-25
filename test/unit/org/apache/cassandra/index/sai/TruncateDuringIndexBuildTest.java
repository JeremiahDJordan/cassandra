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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A truncate stops the index builds of its table. An initial build then builds the sstables that the truncate has kept.
 */
public class TruncateDuringIndexBuildTest extends SAITester
{
    private static final int ROWS_PER_SSTABLE = 10;

    private int concurrentCompactors;

    @Before
    public void useOneBuilder()
    {
        concurrentCompactors = DatabaseDescriptor.getConcurrentCompactors();
        DatabaseDescriptor.setConcurrentCompactors(1);
    }

    @After
    public void cleanUp()
    {
        Injections.deleteAll();
        DatabaseDescriptor.setConcurrentCompactors(concurrentCompactors);
    }

    @Test
    public void testInitialBuildWhenTruncateRemovesItsSSTables() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithSSTables();
        Injections.Barrier holdBuild = hold("hold_build", StorageAttachedIndexWriter.class, "startPartition");
        String index = createIndexAsync(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitUntilHeld(holdBuild);

        cfs.truncateBlockingWithoutSnapshot();
        release(holdBuild);
        waitForIndexBuilds(index);
        assertThat(cfs.indexManager.isIndexQueryable(index)).isTrue();

        writeSSTable(0);
        assertThat(rows()).isEqualTo(ROWS_PER_SSTABLE);
    }

    @Test
    public void testInitialBuildWhenTruncateKeepsOneOfItsSSTables() throws Throwable
    {
        ColumnFamilyStore cfs = createTableWithSSTables();

        // The truncate has picked its time, before which it removes sstables
        Injections.Barrier holdTruncate = hold("hold_truncate", ColumnFamilyStore.class, "runWithCompactionsDisabled");
        CompletableFuture<Void> truncate = CompletableFuture.runAsync(cfs::truncateBlockingWithoutSnapshot);
        waitUntilHeld(holdTruncate);
        writeSSTable(2);

        Injections.Barrier holdBuild = hold("hold_build", StorageAttachedIndexWriter.class, "startPartition");
        String index = createIndexAsync(String.format(CREATE_INDEX_TEMPLATE, "v"));
        waitUntilHeld(holdBuild);
        release(holdTruncate);
        truncate.get(60, TimeUnit.SECONDS);
        release(holdBuild);

        waitForIndexBuilds(index);
        assertThat(cfs.getLiveSSTables()).hasSize(1);
        assertThat(rows()).isEqualTo(ROWS_PER_SSTABLE);
    }

    private ColumnFamilyStore createTableWithSSTables()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        writeSSTable(0);
        writeSSTable(1);
        return getCurrentColumnFamilyStore();
    }

    private void writeSSTable(int number)
    {
        for (int k = number * ROWS_PER_SSTABLE; k < (number + 1) * ROWS_PER_SSTABLE; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, 0)", k);
        flush();
    }

    private int rows()
    {
        return execute("SELECT k FROM %s WHERE v = 0").size();
    }

    private static Injections.Barrier hold(String name, Class<?> clazz, String method) throws Throwable
    {
        Injections.Barrier barrier = Injections.newBarrier(name, 2, false)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(clazz).onMethod(method))
                                               .build();
        Injections.inject(barrier);
        return barrier;
    }

    private void waitUntilHeld(Injections.Barrier barrier)
    {
        waitForAssert(() -> assertThat(barrier.getCount()).isEqualTo(1), 60, TimeUnit.SECONDS);
    }

    private static void release(Injections.Barrier barrier)
    {
        barrier.countDown();
        barrier.disable();
    }
}
