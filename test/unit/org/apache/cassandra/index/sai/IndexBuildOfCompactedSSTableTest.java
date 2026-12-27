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

import com.google.common.collect.Iterables;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.Ref;

import static com.google.common.util.concurrent.Uninterruptibles.sleepUninterruptibly;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assume.assumeFalse;

public class IndexBuildOfCompactedSSTableTest extends SAITester
{
    /**
     * A build holds the files of its SSTable, so they are still there, with the transaction log of the compaction, when
     * the node stops before the build ends.
     */
    @Test
    public void testLeftoversOfCompactionDuringBuild() throws Throwable
    {
        // the other modes write records that an earlier major version can check, with the time of the TOC
        assumeFalse(StorageCompatibilityMode.onDisk().isBefore(6));
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        disableCompaction(KEYSPACE, currentTable());
        String index = createIndex(String.format(CREATE_INDEX_TEMPLATE, "v"));
        for (int pk = 0; pk < 10; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        Injections.Barrier holdBuild = Injections.newBarrier("hold_build_before_it_completes", 2, false)
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(StorageAttachedIndexBuilder.class)
                                                                        .onMethod("completeSSTable"))
                                                 .build();
        Injections.inject(holdBuild);
        // as the build does until it ends
        Ref<SSTableReader> ref = sstable.ref();
        try
        {
            CompletableFuture<Void> build = CompletableFuture.runAsync(() -> cfs.indexManager.rebuildIndexesBlocking(Collections.singleton(index)));
            waitForAssert(() -> assertThat(holdBuild.getCount()).isEqualTo(1));
            compact();
            assertThat(cfs.getLiveSSTables()).doesNotContain(sstable);
            // the log only compares seconds
            sleepUninterruptibly(1100, TimeUnit.MILLISECONDS);
            holdBuild.countDown();
            // whether it succeeds doesn't matter here
            build.handle((result, failure) -> null).get(1, TimeUnit.MINUTES);

            assertThat(LifecycleTransaction.removeUnfinishedLeftovers(cfs)).isTrue();
            assertThat(sstable.getDataFile().exists()).isFalse();
        }
        finally
        {
            holdBuild.countDown();
            holdBuild.disable();
            ref.release();
        }
        assertThat(execute("SELECT pk FROM %s").size()).isEqualTo(10);
    }
}
