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

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the memtable snapshots of {@link SaiSharedRows} and their sync in the background.
 */
public class SaiSharedRowsTest extends SAITester
{
    private static final String STANDARD = "{'index_analyzer': 'standard'}";
    private static final int ROWS_PER_SSTABLE = 100;

    private ColumnFamilyStore cfs;
    private SaiSharedRows sharedRows;

    @Before
    public void setUp() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text) WITH allow_multi_column_bm25 = true");
        disableCompaction();
        createSAIIndex("title", STANDARD);
        createSAIIndex("body", STANDARD);

        insert(0, ROWS_PER_SSTABLE);
        flush();
        insert(ROWS_PER_SSTABLE, 2 * ROWS_PER_SSTABLE);
        flush();

        cfs = getCurrentColumnFamilyStore();
        sharedRows = sharedRows(cfs);
        sharedRows.awaitBackgroundCompare();
    }

    @After
    public void tearDown()
    {
        Injections.Hold.releaseAll();
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testSnapshotsKeepTheirKeys() throws Throwable
    {
        sharedRows.setForegroundSyncNanosForTesting(TimeUnit.MINUTES.toNanos(1L));
        insert(0, 3);
        try (SaiSharedRows.QuerySnapshot first = acquireSnapshot(cfs, sharedRows))
        {
            insert(3, 5);
            try (SaiSharedRows.QuerySnapshot second = acquireSnapshot(cfs, sharedRows))
            {
                sharedRows.setMaxSharedMemtableKeysForTesting(5);
                insert(5, 6);
                assertThat(acquireSnapshot(cfs, sharedRows)).isNull();

                assertThat(first.memtableSharedKeys()).hasSize(3);
                assertThat(partitionIntKeys(first.memtableSharedKeys())).containsExactlyInAnyOrder(0, 1, 2);
                assertThat(second.memtableSharedKeys()).hasSize(5);
                assertThat(partitionIntKeys(second.memtableSharedKeys())).containsExactlyInAnyOrder(0, 1, 2, 3, 4);
                for (PrimaryKey pk : second.memtableSharedKeys())
                {
                    int k = Int32Type.instance.compose(pk.partitionKey().getKey());
                    assertThat(first.memtableSharedKeys().contains(pk)).isEqualTo(k < 3);
                }
            }
        }
    }

    @Test
    public void testBackgroundSyncCatchesUp() throws Throwable
    {
        sharedRows.setForegroundSyncNanosForTesting(0L);
        // More rows than one run of the background sync takes
        insert(1000, 6000);
        insert(50, 150);
        assertThat(acquireSnapshot(cfs, sharedRows)).isNull();
        sharedRows.awaitBackgroundMemtableSync();
        assertSharedKeys(50, 150);

        // The SSTable of a compaction is synced without a query
        insert(150, 160);
        Injections.Hold hold = holdBackgroundSync();
        assertThat(acquireSnapshot(cfs, sharedRows)).isNull();
        hold.awaitHeld();
        compact();
        assertThat(cfs.getLiveSSTables()).hasSize(1);
        hold.release();
        sharedRows.awaitBackgroundMemtableSync();
        assertSharedKeys(50, 160);

        // A query during a sync has the rows synced that were written since the sync began
        insert(160, 170);
        Injections.Hold secondHold = holdBackgroundSync();
        assertThat(acquireSnapshot(cfs, sharedRows)).isNull();
        secondHold.awaitHeld();
        insert(170, 180);
        assertThat(acquireSnapshot(cfs, sharedRows)).isNull();
        secondHold.release();
        sharedRows.awaitBackgroundMemtableSync();
        assertSharedKeys(50, 180);
    }

    @Test
    public void testDiscardDuringBackgroundSync() throws Throwable
    {
        Injections.Hold hold = startHeldBackgroundSync();
        flush();
        // The memory of the memtable can't be reclaimed while the sync reads its keys
        OpOrder.Barrier reads = cfs.readOrdering.newBarrier();
        reads.issue();
        assertThat(reads.allPriorOpsAreFinished()).isFalse();

        hold.release();
        sharedRows.awaitBackgroundMemtableSync();
        reads.await();
        sharedRows.awaitBackgroundCompare();
        assertThat(execute("SELECT k FROM %s ORDER BY (title ^ 3.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 10")).hasSize(10);
    }

    @Test
    public void testCloseDuringBackgroundSync() throws Throwable
    {
        List<SSTableContext> contexts = new ArrayList<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            contexts.add(StorageAttachedIndexGroup.getIndexGroup(cfs).sstableContextManager().getContext(sstable));

        Injections.Hold hold = startHeldBackgroundSync();
        sharedRows.close();

        hold.release();
        sharedRows.awaitBackgroundMemtableSync();
        // Nothing but the sync could still hold the contexts after the drop
        dropTable("DROP TABLE %s");
        for (SSTableContext context : contexts)
            waitForAssert(() -> assertThat(context.isCleanedUp()).isTrue(), 60, TimeUnit.SECONDS);
    }

    private Injections.Hold startHeldBackgroundSync() throws Throwable
    {
        sharedRows.setForegroundSyncNanosForTesting(0L);
        insert(50, 150);
        Injections.Hold hold = holdBackgroundSync();
        assertThat(acquireSnapshot(cfs, sharedRows)).isNull();
        hold.awaitHeld();
        return hold;
    }

    private static Injections.Hold holdBackgroundSync() throws Throwable
    {
        Injections.Hold hold = Injections.newHold("memtable_sync")
                                         .add(InvokePointBuilder.newInvokePoint()
                                                                .onClass(SaiSharedRows.class.getName() + "$MemtableState")
                                                                .onMethod("syncNextChunk"))
                                         .build();
        Injections.inject(hold);
        return hold;
    }

    private void insert(int first, int end) throws Throwable
    {
        for (int k = first; k < end; k++)
            execute("INSERT INTO %s (k, title, body) VALUES (?, 'alpha filler', 'beta filler')", k);
    }

    private void assertSharedKeys(int first, int end) throws IOException
    {
        try (SaiSharedRows.QuerySnapshot snapshot = acquireSnapshot(cfs, sharedRows))
        {
            assertThat(snapshot).isNotNull();
            Set<Integer> expected = new HashSet<>();
            for (int k = first; k < end; k++)
                expected.add(k);
            assertThat(partitionIntKeys(snapshot.memtableSharedKeys())).isEqualTo(expected);
            for (SSTableReader sstable : cfs.getLiveSSTables())
                assertThat(snapshot.hasExclusions(sstable)).isTrue();
        }
    }

    private static SaiSharedRows sharedRows(ColumnFamilyStore cfs)
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertThat(group).isNotNull();
        SaiSharedRows sharedRows = group.getOrCreateSharedRows();
        assertThat(sharedRows).isNotNull();
        return sharedRows;
    }

    private static SaiSharedRows.QuerySnapshot acquireSnapshot(ColumnFamilyStore cfs, SaiSharedRows sharedRows) throws IOException
    {
        StorageAttachedIndexGroup group = StorageAttachedIndexGroup.getIndexGroup(cfs);
        assertThat(group).isNotNull();
        Map<Memtable, List<MemtableIndex>> byMemtable = new IdentityHashMap<>();
        for (StorageAttachedIndex index : group.getIndexes())
        {
            for (Map.Entry<Memtable, MemtableIndex> entry : index.getIndexContext().getLiveMemtables().entrySet())
            {
                if (!entry.getKey().isClean())
                    byMemtable.computeIfAbsent(entry.getKey(), k -> new ArrayList<>()).add(entry.getValue());
            }
        }
        return sharedRows.acquireSnapshot(cfs.getLiveSSTables(), byMemtable, new QueryContext());
    }

    private static Set<Integer> partitionIntKeys(Set<PrimaryKey> keys)
    {
        Set<Integer> result = new HashSet<>();
        for (PrimaryKey pk : keys)
            result.add(Int32Type.instance.compose(pk.partitionKey().getKey()));
        return result;
    }
}
