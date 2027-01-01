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

package org.apache.cassandra.db.memtable;

import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class TrieMemtableReferencesTest extends CQLTester
{
    /// A memtable has many shards, and each can go without a write for a long time.
    @Test
    public void testMemtableReleasesWhatWritesNeed()
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, v blob, PRIMARY KEY (pk, ck)) WITH memtable = 'trie'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING '" + ReferencedIndex.class.getName() + "'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertTrue(cfs.getCurrentMemtable() instanceof TrieMemtable);

        ReferencedIndex.indexers.clear();
        List<WeakReference<?>> values = new ArrayList<>();
        for (long ck = 0; ck < 3; ck++)
            values.add(writeValue(cfs, ck));
        assertFalse(ReferencedIndex.indexers.isEmpty());

        Awaitility.await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> {
            System.gc();
            assertEquals("values, indexers", "0, 0", countHeld(values) + ", " + countHeld(ReferencedIndex.indexers));
        });
        assertEquals(3, execute("SELECT * FROM %s").size());
    }

    private static WeakReference<?> writeValue(ColumnFamilyStore cfs, long ck)
    {
        byte[] value = new byte[100_000];
        // the deletion is of other rows, and has cursors of its own
        new RowUpdateBuilder(cfs.metadata(), FBUtilities.timestampMicros(), 1L).clustering(ck)
                                                                               .add("v", ByteBuffer.wrap(value))
                                                                               .addRangeTombstone(3L, 4L)
                                                                               .build()
                                                                               .applyUnsafe();
        return new WeakReference<>(value);
    }

    private static long countHeld(List<WeakReference<?>> references)
    {
        return references.stream().filter(reference -> reference.get() != null).count();
    }

    public static class ReferencedIndex extends StubIndex
    {
        private static final List<WeakReference<?>> indexers = new CopyOnWriteArrayList<>();

        public ReferencedIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public Indexer indexerFor(DecoratedKey key,
                                  RegularAndStaticColumns columns,
                                  long nowInSec,
                                  WriteContext ctx,
                                  IndexTransaction.Type transactionType,
                                  Memtable memtable)
        {
            Indexer indexer = new Indexer() {};
            indexers.add(new WeakReference<>(indexer));
            return indexer;
        }
    }
}
