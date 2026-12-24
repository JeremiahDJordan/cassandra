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

import java.util.List;

import com.google.common.collect.ImmutableList;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assume.assumeTrue;

/**
 * Tests that the live data size of a memtable, and the on-heap memory it owns, are the same for the same rows, whether
 * a row was written once or merged from several writes.
 */
@RunWith(Parameterized.class)
public class MemtableLiveDataSizeTest extends CQLTester
{
    private static final String INSERT = "INSERT INTO %s (pk, ck, v) VALUES (0, ?, 1) USING TIMESTAMP ";

    @Parameterized.Parameter
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object> parameters()
    {
        return ImmutableList.of("SkipListMemtable", "TrieMemtableStage1", "TrieMemtable");
    }

    @Test
    public void testTtlAddedToRowMarker()
    {
        assertEquals(liveDataSize(INSERT + "2000 AND TTL 100000"),
                     liveDataSize(INSERT + "1000", INSERT + "2000 AND TTL 100000"));
    }

    @Test
    public void testTtlRemovedFromRowMarker()
    {
        assertEquals(liveDataSize(INSERT + "2000"),
                     liveDataSize(INSERT + "1000 AND TTL 100000", INSERT + "2000"));
    }

    @Test
    public void testRowDeletionOverRowMarkerWithTtl()
    {
        String delete = "DELETE FROM %s USING TIMESTAMP 2000 WHERE pk = 0 AND ck = ?";
        assertEquals(liveDataSize(delete),
                     liveDataSize(INSERT + "1000 AND TTL 100000", delete));
    }

    @Test
    public void testRowDeletionKeepingNewerCell()
    {
        String update = "UPDATE %s USING TIMESTAMP 3000 SET v = 2 WHERE pk = 0 AND ck = ?";
        String delete = "DELETE FROM %s USING TIMESTAMP 2000 WHERE pk = 0 AND ck = ?";
        assertEquals(liveDataSize(delete, update),
                     liveDataSize(INSERT + "1000 AND TTL 100000", update, delete));
    }

    @Test
    public void testRowDeletionOverCollection()
    {
        String delete = "DELETE FROM %s USING TIMESTAMP 2000 WHERE pk = 0 AND ck = ?";
        assertEquals(liveDataSize(delete),
                     liveDataSize("INSERT INTO %s (pk, ck, s) VALUES (0, ?, {1}) USING TIMESTAMP 1000", delete));
        assertEquals(liveDataSize(delete),
                     liveDataSize("UPDATE %s USING TIMESTAMP 1000 SET s = s + {1} WHERE pk = 0 AND ck = ?", delete));
    }

    private long liveDataSize(String... writes)
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, s set<int>, PRIMARY KEY (pk, ck)) WITH memtable = {'class': '" + memtable + "'}");
        for (int ck = 0; ck < 10; ck++)
        {
            for (String write : writes)
                execute(write, ck);
        }
        return getCurrentColumnFamilyStore().getCurrentMemtable().getLiveDataSize();
    }

    /**
     * A row marker that a write adds to an existing row is owned on-heap as when the row is written with it at once.
     */
    @Test
    public void testRowMarkerAddedToExistingRow()
    {
        assertSameOnHeap("UPDATE %s USING TIMESTAMP 1000 SET v = 1 WHERE pk = 0 AND ck = ?",
                         "INSERT INTO %s (pk, ck, v) VALUES (0, ?, 1) USING TIMESTAMP 1000");
    }

    /**
     * A row deletion that a write adds to an existing row is owned on-heap as when the row is written with it at once.
     */
    @Test
    public void testRowDeletionAddedToExistingRow()
    {
        assertSameOnHeap("UPDATE %s USING TIMESTAMP 1000 SET v = 1 WHERE pk = 0 AND ck = ?",
                         "DELETE FROM %s USING TIMESTAMP 500 WHERE pk = 0 AND ck = ?");
    }

    /**
     * Applies the two writes to each row of one table one after the other, and to each row of another table in one
     * batch, and checks that both tables own the same on-heap memory.
     */
    private void assertSameOnHeap(String first, String second)
    {
        assumeTrue(memtable.equals("TrieMemtable"));
        String merged = createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = {'class': '" + memtable + "'}");
        String batched = createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = {'class': '" + memtable + "'}");
        ColumnFamilyStore cfsMerged = getColumnFamilyStore(KEYSPACE, merged);
        ColumnFamilyStore cfsBatched = getColumnFamilyStore(KEYSPACE, batched);
        Util.flush(cfsMerged);
        Util.flush(cfsBatched);
        Memtable memtableMerged = cfsMerged.getTracker().getView().getCurrentMemtable();
        Memtable memtableBatched = cfsBatched.getTracker().getView().getCurrentMemtable();

        String mergedTable = KEYSPACE + '.' + merged;
        String batchedTable = KEYSPACE + '.' + batched;
        for (int ck = 0; ck < 50; ck++)
        {
            execute(String.format(first, mergedTable), ck);
            execute(String.format(second, mergedTable), ck);
            execute("BEGIN UNLOGGED BATCH " + String.format(first, batchedTable) + "; " + String.format(second, batchedTable) + "; APPLY BATCH", ck, ck);
        }

        assertSame(memtableMerged, cfsMerged.getTracker().getView().getCurrentMemtable());
        assertSame(memtableBatched, cfsBatched.getTracker().getView().getCurrentMemtable());
        assertEquals(memtable, memtableMerged.getClass().getSimpleName());
        assertEquals(Memtable.getMemoryUsage(memtableBatched).ownsOnHeap, Memtable.getMemoryUsage(memtableMerged).ownsOnHeap);
    }
}
