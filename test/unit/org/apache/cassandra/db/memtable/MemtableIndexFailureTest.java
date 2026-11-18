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
package org.apache.cassandra.db.memtable;

import java.util.List;

import com.google.common.collect.ImmutableList;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

@RunWith(Parameterized.class)
public class MemtableIndexFailureTest extends CQLTester
{
    @Parameterized.Parameter()
    public String memtable;

    @Parameterized.Parameters(name = "{0}")
    public static List<Object> parameters()
    {
        return ImmutableList.of("SkipListMemtable", "TrieMemtable");
    }

    /**
     * A write whose index fails in {@link Index.Indexer#finish()} is already in the memtable, with a column that no
     * earlier write of the memtable has. The memtable still flushes, with that column.
     */
    @Test
    public void testFlushAfterIndexFailureInFinish() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, c int) WITH memtable = { 'class': '" + memtable + "' }");
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING '" + FailingIndex.class.getName() + "'");
        execute("INSERT INTO %s (k, a) VALUES (0, 0)");

        assertFails("finish", "INSERT INTO %s (k, a, c) VALUES (1, 1, 1)");

        assertRowsIgnoringOrder(execute("SELECT k, a, c FROM %s"), row(0, 0, null), row(1, 1, 1));
        flush();
        assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
        assertRowsIgnoringOrder(execute("SELECT k, a, c FROM %s"), row(0, 0, null), row(1, 1, 1));
    }

    /**
     * The memtable has a row that a tombstone in an sstable deletes. A write to another partition whose index fails
     * before the memtable applied it doesn't let a compaction purge that tombstone.
     */
    @Test
    public void testTombstoneIsNotPurgedAfterIndexFailureInBegin() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int) WITH gc_grace_seconds = 0 AND memtable = { 'class': '" + memtable + "' }");
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING '" + FailingIndex.class.getName() + "'");
        disableCompaction();
        long timestamp = FBUtilities.timestampMicros();
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE k = 0", timestamp);
        flush();
        execute("INSERT INTO %s (k, a) VALUES (0, 0) USING TIMESTAMP ?", timestamp - 1);

        assertFails("begin", "INSERT INTO %s (k, a) VALUES (1, 1)");

        // until the tombstone is older than gc_grace_seconds
        Thread.sleep(2000);
        compact();
        assertEmpty(execute("SELECT k, a FROM %s"));
    }

    private void assertFails(String indexerMethod, String query)
    {
        FailingIndex.failingMethod = indexerMethod;
        try
        {
            assertThatThrownBy(() -> execute(query)).hasMessageContaining("Index failure");
        }
        finally
        {
            FailingIndex.failingMethod = null;
        }
    }

    public static class FailingIndex extends StubIndex
    {
        static volatile String failingMethod;

        public FailingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public Indexer indexerFor(DecoratedKey key,
                                  RegularAndStaticColumns columns,
                                  int nowInSec,
                                  WriteContext ctx,
                                  IndexTransaction.Type transactionType,
                                  Memtable memtable)
        {
            return new Indexer()
            {
                public void begin()
                {
                    maybeFail("begin");
                }

                public void finish()
                {
                    maybeFail("finish");
                }

                public void partitionDelete(DeletionTime deletionTime) {}
                public void rangeTombstone(RangeTombstone tombstone) {}
                public void insertRow(Row row) {}
                public void updateRow(Row oldRowData, Row newRowData) {}
                public void removeRow(Row row) {}
            };
        }

        private static void maybeFail(String method)
        {
            if (method.equals(failingMethod))
                throw new RuntimeException("Index failure");
        }
    }
}
