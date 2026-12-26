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

import org.junit.Test;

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

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

public class MemtableIndexFailureTest extends CQLTester
{
    /**
     * A write whose index fails in {@link Index.Indexer#finish()} is already in the memtable, with a column that no
     * earlier write of the memtable has. The memtable still flushes, with that column.
     */
    @Test
    public void testFlushAfterIndexFailureInFinish() throws Throwable
    {
        for (String memtable : new String[]{ "skiplist", "skiplist_sharded" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, c int) WITH memtable = '" + memtable + "'");
            createIndex("CREATE CUSTOM INDEX ON %s(a) USING '" + FinishFailingIndex.class.getName() + "'");
            execute("INSERT INTO %s (k, a) VALUES (0, 0)");

            FinishFailingIndex.shouldFail = true;
            try
            {
                assertThatThrownBy(() -> execute("INSERT INTO %s (k, a, c) VALUES (1, 1, 1)"))
                .hasMessageContaining("Index failure");
            }
            finally
            {
                FinishFailingIndex.shouldFail = false;
            }

            assertRowsIgnoringOrder(execute("SELECT k, a, c FROM %s"), row(0, 0, null), row(1, 1, 1));
            flush();
            assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
            assertRowsIgnoringOrder(execute("SELECT k, a, c FROM %s"), row(0, 0, null), row(1, 1, 1));
        }
    }

    public static class FinishFailingIndex extends StubIndex
    {
        static volatile boolean shouldFail;

        public FinishFailingIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
        {
            super(baseCfs, metadata);
        }

        @Override
        public Indexer indexerFor(DecoratedKey key,
                                  RegularAndStaticColumns columns,
                                  int nowInSec,
                                  WriteContext ctx,
                                  IndexTransaction.Type transactionType)
        {
            return new Indexer()
            {
                public void finish()
                {
                    if (shouldFail)
                        throw new RuntimeException("Index failure");
                }

                public void begin() {}
                public void partitionDelete(DeletionTime deletionTime) {}
                public void rangeTombstone(RangeTombstone tombstone) {}
                public void insertRow(Row row) {}
                public void updateRow(Row oldRowData, Row newRowData) {}
                public void removeRow(Row row) {}
            };
        }
    }
}
