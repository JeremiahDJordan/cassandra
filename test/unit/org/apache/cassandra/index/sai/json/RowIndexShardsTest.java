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

package org.apache.cassandra.index.sai.json;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.memtable.AbstractShardedMemtable;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A JSON index of rows whose memtable has several shards.
 */
public class RowIndexShardsTest extends JsonIndexTester
{
    private static final int SHARDS = 8;

    private final String shardCount = AbstractShardedMemtable.SHARDED_MEMTABLE_CONFIG.getDefaultShardCount();

    @BeforeClass
    public static void allowRows()
    {
        CassandraRelevantProperties.JSON_INDEX_ROWS.setBoolean(true);
    }

    @After
    public void restore()
    {
        Injections.deleteAll();
        AbstractShardedMemtable.SHARDED_MEMTABLE_CONFIG.setDefaultShardCount(shardCount);
    }

    private void createTableOfRows() throws Throwable
    {
        // gives the node tokens, without which there is one shard
        requireNetwork();
        AbstractShardedMemtable.SHARDED_MEMTABLE_CONFIG.setDefaultShardCount(String.valueOf(SHARDS));
        createTable("CREATE TABLE %s (id int PRIMARY KEY, a int, b int)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s () USING '" + JsonIndex.class.getName() + "'");
        for (int id = 0; id < 100; id++)
            execute("INSERT INTO %s (id, a) VALUES (?, 1)", id);
        flush();
    }

    /**
     * Each of the shards has a part of the rows after which the memtable is compared.
     */
    @Test
    public void testRowsOfAllShardsStartComparison() throws Throwable
    {
        createTableOfRows();
        // the flush starts one, too
        Util.spinAssertEquals(0, () -> JsonIndexGroup.memtableComparer.getActiveTaskCount() + JsonIndexGroup.memtableComparer.getPendingTaskCount(), 60);
        JsonIndexGroup group = (JsonIndexGroup) getCurrentColumnFamilyStore().indexManager.listIndexGroups().iterator().next();
        Injections.Counter comparisons = Injections.newCounter("comparisons").add(InvokePointBuilder.newInvokePoint().onClass(JsonIndexGroup.class.getName()).onMethod("compareMemtablesNow").atEntry()).build();
        Injections.inject(comparisons);
        for (int id = 0; id < 4000; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        assertThat(comparisons.get()).isZero();
        for (int id = 4000; id < 4200; id++)
            execute("UPDATE %s SET b = 1 WHERE id = ?", id);
        Util.spinAssertEquals(1L, comparisons::get, 10);
        assertThat(group.existingDocuments(getCurrentColumnFamilyStore().getTracker().getView().getCurrentMemtable()).shards).hasSize(SHARDS);
        assertThat(execute("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"a\": 1, \"b\": 1}}')")).hasSize(100);
    }
}
