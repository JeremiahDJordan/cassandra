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

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.CURSORS_ENABLED;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Compaction, by cursors and by iterators, of the shadowable row deletions that Cassandra 3.x wrote to materialized
 * views before CASSANDRA-11500.
 */
public class CompactionCursorShadowableDeletionTest extends CQLTester
{
    /**
     * A newer row timestamp shadows the shadowable deletion of row (1, 1), but not the regular one of row (1, 2).
     */
    @Test
    public void testDeletionOlderThanRowTimestamp() throws Throwable
    {
        testDeletionOlderThanRowTimestamp(false);
        testDeletionOlderThanRowTimestamp(true);
    }

    private void testDeletionOlderThanRowTimestamp(boolean useCursors) throws Throwable
    {
        createTableWithShadowableDeletions(100);
        execute("UPDATE %s USING TIMESTAMP 50 SET v = 1 WHERE pk = 1 AND ck = 1");
        execute("UPDATE %s USING TIMESTAMP 120 SET v = 1 WHERE pk = 1 AND ck = 2");
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 150 WHERE pk = 1 AND ck = 2");
        flush();
        execute("INSERT INTO %s (pk, ck) VALUES (1, 1) USING TIMESTAMP 200");
        execute("INSERT INTO %s (pk, ck) VALUES (1, 2) USING TIMESTAMP 200");
        flush();

        compact(useCursors);
        assertRows(execute("SELECT * FROM %s"), row(1, 1, 1), row(1, 2, null));
    }

    /**
     * The deletion deletes the row it is newer than, and stays shadowable, so a later row timestamp still shadows it.
     */
    @Test
    public void testDeletionNewerThanRowTimestamp() throws Throwable
    {
        testDeletionNewerThanRowTimestamp(false);
        testDeletionNewerThanRowTimestamp(true);
    }

    private void testDeletionNewerThanRowTimestamp(boolean useCursors) throws Throwable
    {
        createTableWithShadowableDeletions(100);
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 1) USING TIMESTAMP 50");
        flush();

        compact(useCursors);
        assertEmpty(execute("SELECT * FROM %s"));

        execute("UPDATE %s USING TIMESTAMP 60 SET v = 2 WHERE pk = 1 AND ck = 1");
        flush();
        assertEmpty(execute("SELECT * FROM %s"));
        execute("INSERT INTO %s (pk, ck) VALUES (1, 1) USING TIMESTAMP 200");
        flush();

        compact(useCursors);
        assertRows(execute("SELECT * FROM %s"), row(1, 1, 2));
    }

    /**
     * Creates a table with an sstable that has shadowable deletions of rows (1, 1) and (1, 2). The memtable is a skip
     * list, as trie memtables turn shadowable deletions into regular ones.
     */
    private void createTableWithShadowableDeletions(long timestamp)
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH memtable = {'class': 'SkipListMemtable'}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Row.Deletion deletion = Row.Deletion.shadowable(new DeletionTime(timestamp, FBUtilities.nowInSeconds()));
        for (int ck = 1; ck <= 2; ck++)
        {
            Row row = BTreeRow.emptyDeletedRow(Clustering.make(ByteBufferUtil.bytes(ck)), deletion);
            new Mutation(PartitionUpdate.singleRowUpdate(cfs.metadata(), cfs.decorateKey(ByteBufferUtil.bytes(1)), row)).applyUnsafe();
        }
        flush();
    }

    private void compact(boolean useCursors) throws Throwable
    {
        try (WithProperties properties = new WithProperties())
        {
            properties.set(CURSORS_ENABLED, useCursors);
            withLogAppender(CompactionTask.class, appender -> {
                compact();
                String path = useCursors ? " by cursors" : " by iterators";
                assertTrue("Compaction did not run" + path,
                           appender.list.stream().anyMatch(event -> event.getFormattedMessage().contains(path)));
            });
        }
        assertEquals(1, getCurrentColumnFamilyStore().getLiveSSTables().size());
    }
}
