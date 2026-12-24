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

package org.apache.cassandra.db.compaction.differential;

import java.util.Set;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.AbstractCompactionTask;
import org.apache.cassandra.db.compaction.CompactionIterator;
import org.apache.cassandra.db.compaction.CompactionStatistics;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.CompactionParams.TombstoneOption;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/** Pins which compactions run by cursors and which fall back to iterators. */
public class CursorSupportMatrixTest extends DifferentialCompactionTester
{
    @BeforeClass
    public static void startup()
    {
        requireNetwork();
    }

    /** Writes one row into each of two sstables, and asserts the path their compaction takes. */
    private void assertPath(boolean cursor, ColumnFamilyStore cfs, String insert) throws Throwable
    {
        cfs.disableAutoCompaction();
        for (int i = 0; i < 2; i++)
        {
            execute(insert, i);
            flush(KEYSPACE, cfs.getTableName());
        }
        assertPath(cursor, cfs, (txn, gcBefore) -> new CompactionTask(cfs, txn, gcBefore, false, cfs.getCompactionStrategy()));
    }

    private interface TaskCreator
    {
        AbstractCompactionTask create(LifecycleTransaction txn, long gcBefore);
    }

    private static void assertPath(boolean cursor, ColumnFamilyStore cfs, TaskCreator creator) throws Exception
    {
        Set<SSTableReader> inputs = cfs.getLiveSSTables();
        LifecycleTransaction txn = cfs.getTracker().tryModify(inputs, OperationType.COMPACTION);
        assertNotNull("unable to mark the inputs compacting", txn);
        CompactionStatistics statistics = new CompactionStatistics();
        AbstractCompactionTask task = creator.create(txn, cfs.getDefaultGcBefore(FBUtilities.nowInSeconds()));
        task.addObserver(statistics.observer());
        task.execute();
        statistics.assertPathRan(cursor);
    }

    @Test
    public void simpleTableSupported() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        assertPath(true, getCurrentColumnFamilyStore(), "INSERT INTO %s (pk, ck, v) VALUES (1, ?, 'x')");
    }

    @Test
    public void everyStrategySupported() throws Throwable
    {
        for (String strategy : new String[]{ "SizeTieredCompactionStrategy", "LeveledCompactionStrategy",
                                             "TimeWindowCompactionStrategy", "UnifiedCompactionStrategy" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH compaction = {'class': '" + strategy + "'}");
            assertPath(true, getCurrentColumnFamilyStore(), "INSERT INTO %s (pk, ck, v) VALUES (1, ?, 'x')");
        }
    }

    @Test
    public void countersSupported() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, c counter, PRIMARY KEY (pk, ck))");
        assertPath(true, getCurrentColumnFamilyStore(), "UPDATE %s SET c = c + 1 WHERE pk = 1 AND ck = ?");
    }

    @Test
    public void disabledByProperty() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
        try
        {
            ALLOW_CURSOR_COMPACTION.setBoolean(false);
            assertPath(false, getCurrentColumnFamilyStore(), "INSERT INTO %s (pk, ck, v) VALUES (1, ?, 'x')");
        }
        finally
        {
            ALLOW_CURSOR_COMPACTION.reset();
        }
    }

    /** An indexed table keeps the iterator path. */
    @Test
    public void indexesUnsupported() throws Throwable
    {
        for (String index : new String[]{ "sai", "legacy_local_table" })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
            createIndex("CREATE INDEX ON %s (v) USING '" + index + "'");
            assertPath(false, getCurrentColumnFamilyStore(), "INSERT INTO %s (pk, ck, v) VALUES (1, ?, 'x')");
        }
    }

    /** A view with a base non-key column in its primary key enforces strict liveness, and keeps the iterator path. */
    @Test
    public void strictLivenessUnsupported() throws Throwable
    {
        for (boolean strict : new boolean[]{ true, false })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
            String view = createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s " +
                                     "WHERE pk IS NOT NULL AND ck IS NOT NULL AND v IS NOT NULL " +
                                     "PRIMARY KEY " + (strict ? "(v, pk, ck)" : "(ck, pk)"));
            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, view);
            assertEquals(strict, cfs.metadata().enforceStrictLiveness());
            assertPath(!strict, cfs, "INSERT INTO %s (pk, ck, v) VALUES (1, ?, 1)");
        }
    }

    /** Garbage collection needs the overlapping sstables' data, which only the iterator path reads. */
    @Test
    public void garbageSkippingUnsupported() throws Throwable
    {
        for (TombstoneOption option : new TombstoneOption[]{ TombstoneOption.ROW, TombstoneOption.CELL })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            cfs.disableAutoCompaction();
            execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 'x')");
            flush();
            assertPath(false, cfs, (txn, gcBefore) -> CompactionTask.forGarbageCollection(cfs, txn, gcBefore, option));

            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck)) " +
                        "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'provide_overlapping_tombstones': '" + option + "'}");
            assertPath(false, getCurrentColumnFamilyStore(), "INSERT INTO %s (pk, ck, v) VALUES (1, ?, 'x')");
        }
    }

    /** Paxos state has a purger of its own, which only the iterator path has. */
    @Test
    public void tableSpecificPurgerUnsupported() throws Throwable
    {
        ColumnFamilyStore paxos = ColumnFamilyStore.getIfExists(SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.PAXOS);
        Config.PaxosStatePurging originalPurging = DatabaseDescriptor.paxosStatePurging();
        DatabaseDescriptor.setPaxosStatePurging(Config.PaxosStatePurging.gc_grace);
        try
        {
            assertTrue(CompactionIterator.hasTableSpecificPurger(paxos.metadata()));
            assertPaxosCompactsByIterators(paxos);
        }
        finally
        {
            DatabaseDescriptor.setPaxosStatePurging(originalPurging);
        }
    }

    private void assertPaxosCompactsByIterators(ColumnFamilyStore paxos) throws Throwable
    {
        paxos.disableAutoCompaction();
        paxos.truncateBlocking();
        for (int i = 0; i < 2; i++)
        {
            QueryProcessor.executeInternal("INSERT INTO system.paxos (row_key, cf_id) VALUES (?, ?)", ByteBufferUtil.bytes(i), UUID.randomUUID());
            flush(SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.PAXOS);
        }
        assertPath(false, paxos, (txn, gcBefore) -> new CompactionTask(paxos, txn, gcBefore, false, null));
    }

    /** A compaction that ignores gc_grace_seconds for some keys purges only the tombstones of those keys, on both paths. */
    @Test
    public void ignoreGcGraceForAnyKey() throws Throwable
    {
        for (boolean cursor : new boolean[]{ true, false })
        {
            createTable("CREATE TABLE %s (pk int, ck int, v text, PRIMARY KEY (pk, ck))");
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            cfs.disableAutoCompaction();
            for (int pk = 0; pk < 3; pk++)
                execute("INSERT INTO %s (pk, ck, v) VALUES (?, 1, 'x')", pk);
            flush();
            execute("DELETE FROM %s WHERE pk = 1 AND ck = 1");
            execute("DELETE FROM %s WHERE pk = 2 AND ck = 1");
            flush();

            try
            {
                ALLOW_CURSOR_COMPACTION.setBoolean(cursor);
                cfs.forceCompactionKeysIgnoringGcGrace("1");
            }
            finally
            {
                ALLOW_CURSOR_COMPACTION.reset();
            }
            long rows = 0;
            for (SSTableReader sstable : cfs.getLiveSSTables())
                rows += sstable.getTotalRows();
            assertEquals("the row of pk 0 and the tombstone of pk 2 are left, cursor=" + cursor, 2, rows);
        }
    }
}
