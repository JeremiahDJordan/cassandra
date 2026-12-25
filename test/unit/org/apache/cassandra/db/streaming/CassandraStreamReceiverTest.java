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

package org.apache.cassandra.db.streaming;

import java.nio.file.Files;
import java.util.Collection;
import java.util.Collections;
import java.util.Set;

import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.io.sstable.CQLSSTableWriter;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableTxnSingleStreamWriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamSession;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link org.apache.cassandra.db.streaming.CassandraStreamReceiver}
 */
public class CassandraStreamReceiverTest extends CQLTester
{
    @Mock
    private StreamSession session;

    private static final String CDC_TABLE = "cdc_table";
    private static final String MV_TABLE = "mv_table";
    private static final String CDC_MV_TABLE = "cdc_mv_table";
    private static final String NO_CDC_MV_TABLE = "no_cdc_mv_table";

    @BeforeClass
    public static void startup()
    {
        // building and dropping views needs system_distributed, which only exists once the node is started
        requireNetwork();
    }

    @Before
    public void setup()
    {
        // Set cdc_on_repair_enabled materialized_views_on_repair to true
        DatabaseDescriptor.setCDCOnRepairEnabled(true);
        DatabaseDescriptor.setMaterializedViewsOnRepairEnabled(true);
        // Enable materialized views
        DatabaseDescriptor.setMaterializedViewsEnabled(true);

        MockitoAnnotations.initMocks(this);
        QueryProcessor.executeInternal(String.format("CREATE TABLE IF NOT EXISTS %s.%s (pk int PRIMARY KEY, v int) WITH cdc=true", KEYSPACE, CDC_TABLE));
        QueryProcessor.executeInternal(String.format("CREATE TABLE IF NOT EXISTS %s.%s (pk int PRIMARY KEY, v int) WITH cdc=false", KEYSPACE, MV_TABLE));
        QueryProcessor.executeInternal(String.format("CREATE MATERIALIZED VIEW IF NOT EXISTS  %s.mv AS SELECT * FROM %s.%s WHERE pk IS NOT NULL PRIMARY KEY (pk)", KEYSPACE, KEYSPACE, MV_TABLE));
        QueryProcessor.executeInternal(String.format("CREATE TABLE IF NOT EXISTS  %s.%s (pk int PRIMARY KEY, v int) WITH cdc=true", KEYSPACE, CDC_MV_TABLE));
        QueryProcessor.executeInternal(String.format("CREATE MATERIALIZED VIEW IF NOT EXISTS  %s.mv2 AS SELECT * FROM %s.%s WHERE pk IS NOT NULL PRIMARY KEY (pk)", KEYSPACE, KEYSPACE, CDC_MV_TABLE));
        QueryProcessor.executeInternal(String.format("CREATE TABLE IF NOT EXISTS  %s.%s (pk int PRIMARY KEY, v int) WITH cdc=false", KEYSPACE, NO_CDC_MV_TABLE));
    }

    @Test
    public void testRequiresWritePathRepair()
    {
        // given a CDC table with a materialized view attached to it.
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(CDC_MV_TABLE);
        when(session.streamOperation()).thenReturn(StreamOperation.REPAIR);
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, Collections.EMPTY_LIST, 1);

        // Should require write path since cdc_on_repair_enabled and materialized_views_on_repair_enabled are both true.
        assertTrue(receiver.requiresWritePath(cfs));
    }

    @Test
    public void testRequiresWritePathBulkLoad()
    {
        // given a CDC table with a materialized view attached to it.
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(CDC_MV_TABLE);
        when(session.streamOperation()).thenReturn(StreamOperation.BULK_LOAD);
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, Collections.EMPTY_LIST, 1);

        // Should require write path since cdc_on_repair_enabled and materialized_views_on_repair_enabled are both true.
        assertTrue(receiver.requiresWritePath(cfs));
    }

    @Test
    public void testDoesNotRequireWritePathNoCDCOrMV()
    {
        // Given cdc_on_repaired_enabled and materialized_views_on_repair_enabled are false
        // requiresWritePath should still return false for a non-CDC table.
        DatabaseDescriptor.setCDCOnRepairEnabled(false);
        DatabaseDescriptor.setMaterializedViewsOnRepairEnabled(false);

        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(NO_CDC_MV_TABLE);
        when(session.streamOperation()).thenReturn(StreamOperation.BULK_LOAD);
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, Collections.EMPTY_LIST, 1);

        assertFalse(receiver.requiresWritePath(cfs));
    }

    @Test
    public void testRequiresWritePathRepairMVOnly()
    {
        // Given cdc_on_repaired_enabled and materialized_views_on_repair_enabled are true
        // requiresWritePath should return true for a table with materialized views.
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(MV_TABLE);
        when(session.streamOperation()).thenReturn(StreamOperation.REPAIR);
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, Collections.EMPTY_LIST, 1);

        assertTrue(receiver.requiresWritePath(cfs));
    }

    @Test
    public void testRequiresWritePathRepairCDCOnRepairEnabled()
    {
        // Given cdc_on_repaired_enabled and materialized_views_on_repair_enabled are true
        // requiresWritePath should return true for a table with CDC enabled.
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(CDC_TABLE);
        when(session.streamOperation()).thenReturn(StreamOperation.REPAIR);
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, Collections.EMPTY_LIST, 1);
        DatabaseDescriptor.setCDCOnRepairEnabled(true);
        assertTrue(receiver.requiresWritePath(cfs));
    }

    @Test
    public void testDoesNotRequireWritePathRepairCDCOnRepairEnabledFalse()
    {
        // Given cdc_on_repaired_enabled and materialized_views_on_repair_enabled are false
        // requiresWritePath should return false for a table with CDC enabled.
        DatabaseDescriptor.setCDCOnRepairEnabled(false);
        DatabaseDescriptor.setMaterializedViewsOnRepairEnabled(false);

        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(CDC_TABLE);
        when(session.streamOperation()).thenReturn(StreamOperation.BULK_LOAD);
        CassandraStreamReceiver receiver1 = new CassandraStreamReceiver(cfs, session, Collections.EMPTY_LIST, 1);
        assertFalse(receiver1.requiresWritePath(cfs));

        // When flipping cdc_on_repair_enabled to true
        // requiresWritePath should return true.
        DatabaseDescriptor.setCDCOnRepairEnabled(true);
        CassandraStreamReceiver receiver2 = new CassandraStreamReceiver(cfs, session, Collections.EMPTY_LIST, 1);
        assertTrue(receiver2.requiresWritePath(cfs));
    }

    /**
     * A row of a table with a materialized view, alive by an older cell under a row marker without TTL, and a streamed
     * sstable holding a newer row marker with a TTL and data without TTL: once that marker has expired, a read that
     * doesn't select the cell still finds the row while the streamed data is in the memtable.
     */
    @Test
    public void testRowAliveByOlderCellUnderStreamedExpiredMarker() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, r int, x int, PRIMARY KEY (k, c))");
        createView("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(currentTable());
        cfs.disableAutoCompaction();
        execute("INSERT INTO %s (k, c, r) VALUES (1, 1, 7) USING TIMESTAMP 1");
        execute("INSERT INTO %s (k, c) VALUES (1, 1) USING TIMESTAMP 10");
        flush();
        Set<SSTableReader> older = cfs.getLiveSSTables();
        execute("INSERT INTO %s (k, c) VALUES (1, 1) USING TIMESTAMP 20 AND TTL 1");
        execute("INSERT INTO %s (k, c, x) VALUES (2, 1, 1) USING TIMESTAMP 20");
        flush();
        SSTableReader streamed = Iterables.getOnlyElement(Sets.difference(cfs.getLiveSSTables(), older));
        cfs.getTracker().removeUnsafe(Collections.singleton(streamed));

        when(session.streamOperation()).thenReturn(StreamOperation.REPAIR);
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, Collections.EMPTY_LIST, 1);
        assertTrue(receiver.requiresWritePath(cfs));
        receiver.sstables.add(streamed);
        receiver.finished();
        Thread.sleep(2000);

        assertRows(execute("SELECT k, c, x FROM %s WHERE k = 1"), row(1, 1, null));
        assertRows(execute("SELECT k, c, x FROM %s WHERE k = 1 AND c = 1"), row(1, 1, null));
    }

    @Test
    public void testValidatesIndexesOfEntireSSTableWhenPartialOneArrivesLast() throws Exception
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        when(session.streamOperation()).thenReturn(StreamOperation.REPAIR);
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, Collections.emptyList(), 2);

        receiver.received(incomingFile(true, Collections.singletonList(writeSSTableWithoutIndexes(cfs))));
        receiver.received(incomingFile(false, Collections.emptyList()));

        assertThatThrownBy(receiver::finished).hasMessageContaining("Incomplete per-SSTable index build");
        assertTrue(cfs.getLiveSSTables().isEmpty());
        receiver.abort();
    }

    private static SSTableReader writeSSTableWithoutIndexes(ColumnFamilyStore cfs) throws Exception
    {
        String table = cfs.getKeyspaceName() + '.' + cfs.getTableName();
        File directory = new File(Files.createTempDirectory("stream").resolve(cfs.getKeyspaceName()).resolve(cfs.getTableName()));
        directory.tryCreateDirectories();
        try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                       .inDirectory(directory)
                                                       .forTable("CREATE TABLE " + table + " (pk int PRIMARY KEY, v int)")
                                                       .using("INSERT INTO " + table + " (pk, v) VALUES (?, ?)")
                                                       .build())
        {
            writer.addRow(1, 1);
        }
        Descriptor descriptor = Descriptor.fromFile(directory.tryList(file -> file.name().endsWith("Data.db"))[0]);
        return SSTableReader.openNoValidation(cfs, descriptor, cfs.metadata);
    }

    private static CassandraIncomingFile incomingFile(boolean entire, Collection<SSTableReader> sstables)
    {
        SSTableTxnSingleStreamWriter writer = mock(SSTableTxnSingleStreamWriter.class);
        when(writer.transferOwnershipTo(ArgumentMatchers.any())).thenReturn(sstables);
        CassandraIncomingFile file = mock(CassandraIncomingFile.class);
        when(file.getSSTable()).thenReturn(writer);
        when(file.isEntireSSTable()).thenReturn(entire);
        return file;
    }
}
