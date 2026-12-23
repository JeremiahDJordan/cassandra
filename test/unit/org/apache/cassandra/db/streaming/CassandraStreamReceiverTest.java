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

import java.util.Collections;
import java.util.Set;

import com.google.common.collect.Iterables;
import com.google.common.collect.Sets;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamSession;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link org.apache.cassandra.db.streaming.CassandraStreamReceiver}
 */
public class CassandraStreamReceiverTest extends CQLTester
{
    @Mock
    private StreamSession session;

    @BeforeClass
    public static void startup()
    {
        // building and dropping views needs system_distributed, which only exists once the node is started
        requireNetwork();
    }

    @Before
    public void setup()
    {
        MockitoAnnotations.initMocks(this);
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
        schemaChange(String.format("CREATE MATERIALIZED VIEW %s.%s AS SELECT * FROM %s.%s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)",
                                   KEYSPACE, createViewName(), KEYSPACE, currentTable()));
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
        // keeps the streamed data in the memtable
        ColumnFamilyStore withoutFlush = spy(cfs);
        doReturn(CommitLogPosition.NONE).when(withoutFlush).forceBlockingFlush(ColumnFamilyStore.FlushReason.STREAMS_RECEIVED);
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(withoutFlush, session, 1);
        receiver.sstables.add(streamed);
        receiver.finished();
        Thread.sleep(2000);

        assertRows(execute("SELECT k, c, x FROM %s WHERE k = 1"), row(1, 1, null));
        assertRows(execute("SELECT k, c, x FROM %s WHERE k = 1 AND c = 1"), row(1, 1, null));
    }
}
