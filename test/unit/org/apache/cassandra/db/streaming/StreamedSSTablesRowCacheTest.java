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

import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.RowCacheCQLTest.FailingIndex;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.service.CacheService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamSession;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.when;

public class StreamedSSTablesRowCacheTest extends CQLTester
{
    @Test
    public void testIndexFailureAfterSSTablesAreAdded()
    {
        CacheService.instance.setRowCacheCapacityInMB(1);
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) " +
                    "WITH caching = { 'keys': 'NONE', 'rows_per_partition': 'ALL' }");
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING '" + FailingIndex.class.getName() + '\'');
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 0)");
        flush();
        SSTableReader streamed = cfs.getLiveSSTables().iterator().next();
        cfs.clearUnsafe();

        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 1)");
        assertRows(execute("SELECT ck FROM %s WHERE pk = 0"), row(1));

        StreamSession session = Mockito.mock(StreamSession.class);
        when(session.streamOperation()).thenReturn(StreamOperation.REPAIR);
        when(session.createdAtNanos()).thenReturn(nanoTime());
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, Collections.emptyList(), 1);
        receiver.sstables.add(streamed);
        // without backups, because the sstable is added twice and its backup exists already
        boolean backups = DatabaseDescriptor.isIncrementalBackupsEnabled();
        DatabaseDescriptor.setIncrementalBackupsEnabled(false);
        FailingIndex.shouldFail = true;
        try
        {
            assertThatThrownBy(receiver::finished).hasStackTraceContaining("Index failure");
        }
        finally
        {
            FailingIndex.shouldFail = false;
            DatabaseDescriptor.setIncrementalBackupsEnabled(backups);
        }

        assertRows(execute("SELECT ck FROM %s WHERE pk = 0"), row(0), row(1));
    }
}
