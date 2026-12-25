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

package org.apache.cassandra.db.streaming;

import java.nio.file.Files;
import java.util.Collection;
import java.util.Collections;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.io.sstable.CQLSSTableWriter;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamSession;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class CassandraStreamReceiverIndexValidationTest extends CQLTester
{
    @Mock
    private StreamSession session;

    @Before
    public void setup()
    {
        MockitoAnnotations.initMocks(this);
    }

    @Test
    public void testValidatesIndexesOfEntireSSTableWhenPartialOneArrivesLast() throws Exception
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        when(session.streamOperation()).thenReturn(StreamOperation.REPAIR);
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, 2);

        receiver.received(incomingFile(true, Collections.singletonList(writeSSTableWithoutIndexes(cfs))));
        receiver.received(incomingFile(false, Collections.emptyList()));

        assertThatThrownBy(receiver::finished).hasMessageContaining("Incomplete per-SSTable index build");
        assertTrue(cfs.getLiveSSTables().isEmpty());
        receiver.abort();
    }

    private static SSTableReader writeSSTableWithoutIndexes(ColumnFamilyStore cfs) throws Exception
    {
        String table = cfs.keyspace.getName() + '.' + cfs.getTableName();
        File directory = new File(Files.createTempDirectory("stream").resolve(cfs.keyspace.getName()).resolve(cfs.getTableName()));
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
        SSTableMultiWriter writer = mock(SSTableMultiWriter.class);
        when(writer.finish(anyBoolean(), any())).thenReturn(sstables);
        CassandraIncomingFile file = mock(CassandraIncomingFile.class);
        when(file.getSSTable()).thenReturn(writer);
        when(file.isEntireSSTable()).thenReturn(entire);
        return file;
    }
}
