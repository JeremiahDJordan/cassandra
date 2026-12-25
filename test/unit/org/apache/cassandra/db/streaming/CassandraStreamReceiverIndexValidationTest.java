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

import com.google.common.collect.Iterables;

import org.apache.lucene.index.CorruptIndexException;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.io.sstable.CQLSSTableWriter;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableTxnSingleStreamWriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamSession;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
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
    public void testBuildsMissingIndexesOfEntireSSTable() throws Exception
    {
        ColumnFamilyStore cfs = createIndexedTable();
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, Collections.emptyList(), 2);

        receiver.received(incomingFile(true, Collections.singletonList(writeSSTableWithoutIndexes(cfs))));
        receiver.received(incomingFile(false, Collections.emptyList()));
        receiver.finished();

        assertRows(execute("SELECT * FROM %s WHERE v = 1"), row(1, 1));
        assertEquals(Iterables.getOnlyElement(cfs.getLiveSSTables()).bytesOnDisk(), cfs.metric.liveDiskSpaceUsed.getCount());
    }

    @Test
    public void testValidatesIndexesOfEntireSSTableWhenPartialOneArrivesLast() throws Exception
    {
        ColumnFamilyStore cfs = createIndexedTable();
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, Collections.emptyList(), 2);

        receiver.received(incomingFile(true, Collections.singletonList(writeSSTableWithCorruptIndex(cfs))));
        receiver.received(incomingFile(false, Collections.emptyList()));

        assertThatThrownBy(receiver::finished).hasRootCauseInstanceOf(CorruptIndexException.class);
        assertTrue(cfs.getLiveSSTables().isEmpty());
        receiver.abort();
    }

    private ColumnFamilyStore createIndexedTable()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        when(session.streamOperation()).thenReturn(StreamOperation.REPAIR);
        return getCurrentColumnFamilyStore();
    }

    private SSTableReader writeSSTableWithCorruptIndex(ColumnFamilyStore cfs) throws Exception
    {
        execute("INSERT INTO %s (pk, v) VALUES (1, 1)");
        flush();
        File directory = temporaryDirectory(cfs);
        for (File file : Iterables.getOnlyElement(cfs.getLiveSSTables()).descriptor.directory.tryList(f -> f.isFile()))
            Files.copy(file.toPath(), directory.toPath().resolve(file.name()));
        cfs.truncateBlocking();

        for (File file : directory.tryList(f -> f.name().contains("SAI") && !f.name().contains("Complete")))
            SAITester.CorruptionType.TRUNCATED_FOOTER.corrupt(file);
        return open(cfs, directory);
    }

    private static SSTableReader writeSSTableWithoutIndexes(ColumnFamilyStore cfs) throws Exception
    {
        String table = cfs.getKeyspaceName() + '.' + cfs.getTableName();
        File directory = temporaryDirectory(cfs);
        try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                       .inDirectory(directory)
                                                       .forTable("CREATE TABLE " + table + " (pk int PRIMARY KEY, v int)")
                                                       .using("INSERT INTO " + table + " (pk, v) VALUES (?, ?)")
                                                       .build())
        {
            writer.addRow(1, 1);
        }
        return open(cfs, directory);
    }

    private static File temporaryDirectory(ColumnFamilyStore cfs) throws Exception
    {
        File directory = new File(Files.createTempDirectory("stream").resolve(cfs.getKeyspaceName()).resolve(cfs.getTableName()));
        directory.tryCreateDirectories();
        return directory;
    }

    private static SSTableReader open(ColumnFamilyStore cfs, File directory)
    {
        Descriptor descriptor = Descriptor.fromFile(directory.tryList(file -> file.name().endsWith("Data.db"))[0]);
        return SSTableReader.openNoValidation(cfs, descriptor, cfs.metadata);
    }

    private static CassandraIncomingFile incomingFile(boolean entire, Collection<SSTableReader> sstables)
    {
        SSTableTxnSingleStreamWriter writer = mock(SSTableTxnSingleStreamWriter.class);
        when(writer.transferOwnershipTo(ArgumentMatchers.any(), ArgumentMatchers.any())).thenReturn(sstables);
        CassandraIncomingFile file = mock(CassandraIncomingFile.class);
        when(file.getSSTable()).thenReturn(writer);
        when(file.isEntireSSTable()).thenReturn(entire);
        return file;
    }
}
