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
import java.util.concurrent.CompletableFuture;

import com.google.common.collect.Iterables;
import org.apache.lucene.index.CorruptIndexException;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndexBuilder;
import org.apache.cassandra.index.sai.disk.StorageAttachedIndexWriter;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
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
import static org.junit.Assert.assertEquals;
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

    @After
    public void deleteInjections()
    {
        Injections.deleteAll();
    }

    @Test
    public void testBuildsMissingIndexesOfEntireSSTable() throws Exception
    {
        ColumnFamilyStore cfs = createIndexedTable();
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, 2);

        receiver.received(incomingFile(true, Collections.singletonList(writeSSTableWithoutIndexes(cfs))));
        receiver.received(incomingFile(false, Collections.emptyList()));
        receiver.finished();

        assertRows(execute("SELECT * FROM %s WHERE v = 1"), row(1, 1, null));
        assertEquals(Iterables.getOnlyElement(cfs.getLiveSSTables()).bytesOnDisk(), cfs.metric.liveDiskSpaceUsed.getCount());
    }

    @Test
    public void testStoppedIndexBuildFailsStreamAndKeepsIndexQueryable() throws Throwable
    {
        ColumnFamilyStore cfs = createIndexedTable();
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, 1);
        receiver.received(incomingFile(true, Collections.singletonList(writeSSTableWithoutIndexes(cfs))));

        CompletableFuture<Void> finished = finishDuring(receiver, () -> CompactionManager.instance.stopCompaction("INDEX_BUILD"));

        assertThatThrownBy(finished::join).hasRootCauseInstanceOf(CompactionInterruptedException.class);
        assertTrue(cfs.getLiveSSTables().isEmpty());
        assertEmpty(execute("SELECT * FROM %s WHERE v = 1"));
        receiver.abort();
    }

    @Test
    public void testIndexCreatedDuringIndexBuildFailsStream() throws Throwable
    {
        ColumnFamilyStore cfs = createIndexedTable();
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, 1);
        receiver.received(incomingFile(true, Collections.singletonList(writeSSTableWithoutIndexes(cfs))));

        CompletableFuture<Void> finished = finishDuring(receiver, () -> createIndex("CREATE INDEX ON %s(w) USING 'sai'"));

        assertThatThrownBy(finished::join).hasMessageContaining("Incomplete per-column index build");
        assertTrue(cfs.getLiveSSTables().isEmpty());
        receiver.abort();
    }

    @Test
    public void testFailedIndexBuildFailsStreamAndKeepsIndexQueryable() throws Throwable
    {
        ColumnFamilyStore cfs = createIndexedTable();
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, 1);
        receiver.received(incomingFile(true, Collections.singletonList(writeSSTableWithoutIndexes(cfs))));

        Injections.inject(Injections.newCustom("fail_build")
                                    .add(InvokePointBuilder.newInvokePoint()
                                                           .onClass(StorageAttachedIndexWriter.class)
                                                           .onMethod("addRow"))
                                    .add(ActionBuilder.newActionBuilder().actions().doThrow(RuntimeException.class, Expression.quote("Injected failure")))
                                    .build());

        assertThatThrownBy(receiver::finished).hasRootCauseMessage("Injected failure");
        assertTrue(cfs.getLiveSSTables().isEmpty());
        assertEmpty(execute("SELECT * FROM %s WHERE v = 1"));
        receiver.abort();
    }

    @Test
    public void testIndexesOfSSTableAreNotReadBeforeItIsAdded() throws Exception
    {
        ColumnFamilyStore cfs = createIndexedTable();
        SSTableReader sstable = writeSSTableWithoutIndexes(cfs);

        cfs.indexManager.buildSSTableAttachedIndexesBlocking(Collections.singletonList(sstable));

        assertEmpty(execute("SELECT * FROM %s ORDER BY v LIMIT 1"));
        sstable.selfRef().release();
    }

    @Test
    public void testValidatesIndexesOfEntireSSTableWhenPartialOneArrivesLast() throws Exception
    {
        ColumnFamilyStore cfs = createIndexedTable();
        CassandraStreamReceiver receiver = new CassandraStreamReceiver(cfs, session, 2);

        receiver.received(incomingFile(true, Collections.singletonList(writeSSTableWithCorruptIndex(cfs))));
        receiver.received(incomingFile(false, Collections.emptyList()));

        assertThatThrownBy(receiver::finished).hasRootCauseInstanceOf(CorruptIndexException.class);
        assertTrue(cfs.getLiveSSTables().isEmpty());
        receiver.abort();
    }

    /**
     * Finishes the stream and runs the action while the receiver builds the missing indexes.
     */
    private static CompletableFuture<Void> finishDuring(CassandraStreamReceiver receiver, Runnable action) throws Throwable
    {
        Injections.Barrier holdBuild = Injections.newBarrier("hold_build", 2, false)
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(StorageAttachedIndexBuilder.class)
                                                                        .onMethod("indexSSTable"))
                                                 .build();
        Injections.inject(holdBuild);
        CompletableFuture<Void> finished = CompletableFuture.runAsync(receiver::finished);
        Util.spinAssertEquals(1L, holdBuild::getCount, 30);
        action.run();
        holdBuild.countDown();
        return finished;
    }

    private ColumnFamilyStore createIndexedTable()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int, w int)");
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
        String table = cfs.keyspace.getName() + '.' + cfs.getTableName();
        File directory = temporaryDirectory(cfs);
        try (CQLSSTableWriter writer = CQLSSTableWriter.builder()
                                                       .inDirectory(directory)
                                                       .forTable("CREATE TABLE " + table + " (pk int PRIMARY KEY, v int, w int)")
                                                       .using("INSERT INTO " + table + " (pk, v) VALUES (?, ?)")
                                                       .build())
        {
            writer.addRow(1, 1);
        }
        return open(cfs, directory);
    }

    private static File temporaryDirectory(ColumnFamilyStore cfs) throws Exception
    {
        File directory = new File(Files.createTempDirectory("stream").resolve(cfs.keyspace.getName()).resolve(cfs.getTableName()));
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
        SSTableMultiWriter writer = mock(SSTableMultiWriter.class);
        when(writer.finish(anyBoolean(), any())).thenReturn(sstables);
        CassandraIncomingFile file = mock(CassandraIncomingFile.class);
        when(file.getSSTable()).thenReturn(writer);
        when(file.isEntireSSTable()).thenReturn(entire);
        return file;
    }
}
