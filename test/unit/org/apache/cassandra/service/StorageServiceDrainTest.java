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

package org.apache.cassandra.service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.concurrent.Executors;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.stream.Collectors;

import org.slf4j.LoggerFactory;
import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.utils.concurrent.Refs;

import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.Expression.expr;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Functional test for StorageService drain() method.
 * Tests the actual drain behavior including state transitions, component shutdown,
 * and data flushing. This test class is separate because drain() shuts down the system
 * globally and cannot be run alongside other StorageService tests.
 */
public class StorageServiceDrainTest
{
    private static final String KEYSPACE = "StorageServiceDrainTest";
    private static final String TABLE = "Standard1";
    private static final String COLUMN = "column";
    private static final int ROWS = 1000;

    static EmbeddedCassandraService service;
    private static ListAppender<ILoggingEvent> logAppender;
    private static ColumnFamilyStore cfs;
    // a LocalStrategy keyspace a DSE 6 node leaves in the schema: drain flushes it although it owns no ranges (the
    // commit log recycling at the end of drain would flush it as well, so the drain progress count is what tells)
    private static ColumnFamilyStore dseLocalCfs;
    private static volatile int readMeterSyncs;
    private static volatile Refs<SSTableReader> obsoleteSSTableRefs;

    @BeforeClass
    public static void startup() throws IOException
    {
        service = ServerTestUtils.startEmbeddedCassandraService();

        // Create a test keyspace and table
        SchemaLoader.createKeyspace(KEYSPACE,
                                    KeyspaceParams.simple(1),
                                    SchemaLoader.standardCFMD(KEYSPACE, TABLE, 0, AsciiType.instance, BytesType.instance));

        cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE);

        SchemaLoader.createKeyspace("dse_system_local",
                                    KeyspaceParams.local(),
                                    SchemaLoader.standardCFMD("dse_system_local", TABLE, 0, AsciiType.instance, BytesType.instance));
        dseLocalCfs = Keyspace.open("dse_system_local").getColumnFamilyStore(TABLE);

        // Set up log capturing for StorageService
        logAppender = new ListAppender<>();
        logAppender.start();
        ((Logger) LoggerFactory.getLogger(StorageService.class)).addAppender(logAppender);
        ((Logger) LoggerFactory.getLogger(Keyspace.class)).addAppender(logAppender);
    }

    @AfterClass
    public static void tearDown()
    {
        if (logAppender != null)
        {
            ((Logger) LoggerFactory.getLogger(StorageService.class)).detachAppender(logAppender);
            ((Logger) LoggerFactory.getLogger(Keyspace.class)).detachAppender(logAppender);
            logAppender.stop();
        }
        Injections.deleteAll();
        if (service != null)
            service.stop();
    }

    public static void persistReadMeters()
    {
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            readMeterSyncs++;
            try
            {
                sstable.maybePersistSSTableReadMeter();
            }
            catch (RuntimeException e)
            {
                // a failed scheduled sync only logs the write error
            }
        }
    }

    public static void releaseObsoleteSSTables()
    {
        obsoleteSSTableRefs.release();
        LifecycleTransaction.waitForDeletions();
    }

    /**
     * Test drain functionality including SSTable import abort behavior.
     * This test verifies that:
     * 1. Service starts in NORMAL mode
     * 2. SSTable imports are aborted when drain starts
     * 3. Drain completes successfully and transitions to DRAINED mode
     * 4. All components are properly shut down
     * 5. No errors are logged
     * 6. SSTables obsoleted before drain are deleted
     */
    @Test
    public void testDrain() throws Throwable
    {
        // Verify initial state - service should be in NORMAL mode
        assertEquals("NORMAL", StorageService.instance.getOperationMode());
        assertFalse("Service should not be drained initially", StorageService.instance.isDrained());
        assertFalse("Service should not be draining initially", StorageService.instance.isDraining());
        assertTrue("Gossiper should be enabled initially", Gossiper.instance.isEnabled());
        assertFalse("Mutation executors should not be terminated initially", Stage.areMutationExecutorsTerminated());

        // the last references to sstables obsoleted by a compaction are released after drain's final write barrier
        for (String key : new String[]{ "compactedkey1", "compactedkey2" })
        {
            new RowUpdateBuilder(cfs.metadata.get(), 0, key)
                    .clustering("testcol")
                    .add("val", ByteBuffer.wrap("testvalue".getBytes()))
                    .build()
                    .apply();
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        }
        List<SSTableReader> obsoleteSSTables = new ArrayList<>(cfs.getLiveSSTables());
        assertEquals(2, obsoleteSSTables.size());
        obsoleteSSTableRefs = Refs.ref(obsoleteSSTables);
        cfs.forceMajorCompaction();
        Injections.inject(Injections.newCustom("release_obsolete_sstables_after_write_barrier")
                                    .add(newInvokePoint().onClass(StorageService.class).onMethod("drain").atInvoke(Stage.class.getName() + ".shutdownAndAwaitMutatingExecutors"))
                                    .add(newActionBuilder().actions().doAction(expr(StorageServiceDrainTest.class.getName()).method("releaseObsoleteSSTables").args()))
                                    .build());

        // the read meter syncs of the sstables, including the one drain flushes, come due after drain's final write
        // barrier
        DatabaseDescriptor.setSStableReadRatePersistenceEnabled(true);
        Injections.inject(Injections.newCustom("persist_read_meters_after_write_barrier")
                                    .add(newInvokePoint().onClass(StorageService.class).onMethod("drain").atInvoke(Stage.class.getName() + ".shutdownAndAwaitMutatingExecutors"))
                                    .add(newActionBuilder().actions().doAction(expr(StorageServiceDrainTest.class.getName()).method("persistReadMeters").args()))
                                    .build());

        final ColumnFamilyStore table = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE);

        // Verify import works before drain
        assertTrue(table
                .importNewSSTables(Collections.emptySet(), false, false, false, false, false, false, false)
                .isEmpty());

        // Write some data to ensure there's something to flush
        Mutation mutation = new RowUpdateBuilder(cfs.metadata.get(), 0, "testkey")
                           .clustering("testcol")
                           .add("val", ByteBuffer.wrap("testvalue".getBytes()))
                           .build();
        mutation.apply();
        new RowUpdateBuilder(dseLocalCfs.metadata.get(), 0, "testkey")
        .clustering("testcol")
        .add("val", ByteBuffer.wrap("testvalue".getBytes()))
        .build()
        .apply();

        // Verify there's data in the memtable before drain
        long memtableSizeBefore = cfs.metric.memtableLiveDataSize.getValue();
        assertTrue("Memtable should have data before drain", memtableSizeBefore > 0);
        assertTrue("Memtable of the DSE local keyspace should have data before drain", dseLocalCfs.metric.memtableLiveDataSize.getValue() > 0);

        // Start drain in background thread
        Executors.newSingleThreadExecutor().execute(() -> {
                try
                {
                    StorageService.instance.drain();
                }
                catch (final Exception exception)
                {
                    throw new RuntimeException(exception);
                }});

        // Wait until draining starts
        while (!StorageService.instance.isDraining())
            Thread.yield();

        // Verify that SSTable imports are aborted during drain
        assertThatThrownBy(() -> table
                .importNewSSTables(Collections.emptySet(), false, false, false, false, false, false, false))
                .isInstanceOf(RuntimeException.class)
                .hasCauseInstanceOf(InterruptedException.class);

        // Wait for drain to complete
        while (!StorageService.instance.isDrained())
            Thread.yield();

        // Verify final state - service should be DRAINED
        assertEquals("DRAINED", StorageService.instance.getOperationMode());
        assertTrue("Service should be drained", StorageService.instance.isDrained());
        assertFalse("Service should not be draining after drain completes", StorageService.instance.isDraining());

        // Verify components are properly shut down
        assertFalse("Gossiper should be disabled after drain", Gossiper.instance.isEnabled());
        assertTrue("Mutation executors should be terminated after drain", Stage.areMutationExecutorsTerminated());

        // Verify data was flushed - memtable should be empty
        long memtableSizeAfter = cfs.metric.memtableLiveDataSize.getValue();
        assertEquals("Memtable should be empty after drain", 0, memtableSizeAfter);
        assertEquals("Memtable of the DSE local keyspace should be empty after drain", 0, (long) dseLocalCfs.metric.memtableLiveDataSize.getValue());
        assertFalse("The DSE local keyspace should have been flushed", dseLocalCfs.getLiveSSTables().isEmpty());
        // the drain loop itself counted (and flushed) the tables of every distributed keyspace, the DSE local one included
        int distributedTables = 0;
        for (Keyspace keyspace : Keyspace.distributed())
            distributedTables += keyspace.getColumnFamilyStores().size();
        int nonLocalStrategyTables = 0;
        for (Keyspace keyspace : Keyspace.nonLocalStrategy())
            nonLocalStrategyTables += keyspace.getColumnFamilyStores().size();
        assertTrue("dse_system_local is not among the keyspaces that own ranges", nonLocalStrategyTables < distributedTables);
        assertEquals("Drained 0/" + distributedTables + " ColumnFamilies", StorageService.instance.getDrainProgress());

        // other threads may log meanwhile: read the events under the appender's lock
        List<ILoggingEvent> events;
        synchronized (logAppender)
        {
            events = new ArrayList<>(logAppender.list);
        }

        // Collect all INFO level log messages
        List<String> infoMessages = events.stream()
                .filter(event -> Level.INFO == event.getLevel())
                .map(ILoggingEvent::getFormattedMessage)
                .collect(Collectors.toList());

        assertTrue("Should log 'DRAINED'",
                  infoMessages.stream().anyMatch(msg -> msg.contains("DRAINED")));

        List<String> errorMessages = logAppender.list.stream()
                .filter(event -> Level.ERROR == event.getLevel())
                .map(ILoggingEvent::getFormattedMessage)
                .collect(Collectors.toList());
        assertTrue("Should log no errors: " + errorMessages, errorMessages.isEmpty());
        assertTrue("Read meter syncs should run after the final write barrier", readMeterSyncs > 0);

        for (SSTableReader sstable : obsoleteSSTables)
            assertFalse("Obsolete sstable should be deleted: " + sstable, sstable.descriptor.fileFor(Components.DATA).exists());
    }
}
