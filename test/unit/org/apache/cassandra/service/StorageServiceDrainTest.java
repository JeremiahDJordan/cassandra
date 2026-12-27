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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.utils.concurrent.Refs;
import org.slf4j.LoggerFactory;

import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.Expression.expr;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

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

    static EmbeddedCassandraService service;
    private static ListAppender<ILoggingEvent> logAppender;
    private static ColumnFamilyStore cfs;
    private static volatile Runnable readMeterSync;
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

    public static void captureReadMeterSync(Runnable sync)
    {
        readMeterSync = sync;
    }

    public static void runReadMeterSync()
    {
        try
        {
            readMeterSync.run();
        }
        catch (RuntimeException e)
        {
            // a failed scheduled sync only logs the write error
        }
    }

    public static void releaseObsoleteSSTables()
    {
        obsoleteSSTableRefs.release();
        LifecycleTransaction.waitForDeletions();
    }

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
                                    .add(newInvokePoint().onClass(StorageService.class).onMethod("doDrain").atInvoke(Stage.class.getName() + ".shutdownAndAwaitMutatingExecutors"))
                                    .add(newActionBuilder().actions().doAction(expr(StorageServiceDrainTest.class.getName()).method("releaseObsoleteSSTables").args()))
                                    .build());

        // the read meter sync of a flushed sstable comes due after drain's final write barrier
        Injections.inject(Injections.newCustom("capture_read_meter_sync")
                                    .add(newInvokePoint().onClass(SSTableReader.GlobalTidy.class, "1").onMethod("<init>").atExit())
                                    .add(newActionBuilder().actions().doAction(expr(StorageServiceDrainTest.class.getName()).method("captureReadMeterSync").args(Expression.THIS)))
                                    .build(),
                          Injections.newCustom("run_read_meter_sync_after_write_barrier")
                                    .add(newInvokePoint().onClass(StorageService.class).onMethod("doDrain").atInvoke(Stage.class.getName() + ".shutdownAndAwaitMutatingExecutors"))
                                    .add(newActionBuilder().actions().doAction(expr(StorageServiceDrainTest.class.getName()).method("runReadMeterSync").args()))
                                    .build());
        new RowUpdateBuilder(cfs.metadata.get(), 0, "flushedkey")
                .clustering("testcol")
                .add("val", ByteBuffer.wrap("testvalue".getBytes()))
                .build()
                .apply();
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
        assertNotNull(readMeterSync);

        // Write some data to ensure there's something to flush
        Mutation mutation = new RowUpdateBuilder(cfs.metadata.get(), 0, "testkey")
                           .clustering("testcol")
                           .add("val", ByteBuffer.wrap("testvalue".getBytes()))
                           .build();
        mutation.apply();

        // Verify there's data in the memtable before drain
        long memtableSizeBefore = cfs.metric.memtableLiveDataSize.getValue();
        assertTrue("Memtable should have data before drain", memtableSizeBefore > 0);

        // delayed and periodic tasks, like a postponed schema pull or the default role setup, are dropped and don't
        // hold drain up until they are due
        ScheduledFuture<?> delayedOptionalTask = ScheduledExecutors.optionalTasks.schedule(() -> {}, 5, TimeUnit.MINUTES);
        List<ScheduledFuture<?>> delayedTasks = Arrays.asList(ScheduledExecutors.nonPeriodicTasks.schedule(() -> {}, 5, TimeUnit.MINUTES),
                                                              ScheduledExecutors.scheduledTasks.schedule(() -> {}, 5, TimeUnit.MINUTES),
                                                              ScheduledExecutors.scheduledTasks.scheduleAtFixedRate(() -> {}, 5, 5, TimeUnit.MINUTES),
                                                              delayedOptionalTask);

        // a task running when drain starts completes without being interrupted, and its writes are applied
        CountDownLatch started = new CountDownLatch(1);
        AtomicBoolean interrupted = new AtomicBoolean();
        Future<?> running = ScheduledExecutors.optionalTasks.submit(() -> {
            started.countDown();
            try
            {
                delayedOptionalTask.get(30, TimeUnit.SECONDS);
            }
            catch (CancellationException e)
            {
                // dropped by drain, which then waits for this task
            }
            catch (InterruptedException e)
            {
                interrupted.set(true);
            }
            new RowUpdateBuilder(cfs.metadata.get(), 0, "runningtaskkey")
                    .clustering("testcol")
                    .add("val", ByteBuffer.wrap("testvalue".getBytes()))
                    .build()
                    .apply();
            return null;
        });
        assertTrue(started.await(10, TimeUnit.SECONDS));

        logAppender.list.clear();

        long start = System.nanoTime();
        StorageService.instance.drain();
        assertTrue("Drain should not wait for delayed tasks",
                   System.nanoTime() - start < TimeUnit.SECONDS.toNanos(30));
        for (ScheduledFuture<?> task : delayedTasks)
            assertTrue("Drain should drop delayed tasks", task.isCancelled());
        assertTrue("Drain should wait for running tasks", running.isDone());
        running.get();
        assertFalse("Drain should not interrupt running tasks", interrupted.get());
        ScheduledExecutors.scheduledFastTasks.submit(() -> {}).get(10, TimeUnit.SECONDS);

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

        // Collect all INFO level log messages
        List<String> infoMessages = logAppender.list.stream()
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

        for (SSTableReader sstable : obsoleteSSTables)
            assertFalse("Obsolete sstable should be deleted: " + sstable, sstable.descriptor.fileFor(Component.DATA).exists());
    }
}
