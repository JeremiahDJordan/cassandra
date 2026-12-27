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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.awaitility.Awaitility;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.Util;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.tools.ToolRunner;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.concurrent.Refs;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.Expression.expr;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class StorageServiceDrainTest
{
    private static final String KEYSPACE = "keyspace";
    private static final String TABLE = "table";
    private static final String COLUMN = "column";
    private static final int ROWS = 1000;

    private static ListAppender<ILoggingEvent> logAppender;
    private static volatile ColumnFamilyStore cfs;
    private static volatile int readMeterSyncs;
    private static volatile Refs<SSTableReader> obsoleteSSTableRefs;

    @Before
    public void before() throws Exception
    {
        ServerTestUtils.prepareServerNoRegister();
        DatabaseDescriptor.setTransientReplicationEnabledUnsafe(true);

        CommitLog.instance.start();

        CompactionManager.instance.disableAutoCompaction();

        SchemaLoader.prepareServer();
        CQLTester.startJMXServer();
        StorageService.instance.registerMBeans();
        SchemaLoader.createKeyspace(KEYSPACE, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE, TABLE));
        StorageService.instance.unsafeSetInitialized();


        final ColumnFamilyStore table = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE);
        for (int row = 0; row < ROWS; row++)
        {
            final ByteBuffer value = ByteBufferUtil.bytes(String.valueOf(row));
            new RowUpdateBuilder(table.metadata(), System.currentTimeMillis(), value)
                    .clustering(ByteBufferUtil.bytes(COLUMN))
                    .add("val", value)
                    .build()
                    .applyUnsafe();
        }
        Util.flush(table);
    }

    @AfterClass
    public static void afterClass()
    {
        if (logAppender != null)
        {
            ((Logger) LoggerFactory.getLogger(Keyspace.class)).detachAppender(logAppender);
            logAppender.stop();
        }
        Injections.deleteAll();
        CQLTester.tearDownClass();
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

    @Test
    public void testDrain() throws Throwable
    {
        final ColumnFamilyStore table = Keyspace.open(KEYSPACE).getColumnFamilyStore(TABLE);
        cfs = table;

        logAppender = new ListAppender<>();
        logAppender.start();
        ((Logger) LoggerFactory.getLogger(Keyspace.class)).addAppender(logAppender);

        // the last references to sstables obsoleted by a compaction are released after drain's final write barrier
        final ByteBuffer key = ByteBufferUtil.bytes("compacted");
        new RowUpdateBuilder(table.metadata(), System.currentTimeMillis(), key)
                .clustering(ByteBufferUtil.bytes(COLUMN))
                .add("val", key)
                .build()
                .applyUnsafe();
        Util.flush(table);
        List<SSTableReader> obsoleteSSTables = new ArrayList<>(table.getLiveSSTables());
        assertEquals(2, obsoleteSSTables.size());
        obsoleteSSTableRefs = Refs.ref(obsoleteSSTables);
        table.forceMajorCompaction();
        Injections.inject(Injections.newCustom("release_obsolete_sstables_after_write_barrier")
                                    .add(newInvokePoint().onClass(StorageService.class).onMethod("doDrain").atInvoke(Stage.class.getName() + ".shutdownAndAwaitMutatingExecutors"))
                                    .add(newActionBuilder().actions().doAction(expr(StorageServiceDrainTest.class.getName()).method("releaseObsoleteSSTables").args()))
                                    .build());

        // the read meter syncs of the sstables come due after drain's final write barrier
        DatabaseDescriptor.setSStableReadRatePersistenceEnabled(true);
        Injections.inject(Injections.newCustom("persist_read_meters_after_write_barrier")
                                    .add(newInvokePoint().onClass(StorageService.class).onMethod("doDrain").atInvoke(Stage.class.getName() + ".shutdownAndAwaitMutatingExecutors"))
                                    .add(newActionBuilder().actions().doAction(expr(StorageServiceDrainTest.class.getName()).method("persistReadMeters").args()))
                                    .build());

        assertTrue(table
                .importNewSSTables(Collections.emptySet(), false, false, false, false, false, false, false)
                .isEmpty());

        Future<?> drain = Executors.newSingleThreadExecutor().submit(() -> {
                try
                {
                    ToolRunner.invokeNodetoolInJvm("drain").assertOnCleanExit();
                }
                catch (final Exception exception)
                {
                    throw new RuntimeException(exception);
                }});

        Awaitility.await()
                  .atMost(30, TimeUnit.SECONDS)
                  .until(StorageService.instance::isDraining);

        assertThatThrownBy(() -> table
                .importNewSSTables(Collections.emptySet(), false, false, false, false, false, false, false))
                .isInstanceOf(RuntimeException.class)
                .hasCauseInstanceOf(InterruptedException.class);

        drain.get(2, TimeUnit.MINUTES);
        assertTrue(StorageService.instance.isDrained());

        // other threads may log meanwhile: read the events under the appender's lock
        List<ILoggingEvent> events;
        synchronized (logAppender)
        {
            events = new ArrayList<>(logAppender.list);
        }
        List<String> errorMessages = events.stream()
                .filter(event -> Level.ERROR == event.getLevel())
                .map(ILoggingEvent::getFormattedMessage)
                .collect(Collectors.toList());
        assertTrue("Should log no errors: " + errorMessages, errorMessages.isEmpty());
        assertTrue("Read meter syncs should run after the final write barrier", readMeterSyncs > 0);

        for (SSTableReader sstable : obsoleteSSTables)
            assertFalse("Obsolete sstable should be deleted: " + sstable, sstable.descriptor.fileFor(Components.DATA).exists());
    }
}
