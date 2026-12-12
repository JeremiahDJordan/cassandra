/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.cassandra.db.commitlog;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Random;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.collect.ImmutableMap;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.Config.CommitLogSync;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.service.CassandraDaemon;
import org.apache.cassandra.service.StorageService;

/**
 * Since this test depends on byteman rules being setup during initialization, the daemon is initialized by the first
 * test to run rather than in a {@code @BeforeClass}, and each test restarts the commit log.
 */
@RunWith(BMUnitRunner.class)
@BMRules(rules = {@BMRule(name = "Acquire Semaphore before sync",
                          targetClass = "AbstractCommitLogService$SyncRunnable",
                          targetMethod = "run",
                          targetLocation = "AT INVOKE org.apache.cassandra.db.commitlog.CommitLog.sync(boolean)",
                          action = "org.apache.cassandra.db.commitlog.CommitLogSegmentBackpressureTest.allowSync.acquire()"),
                  @BMRule(name = "Release Semaphore after sync",
                          targetClass = "AbstractCommitLogService$SyncRunnable",
                          targetMethod = "run",
                          targetLocation = "AFTER INVOKE org.apache.cassandra.db.commitlog.CommitLog.sync(boolean)",
                          action = "org.apache.cassandra.db.commitlog.CommitLogSegmentBackpressureTest.allowSync.release()")})
public class CommitLogSegmentBackpressureTest
{
    //Block commit log service from syncing
    private static final Semaphore allowSync = new Semaphore(1);

    private static final String KEYSPACE1 = "CommitLogTest";
    private static final String STANDARD1 = "Standard1";
    private static final String STANDARD2 = "Standard2";

    private final static byte[] entropy = new byte[1024 * 256];

    private static final AtomicInteger failedHeaderWrites = new AtomicInteger();

    private static boolean initialized;

    @Test
    public void testCompressedCommitLogBackpressure() throws Throwable
    {
        Mutation m = initialize(5);

        Thread dummyThread = new Thread(() -> {
            for (int i = 0; i < 40; i++)
                CommitLog.instance.add(m);
        });

        try
        {
            // Makes sure any call to CommitLog.sync is blocking
            allowSync.acquire();

            dummyThread.start();

            AbstractCommitLogSegmentManager clsm = CommitLog.instance.getSegmentManager();

            Util.spinAssertEquals(5, () -> clsm.getActiveSegments().size(), 5);

            Thread.sleep(1000);

            // Should only be able to create 5 segments not 14 because it blocks waiting for truncation that never comes
            Assert.assertEquals(5, clsm.getActiveSegments().size());

            // Discard the currently active segments so allocation can continue.
            // Take snapshot of the list, otherwise this will also discard newly allocated segments.
            new ArrayList<>(clsm.getActiveSegments()).forEach( clsm::archiveAndDiscard );

            // The allocated count should reach the limit again.
            Util.spinAssertEquals(5, () -> clsm.getActiveSegments().size(), 5);
        }
        finally
        {
            // Allow the CommitLog.sync to perform normally.
            allowSync.release();
        }
        try
        {
            // Wait for the dummy thread to die
            dummyThread.join();
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    public void testCompressedCommitLogBelowBufferSpace() throws Throwable
    {
        Mutation m = initialize(16);

        Thread dummyThread = new Thread(() -> {
            for (int i = 0; i < 20; i++)
                CommitLog.instance.add(m);
        });

        allowSync.acquire();
        try
        {
            dummyThread.start();
            dummyThread.join(TimeUnit.SECONDS.toMillis(10));

            Assert.assertFalse(dummyThread.isAlive());
            Assert.assertTrue(CommitLog.instance.getSegmentManager().getActiveSegments().size() > 3);
        }
        finally
        {
            allowSync.release();
            dummyThread.join();
        }
    }

    @Test
    @BMRule(name = "Fail segment header writes",
            targetClass = "CommitLogSegment",
            targetMethod = "writeLogHeader",
            targetLocation = "AT ENTRY",
            condition = "org.apache.cassandra.db.commitlog.CommitLogSegmentBackpressureTest.failedHeaderWrites.getAndDecrement() > 0",
            action = "throw new org.apache.cassandra.io.FSWriteError(new java.io.IOException(\"No space left on device\"))")
    public void testFailedSegmentCreationReleasesBuffer() throws Throwable
    {
        Mutation m = initialize(3);

        AtomicReference<Throwable> error = new AtomicReference<>();
        Thread dummyThread = new Thread(() -> {
            try
            {
                for (int i = 0; i < 20; i++)
                    CommitLog.instance.add(m);
            }
            catch (Throwable t)
            {
                error.set(t);
            }
        });

        // A commit log error before the daemon has completed its setup kills the JVM
        CassandraDaemon daemon = new CassandraDaemon();
        daemon.completeSetup();
        StorageService.instance.registerDaemon(daemon);
        Config.CommitFailurePolicy policy = DatabaseDescriptor.getCommitFailurePolicy();
        DatabaseDescriptor.setCommitFailurePolicy(Config.CommitFailurePolicy.ignore);
        try
        {
            failedHeaderWrites.set(3);
            dummyThread.start();
            dummyThread.join(TimeUnit.SECONDS.toMillis(30));

            Assert.assertFalse(dummyThread.isAlive());
            Assert.assertNull(error.get());
            // every header write decrements the count, so all three failures happened and a later segment was created
            Assert.assertTrue(failedHeaderWrites.get() < 0);
        }
        finally
        {
            failedHeaderWrites.set(0);
            DatabaseDescriptor.setCommitFailurePolicy(policy);
        }
    }

    /**
     * Restarts the commit log with 1MiB compressed segments, 3 buffers kept for reuse and the given buffer space, and
     * returns a mutation of a quarter of a segment.
     */
    private static Mutation initialize(int bufferSpaceInMiB) throws Throwable
    {
        // Perform all initialization before making CommitLog.Sync blocking
        // Doing the initialization within the method guarantee that Byteman has performed its injections when we start
        if (!initialized)
        {
            new Random().nextBytes(entropy);
            DatabaseDescriptor.daemonInitialization();
            DatabaseDescriptor.setCommitLogCompression(new ParameterizedClass("LZ4Compressor", ImmutableMap.of()));
            DatabaseDescriptor.setCommitLogSegmentSize(1);
            DatabaseDescriptor.setCommitLogSync(CommitLogSync.periodic);
            DatabaseDescriptor.setCommitLogSyncPeriod(10 * 1000);
            DatabaseDescriptor.setCommitLogMaxCompressionBuffersPerPool(3);
            DatabaseDescriptor.initializeCommitLogDiskAccessMode();
            SchemaLoader.prepareServer();
            SchemaLoader.createKeyspace(KEYSPACE1,
                                        KeyspaceParams.simple(1),
                                        SchemaLoader.standardCFMD(KEYSPACE1, STANDARD1, 0, AsciiType.instance, BytesType.instance),
                                        SchemaLoader.standardCFMD(KEYSPACE1, STANDARD2, 0, AsciiType.instance, BytesType.instance));

            CompactionManager.instance.disableAutoCompaction();
            initialized = true;
        }
        DatabaseDescriptor.setCommitLogBufferSpace(bufferSpaceInMiB);
        CommitLog.instance.resetUnsafe(true);

        ColumnFamilyStore cfs1 = Keyspace.open(KEYSPACE1).getColumnFamilyStore(STANDARD1);
        return new RowUpdateBuilder(cfs1.metadata(), 0, "k").clustering("bytes")
                                                           .add("val", ByteBuffer.wrap(entropy))
                                                           .build();
    }
}
