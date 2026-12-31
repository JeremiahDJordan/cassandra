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
package org.apache.cassandra.db.memtable;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;

import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class MemtableSwitchDuringSchemaChangeTest extends CQLTester
{
    private static final CountDownLatch created = new CountDownLatch(1);
    private static final CountDownLatch released = new CountDownLatch(1);
    private static volatile boolean holdNewMemtable;

    @BeforeClass
    public static void setUpFactory()
    {
        Memtable.Factory factory = TestMemtable.FACTORY;
        TestMemtable.FACTORY = (commitLogLowerBound, metadataRef, owner) -> {
            Memtable memtable = factory.create(commitLogLowerBound, metadataRef, owner);
            if (holdNewMemtable)
            {
                created.countDown();
                Uninterruptibles.awaitUninterruptibly(released, 1, TimeUnit.MINUTES);
            }
            return memtable;
        };
    }

    /** A flush that creates its new memtable before the change, and installs it before the change can switch it. */
    @Test
    public void testFlushDuringAChangeOfTheMemtableClass() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH memtable = 'test_fullname'");
        execute("INSERT INTO %s (pk, v) VALUES (0, 1)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();

        holdNewMemtable = true;
        CompletableFuture<Void> flush;
        CompletableFuture<Void> change;
        try
        {
            flush = CompletableFuture.runAsync(this::flush);
            assertTrue(created.await(30, TimeUnit.SECONDS));
            change = CompletableFuture.runAsync(() -> executeUnchecked("ALTER TABLE %s WITH memtable = 'skiplist_sharded'"));
            await().atMost(30, TimeUnit.SECONDS).until(() -> isWaitedFor(cfs.getTracker()));
        }
        finally
        {
            holdNewMemtable = false;
            released.countDown();
        }
        flush.get(1, TimeUnit.MINUTES);
        change.get(1, TimeUnit.MINUTES);

        assertEquals(ShardedSkipListMemtable.class, cfs.getTracker().getView().getCurrentMemtable().getClass());
        assertRows(execute("SELECT pk, v FROM %s"), row(0, 1));
    }

    private void executeUnchecked(String query)
    {
        try
        {
            execute(query);
        }
        catch (Throwable t)
        {
            throw new RuntimeException(t);
        }
    }

    /** Whether a thread is blocked on the monitor of the given object. */
    private static boolean isWaitedFor(Object monitor)
    {
        return Arrays.stream(ManagementFactory.getThreadMXBean().dumpAllThreads(false, false))
                     .anyMatch(thread -> thread.getThreadState() == Thread.State.BLOCKED
                                         && thread.getLockInfo() != null
                                         && thread.getLockInfo().getIdentityHashCode() == System.identityHashCode(monitor));
    }
}
