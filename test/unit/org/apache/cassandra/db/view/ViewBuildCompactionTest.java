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

package org.apache.cassandra.db.view;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.repair.consistent.admin.CleanupSummary;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.Util.spinAssertEquals;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
public class ViewBuildCompactionTest extends CQLTester
{
    @SuppressWarnings("unused")
    private static final CountDownLatch buildStarted = new CountDownLatch(1);
    @SuppressWarnings("unused")
    private static final CountDownLatch compactionDone = new CountDownLatch(1);
    @SuppressWarnings("unused")
    private static final CountDownLatch releaseBuildStarted = new CountDownLatch(1);
    @SuppressWarnings("unused")
    private static final CountDownLatch releaseDone = new CountDownLatch(1);
    @SuppressWarnings("unused")
    private static final CountDownLatch waitingBuildStarted = new CountDownLatch(1);
    @SuppressWarnings("unused")
    private static final CountDownLatch interruptedWhileWaiting = new CountDownLatch(1);
    @SuppressWarnings("unused")
    private static final CountDownLatch waitingCompactionDone = new CountDownLatch(1);

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Test
    @BMRule(name = "Hold the view build until the major compaction is done",
            targetClass = "ViewBuilderTask",
            targetMethod = "buildKey",
            action = "org.apache.cassandra.db.view.ViewBuildCompactionTest.buildStarted.countDown();" +
                     "com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly" +
                     "(org.apache.cassandra.db.view.ViewBuildCompactionTest.compactionDone);")
    public void testMajorCompactionDoesNotStopViewBuild() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        execute("INSERT INTO %s (k, v) VALUES (0, 1)");
        flush();
        schemaChange(String.format("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %s.%s " +
                                   "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)", KEYSPACE, KEYSPACE, currentTable()));

        try
        {
            assertTrue(buildStarted.await(1, TimeUnit.MINUTES));
            getCurrentColumnFamilyStore().forceMajorCompaction();
            compactionDone.countDown();

            spinAssertEquals(true, () -> SystemKeyspace.isViewBuilt(KEYSPACE, "mv"), 60);
        }
        finally
        {
            compactionDone.countDown();
            schemaChange(String.format("DROP MATERIALIZED VIEW %s.mv", KEYSPACE));
        }
    }

    @Test
    @BMRule(name = "Hold the view build until the repair data is released",
            targetClass = "ViewBuilderTask",
            targetMethod = "buildKey",
            action = "org.apache.cassandra.db.view.ViewBuildCompactionTest.releaseBuildStarted.countDown();" +
                     "com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly" +
                     "(org.apache.cassandra.db.view.ViewBuildCompactionTest.releaseDone);")
    public void testForcedRepairDataReleaseDoesNotStopViewBuild() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        // a background compaction check could finish the session before the release
        getCurrentColumnFamilyStore().disableAutoCompaction();
        execute("INSERT INTO %s (k, v) VALUES (0, 1)");
        flush();
        // the sstable is pending repair in a session, which the release only reports successful if it runs
        TimeUUID session = nextTimeUUID();
        getCurrentColumnFamilyStore().mutateRepaired(getCurrentColumnFamilyStore().getLiveSSTables(), ActiveRepairService.UNREPAIRED_SSTABLE, session, false);
        schemaChange(String.format("CREATE MATERIALIZED VIEW %s.mv_release AS SELECT * FROM %s.%s " +
                                   "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)", KEYSPACE, KEYSPACE, currentTable()));

        try
        {
            assertTrue(releaseBuildStarted.await(1, TimeUnit.MINUTES));
            CleanupSummary summary = ActiveRepairService.instance().consistent.local.releaseRepairData(getCurrentColumnFamilyStore(), Collections.singleton(session), true);
            releaseDone.countDown();
            assertTrue(summary.unsuccessful.isEmpty());

            spinAssertEquals(true, () -> SystemKeyspace.isViewBuilt(KEYSPACE, "mv_release"), 60);
        }
        finally
        {
            releaseDone.countDown();
            schemaChange(String.format("DROP MATERIALIZED VIEW %s.mv_release", KEYSPACE));
        }
    }

    @Test
    @BMRules(rules = {
    @BMRule(name = "Hold the view build until the major compaction is done",
            targetClass = "ViewBuilderTask",
            targetMethod = "buildKey",
            action = "org.apache.cassandra.db.view.ViewBuildCompactionTest.waitingBuildStarted.countDown();" +
                     "com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly" +
                     "(org.apache.cassandra.db.view.ViewBuildCompactionTest.waitingCompactionDone);"),
    @BMRule(name = "Signal that the major compaction stops operations while it waits for the running compaction",
            targetClass = "CompactionManager",
            targetMethod = "waitForCessation",
            targetLocation = "AFTER INVOKE interruptCompactionForCFs",
            action = "org.apache.cassandra.db.view.ViewBuildCompactionTest.interruptedWhileWaiting.countDown();")
    })
    public void testMajorCompactionWaitingForACompactionDoesNotStopViewBuild() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        execute("INSERT INTO %s (k, v) VALUES (0, 1)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        // a compaction without an operation to stop, which the major compaction waits for
        LifecycleTransaction compaction = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION);
        boolean compactionAborted = false;
        ExecutorService executor = Executors.newSingleThreadExecutor();
        schemaChange(String.format("CREATE MATERIALIZED VIEW %s.mv_wait AS SELECT * FROM %s.%s " +
                                   "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)", KEYSPACE, KEYSPACE, currentTable()));

        try
        {
            assertTrue(waitingBuildStarted.await(1, TimeUnit.MINUTES));
            Future<?> major = executor.submit(() -> cfs.forceMajorCompaction());
            assertTrue(interruptedWhileWaiting.await(1, TimeUnit.MINUTES));
            compaction.abort();
            compactionAborted = true;
            major.get(1, TimeUnit.MINUTES);
            waitingCompactionDone.countDown();

            spinAssertEquals(true, () -> SystemKeyspace.isViewBuilt(KEYSPACE, "mv_wait"), 60);
        }
        finally
        {
            waitingCompactionDone.countDown();
            if (!compactionAborted)
                compaction.abort();
            executor.shutdownNow();
            schemaChange(String.format("DROP MATERIALIZED VIEW %s.mv_wait", KEYSPACE));
        }
    }
}
