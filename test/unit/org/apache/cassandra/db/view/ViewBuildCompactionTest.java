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

import java.util.Collection;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.repair.consistent.admin.CleanupSummary;
import org.apache.cassandra.service.ActiveRepairService;

import static org.apache.cassandra.Util.spinAssertEquals;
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
        execute("INSERT INTO %s (k, v) VALUES (0, 1)");
        flush();
        schemaChange(String.format("CREATE MATERIALIZED VIEW %s.mv_release AS SELECT * FROM %s.%s " +
                                   "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)", KEYSPACE, KEYSPACE, currentTable()));

        try
        {
            assertTrue(releaseBuildStarted.await(1, TimeUnit.MINUTES));
            CleanupSummary summary = ActiveRepairService.instance().consistent.local.cleanup(getCurrentColumnFamilyStore().metadata().id, allRanges(), true);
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

    private Collection<Range<Token>> allRanges()
    {
        IPartitioner partitioner = getCurrentColumnFamilyStore().getPartitioner();
        return Collections.singleton(new Range<>(partitioner.getMinimumToken(), partitioner.getMinimumToken()));
    }
}
