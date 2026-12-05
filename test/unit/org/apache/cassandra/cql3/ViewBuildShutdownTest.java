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

package org.apache.cassandra.cql3;

import java.util.concurrent.CountDownLatch;

import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.metrics.ThreadPoolMetrics;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;

import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Not in {@link ViewTest} because it shuts down the compaction manager.
 */
@RunWith(BMUnitRunner.class)
public class ViewBuildShutdownTest extends ViewAbstractTest
{
    /** Latch used by {@link #testShutdownStopsQueuedViewBuilds()} Byteman injections. */
    @SuppressWarnings("unused")
    private static final CountDownLatch blockViewBuild = new CountDownLatch(1);

    /**
     * Tests that shutting down the compaction manager stops the build of a view whose tasks are all queued behind the
     * build of another view.
     */
    @Test
    @BMRules(rules = {
    @BMRule(name = "Block view builder tasks",
    targetClass = "ViewBuilderTask",
    targetMethod = "buildKey",
    action = "com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly" +
             "(org.apache.cassandra.cql3.ViewBuildShutdownTest.blockViewBuild);"),
    @BMRule(name = "Unblock view builder tasks once the running ones are stopped",
    targetClass = "CompactionManager",
    targetMethod = "forceShutdown",
    targetLocation = "AT INVOKE awaitTermination",
    action = "org.apache.cassandra.cql3.ViewBuildShutdownTest.blockViewBuild.countDown();")
    })
    public void testShutdownStopsQueuedViewBuilds() throws Throwable
    {
        CompactionManager.instance.setConcurrentViewBuilders(1);

        // a schema change restarts the builds of the views in its keyspace, so the blocked build is in another one
        String ks = createKeyspace("CREATE KEYSPACE %s " +
                                   "WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        String table = createTable(ks, "CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute(String.format("INSERT INTO %s.%s (k, v) VALUES (0, 1)", ks, table));
        schemaChange(String.format("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %s.%s " +
                                   "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)", ks, ks, table));

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("USE " + keyspace());
        executeNet("USE " + keyspace());
        execute("INSERT INTO %s (k, v) VALUES (0, 1)");
        createView("queued_mv", "CREATE MATERIALIZED VIEW %s AS SELECT * FROM %%s " +
                                "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)");

        // shutting the executor down unregisters its metrics, so they are taken before
        ThreadPoolMetrics viewBuildMetrics = Metrics.getThreadPoolMetrics("ViewBuildExecutor").get();
        CompactionManager.instance.forceShutdown();

        assertEquals(0, viewBuildMetrics.activeTasks.getValue() + viewBuildMetrics.pendingTasks.getValue());
        assertFalse(SystemKeyspace.isViewBuilt(KEYSPACE, "queued_mv"));
        assertRows(execute("SELECT * FROM queued_mv"));
    }
}
