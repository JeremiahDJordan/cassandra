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

package org.apache.cassandra.db;

import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.utils.FBUtilities;

@RunWith(BMUnitRunner.class)
public class TruncateBlockingTest extends CQLTester
{
    /**
     * A write, a flush and a compaction that come between the flush of a truncate and its stop of the compactions.
     */
    @Test
    @BMRule(name = "Flush and compact before the truncate stops compactions",
            targetClass = "org.apache.cassandra.db.ColumnFamilyStore",
            targetMethod = "runWithCompactionsDisabled(java.util.concurrent.Callable, org.apache.cassandra.db.compaction.OperationType, boolean, boolean, org.apache.cassandra.db.compaction.TableOperation$StopTrigger)",
            action = "org.apache.cassandra.db.TruncateBlockingTest.runBeforeCompactionsStop()")
    public void testTruncateWithCompactionOfNewerData() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (id, v) VALUES (1, 'a')");
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        beforeCompactionsStop = () -> {
            // the age of an sstable has the resolution of a millisecond
            Uninterruptibles.sleepUninterruptibly(10, TimeUnit.MILLISECONDS);
            execute("INSERT INTO %s (id, v) VALUES (2, 'b')");
            flush();
            FBUtilities.waitOnFutures(CompactionManager.instance.submitMaximal(cfs, FBUtilities.nowInSeconds(), false));
        };
        cfs.truncateBlocking();

        assertEmpty(execute("SELECT * FROM %s WHERE id = 1"));
    }

    private static Runnable beforeCompactionsStop;

    public static void runBeforeCompactionsStop()
    {
        Runnable runnable = beforeCompactionsStop;
        beforeCompactionsStop = null;
        if (runnable != null)
            runnable.run();
    }
}
