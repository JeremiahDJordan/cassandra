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
package org.apache.cassandra.distributed.test;

import java.io.IOException;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.StubMethod;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.distributed.Cluster;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.junit.Assert.assertNotNull;

public class NodeToolBlockedCompactionTest extends TestBaseImpl
{
    // on the instance
    private static LifecycleTransaction running;

    @Test
    public void testFailsWhenCompactionsDoNotStop() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(1).withDataDirCount(3).withInstanceInitializer(BBHelper::install).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (id) VALUES (1)"));
            cluster.get(1).flush(KEYSPACE);
            cluster.get(1).nodetoolResult("compact", KEYSPACE, "tbl").asserts().success();
            cluster.get(1).nodetoolResult("relocatesstables", KEYSPACE, "tbl").asserts().success();

            cluster.get(1).runOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
                running = cfs.getTracker().tryModify(cfs.getLiveSSTables(), OperationType.COMPACTION);
                assertNotNull(running);
            });
            try
            {
                cluster.get(1).nodetoolResult("compact", KEYSPACE, "tbl")
                       .asserts().failure().errorContains("Unable to cancel in-progress compactions");
                cluster.get(1).nodetoolResult("relocatesstables", KEYSPACE, "tbl")
                       .asserts().failure().stdoutContains("Failed marking some sstables compacting");
            }
            finally
            {
                cluster.get(1).runOnInstance(() -> running.close());
            }
        }
    }

    public static class BBHelper
    {
        static void install(ClassLoader cl, int nodeNumber)
        {
            new ByteBuddy().rebase(CompactionManager.class)
                           .method(named("waitForCessation"))
                           .intercept(StubMethod.INSTANCE)
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }
    }
}
