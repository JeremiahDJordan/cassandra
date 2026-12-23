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
package org.apache.cassandra.distributed.test.streaming;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.streaming.CassandraStreamReceiver;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The files received by a stream are deleted when they aren't added to the table.
 */
public class StreamedFilesCleanupTest extends TestBaseImpl
{
    private static final int ROWS = 100;

    @After
    public void clearHook()
    {
        Hook.beforeAdd = null;
        Hook.receiver = null;
    }

    @Test
    public void testAddingFails() throws IOException
    {
        try (Cluster cluster = startWithRowsOnNode1())
        {
            Hook.beforeAdd = () -> {
                throw new RuntimeException("Failed for the test");
            };
            repair(cluster).asserts().failure();
            assertNoOtherFiles(cluster.get(2));
            assertEquals(0, rows(cluster.get(2), "tbl"));

            Hook.beforeAdd = null;
            repair(cluster).asserts().success();
            assertNoOtherFiles(cluster.get(2));
            assertEquals(ROWS, rows(cluster.get(2), "tbl"));
        }
    }

    @Test
    public void testViewCreatedWhileStreaming() throws IOException
    {
        try (Cluster cluster = startWithRowsOnNode1())
        {
            Hook.beforeAdd = () -> {
                Hook.beforeAdd = null;
                cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %<s.tbl WHERE id IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, id)"));
                // the build of the view flushes the table too
                await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(2).callOnInstance(() -> SystemKeyspace.isViewBuilt(KEYSPACE, "mv")));
            };
            repair(cluster).asserts().success();
            assertNoOtherFiles(cluster.get(2));
            // flushed, as the rows aren't in the commit log
            assertTrue(cluster.get(2).callOnInstance(() -> !Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").getLiveSSTables().isEmpty()));
            assertEquals(ROWS, rows(cluster.get(2), "tbl"));
            assertEquals(ROWS, rows(cluster.get(2), "mv"));
        }
    }

    private static Cluster startWithRowsOnNode1() throws IOException
    {
        Cluster cluster = init(Cluster.build(2)
                                      .withConfig(config -> config.with(GOSSIP, NETWORK).set("materialized_views_enabled", true))
                                      .withInstanceInitializer(BBHelper::install)
                                      .start());
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (id int PRIMARY KEY, v int)"));
        for (int i = 0; i < ROWS; i++)
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.tbl (id, v) VALUES (?, ?)"), i, i);
        cluster.get(1).flush(KEYSPACE);
        return cluster;
    }

    private static NodeToolResult repair(Cluster cluster)
    {
        return cluster.get(1).nodetoolResult("repair", "-full", KEYSPACE, "tbl");
    }

    private static int rows(IInvokableInstance instance, String table)
    {
        return instance.executeInternal(withKeyspace("SELECT id FROM %s." + table)).length;
    }

    private static void assertNoOtherFiles(IInvokableInstance instance)
    {
        await().atMost(1, TimeUnit.MINUTES).until(() -> instance.callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
            long files = 0;
            for (File directory : cfs.getDirectories().getCFDirectories())
                files += dataFiles(directory.toPath());
            return files == cfs.getLiveSSTables().size();
        }));
    }

    private static long dataFiles(Path directory)
    {
        try (Stream<Path> files = Files.list(directory))
        {
            return files.filter(file -> file.toString().endsWith("Data.db")).count();
        }
        catch (IOException e)
        {
            throw new RuntimeException(e);
        }
    }

    @Shared
    public static class Hook
    {
        public static volatile Runnable beforeAdd;
        // the files of an abandoned receiver are deleted once it is garbage collected
        public static volatile Object receiver;
    }

    public static class BBHelper
    {
        static void install(ClassLoader cl, int nodeNumber)
        {
            if (nodeNumber != 2)
                return;
            new ByteBuddy().rebase(CassandraStreamReceiver.class)
                           .method(named("finished"))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void finished(@This Object receiver, @SuperCall Callable<Void> zuper) throws Exception
        {
            Runnable beforeAdd = Hook.beforeAdd;
            if (beforeAdd != null)
            {
                Hook.receiver = receiver;
                beforeAdd.run();
            }
            zuper.call();
        }
    }
}
