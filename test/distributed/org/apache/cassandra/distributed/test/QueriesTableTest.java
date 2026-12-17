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
import java.util.Arrays;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;

import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;

import org.awaitility.Awaitility;
import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.concurrent.DebuggableTask;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.WriteOptions;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.Row;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static com.google.common.base.Preconditions.checkState;
import static java.util.concurrent.TimeUnit.SECONDS;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

@RunWith(BMUnitRunner.class)
@RequiresClusterMetadataService
public class QueriesTableTest extends TestBaseImpl
{
    private static Cluster SHARED_CLUSTER;
    private static com.datastax.driver.core.Cluster DRIVER_CLUSTER;
    private static Session SESSION;

    private static final String INSERT = "INSERT INTO " + KEYSPACE + ".tbl (k, v) VALUES (0, 0)";
    private static final String SELECT = "SELECT * FROM " + KEYSPACE + ".tbl WHERE k = 0";
    private static final String CAS_UPDATE = "UPDATE " + KEYSPACE + ".cas_tbl SET v = 10 WHERE k = 0 IF v = 0";

    @BeforeClass
    public static void createCluster() throws IOException
    {
        SHARED_CLUSTER = init(Cluster.build(1).withInstanceInitializer(QueryDelayHelper::install)
                                              .withConfig(c -> c.with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP)
                                                                .set("write_request_timeout", "10s")).start());
        DRIVER_CLUSTER = JavaDriverUtils.create(SHARED_CLUSTER);
        SESSION = DRIVER_CLUSTER.connect();
    }

    @AfterClass
    public static void closeCluster()
    {
        if (SESSION != null)
            SESSION.close();

        if (DRIVER_CLUSTER != null)
            DRIVER_CLUSTER.close();

        if (SHARED_CLUSTER != null)
            SHARED_CLUSTER.close();
    }

    @Test
    @BMRule(name = "Make mutations slow",
    targetClass = "Mutation",
    targetMethod = "apply",
    action = "Thread.sleep(100)")
    public void shouldExposeReadsAndWrites() throws Throwable
    {
        SHARED_CLUSTER.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (k int primary key, v int)");
        SESSION.executeAsync(INSERT);
        SESSION.executeAsync(SELECT);

        // Wait until the coordinator/local read and write are visible:
        Awaitility.await()
                  .atMost(60, SECONDS)
                  .pollInterval(1, SECONDS)
                  .dontCatchUncaughtExceptions()
                  .untilAsserted(QueriesTableTest::assertReadsAndWritesVisible);

        // Issue another read and write to unblock the original queries in progress:
        SESSION.execute(INSERT);
        SESSION.execute(SELECT);

        waitForQueriesToFinish();
    }

    private static void assertReadsAndWritesVisible()
    {
        SimpleQueryResult result = SHARED_CLUSTER.get(1).executeInternalWithResult("SELECT * FROM system_views.queries");

        boolean readVisible = false;
        boolean coordinatorReadVisible = false;
        boolean writeVisible = false;
        boolean coordinatorWriteVisible = false;

        while (result.hasNext())
        {
            Row row = result.next();
            String threadId = row.get("thread_id").toString();
            String task = row.get("task").toString();

            boolean localReaderThread = threadId.contains("Read") || threadId.contains("SharedPool-Worker");
            // QUERY in a task name is used as a way to differentiate a local replica read vs a coordinator read
            readVisible |= localReaderThread && task.contains("SELECT") && !task.contains("QUERY");
            boolean coordReaderThread = threadId.contains("Native-Transport-Requests") || threadId.contains("SharedPool-Worker");
            // the queries on the coordinator are not redacted, since this table is meant for authorized users,
            // so we check for the whole unredacted query string rather than just for its keywords
            coordinatorReadVisible |= coordReaderThread && task.contains(SELECT) && task.contains("QUERY");
            boolean localWriterThread = threadId.contains("Mutation") || threadId.contains("SharedPool-Worker");
            writeVisible |= localWriterThread && task.contains("Mutation") && !task.contains("QUERY");
            boolean coordWriterThread = threadId.contains("Native-Transport-Requests") || threadId.contains("SharedPool-Worker");
            coordinatorWriteVisible |= coordWriterThread && task.contains(INSERT) && task.contains("QUERY");
        }

        assertTrue(readVisible);
        assertTrue(coordinatorReadVisible);
        assertTrue(writeVisible);
        assertTrue(coordinatorWriteVisible);
    }

    @Test
    public void shouldExposeCAS() throws Throwable
    {
        SHARED_CLUSTER.schemaChange("CREATE TABLE " + KEYSPACE + ".cas_tbl (k int primary key, v int)");
        SESSION.executeAsync(CAS_UPDATE);

        // Wait until the coordinator update and local read required by the CAS operation are visible:
        Awaitility.await()
                  .atMost(60, SECONDS)
                  .pollInterval(1, SECONDS)
                  .dontCatchUncaughtExceptions()
                  .untilAsserted(QueriesTableTest::assertCasVisible);

        // Issue a read to unblock the read generated by the original CAS operation:
        SESSION.executeAsync("SELECT * FROM " + KEYSPACE + ".cas_tbl WHERE k = 0");

        waitForQueriesToFinish();
    }

    private static void assertCasVisible()
    {
        SimpleQueryResult result = SHARED_CLUSTER.get(1).executeInternalWithResult("SELECT * FROM system_views.queries");

        boolean readVisible = false;
        boolean coordinatorUpdateVisible = false;

        while (result.hasNext())
        {
            Row row = result.next();
            String threadId = row.get("thread_id").toString();
            String task = row.get("task").toString();

            boolean localReaderThread = threadId.contains("Read") || threadId.contains("SharedPool-Worker");
            // QUERY in a task name is used as a way to differentiate a local replica read vs a coordinator read
            readVisible |= localReaderThread && task.contains("SELECT") && !task.contains("QUERY");
            boolean coordUpdateThread = threadId.contains("Native-Transport-Requests") || threadId.contains("SharedPool-Worker");
            // the queries on the coordinator are not redacted, so we check for the whole unredacted query string
            coordinatorUpdateVisible |= coordUpdateThread && task.contains(CAS_UPDATE) && task.contains("QUERY");
        }

        assertTrue(readVisible);
        assertTrue(coordinatorUpdateVisible);
    }

    @Test
    public void shouldExposeTransaction() throws Throwable
    {
        SHARED_CLUSTER.schemaChange("CREATE TABLE " + KEYSPACE + ".accord_tbl (k int primary key, v int)  WITH " + TransactionalMode.mixed_reads.asCqlParam());

        String update = "BEGIN TRANSACTION\n" +
                        "  LET row1 = (SELECT * FROM " + KEYSPACE + ".accord_tbl WHERE k = 0);\n" +
                        "  SELECT row1.k, row1.v;\n" +
                        "  IF row1.v = 0 THEN\n" +
                        "    UPDATE " + KEYSPACE + ".accord_tbl SET v = 10 WHERE k = 0;\n" +
                        "  END IF\n" +
                        "COMMIT TRANSACTION";

        Statement statement = new SimpleStatement(update);
        statement.setConsistencyLevel(ConsistencyLevel.QUORUM);
        SESSION.executeAsync(statement);

        // Wait until the coordinator update and local read required by the CAS operation are visible:
        Awaitility.await()
                  .atMost(60, SECONDS)
                  .pollInterval(1, SECONDS)
                  .dontCatchUncaughtExceptions()
                  .untilAsserted(QueriesTableTest::assertTransactionVisible);

        // Issue a read to unblock the read generated by the original CAS operation:
        SESSION.executeAsync("SELECT * FROM " + KEYSPACE + ".accord_tbl WHERE k = 0");

        waitForQueriesToFinish();
    }

    private static void assertTransactionVisible()
    {
        SimpleQueryResult queries = SHARED_CLUSTER.get(1).executeInternalWithResult("SELECT * FROM system_views.queries");

        boolean readVisible = false;
        boolean coordinatorTxnVisible = false;

        while (queries.hasNext())
        {
            Row row = queries.next();
            String threadId = row.get("thread_id").toString();
            String task = row.get("task").toString();

            boolean localTxThread = threadId.contains("AccordExecutor") || threadId.contains("Read") || threadId.contains("SharedPool-Worker");
            readVisible |= localTxThread && task.contains("SELECT");
            boolean coordTxThread = threadId.contains("Native-Transport-Requests") || threadId.contains("SharedPool-Worker");
            coordinatorTxnVisible |= coordTxThread && task.contains("BEGIN TRANSACTION");
        }

        assertTrue(readVisible);
        assertTrue(coordinatorTxnVisible);
    }

    @Test
    public void shouldExposeImmediateTask() throws Throwable
    {
        // with a read work permit free, the read stage runs the task immediately
        Awaitility.await().atMost(60, SECONDS).until(() -> SHARED_CLUSTER.get(1).callOnInstance(ImmediateTaskHelper::readStageIdle));
        SHARED_CLUSTER.get(1).runOnInstance(ImmediateTaskHelper::start);
        try
        {
            Awaitility.await()
                      .atMost(60, SECONDS)
                      .pollInterval(1, SECONDS)
                      .dontCatchUncaughtExceptions()
                      .untilAsserted(QueriesTableTest::assertImmediateTaskVisible);
        }
        finally
        {
            SHARED_CLUSTER.get(1).runOnInstance(ImmediateTaskHelper::release);
        }

        waitForQueriesToFinish();
    }

    private static void assertImmediateTaskVisible()
    {
        SimpleQueryResult result = SHARED_CLUSTER.get(1).executeInternalWithResult("SELECT * FROM system_views.queries");

        String outerThreadId = null;
        String immediateThreadId = null;

        while (result.hasNext())
        {
            Row row = result.next();
            String task = row.get("task").toString();

            if (task.equals(ImmediateTaskHelper.OUTER))
                outerThreadId = row.get("thread_id").toString();
            else if (task.equals(ImmediateTaskHelper.IMMEDIATE))
                immediateThreadId = row.get("thread_id").toString();
        }

        assertNotNull(outerThreadId);
        assertEquals(outerThreadId + "(immediate)", immediateThreadId);
    }

    private static void waitForQueriesToFinish() throws InterruptedException
    {
        // Continue to query the "queries" table until nothing is in progress...
        SimpleQueryResult result = SHARED_CLUSTER.get(1).executeInternalWithResult("SELECT * FROM system_views.queries");
        while (result.hasNext())
        {
            SECONDS.sleep(1);
            result = SHARED_CLUSTER.get(1).executeInternalWithResult("SELECT * FROM system_views.queries");
        }
    }

    /**
     * Runs a task on the mutation stage that runs another task on the read stage through
     * {@link org.apache.cassandra.concurrent.SEPExecutor#maybeExecuteImmediately(Runnable)}, which runs it on the same worker
     * when a read work permit is free.
     */
    public static class ImmediateTaskHelper
    {
        static final String OUTER = "QueriesTableTest outer task";
        static final String IMMEDIATE = "QueriesTableTest immediate task";

        private static final CountDownLatch release = CountDownLatch.newCountDownLatch(1);

        static void start()
        {
            Stage.MUTATION.execute(new Task(OUTER, () -> Stage.READ.executor().maybeExecuteImmediately(new Task(IMMEDIATE, release::awaitUninterruptibly))));
        }

        static boolean readStageIdle()
        {
            return Stage.READ.executor().getActiveTaskCount() == 0 && Stage.READ.executor().getPendingTaskCount() == 0;
        }

        static void release()
        {
            release.decrement();
        }

        private static class Task implements DebuggableTask.RunnableDebuggableTask
        {
            private final long creationTimeNanos = nanoTime();
            private final String description;
            private final Runnable runnable;
            private volatile long startTimeNanos;

            Task(String description, Runnable runnable)
            {
                this.description = description;
                this.runnable = runnable;
            }

            @Override
            public void run()
            {
                startTimeNanos = nanoTime();
                runnable.run();
            }

            @Override
            public long creationTimeNanos()
            {
                return creationTimeNanos;
            }

            @Override
            public long startTimeNanos()
            {
                return startTimeNanos;
            }

            @Override
            public String description()
            {
                return description;
            }
        }
    }

    @SuppressWarnings("resource")
    public static class QueryDelayHelper
    {
        private static final CyclicBarrier readBarrier = new CyclicBarrier(2);
        private static final CyclicBarrier writeBarrier = new CyclicBarrier(2);

        static void install(ClassLoader cl, int nodeNumber)
        {
            checkState(Arrays.stream(Mutation.class.getDeclaredMethods()).anyMatch(method -> method.getName().equals("apply") && Arrays.equals(method.getParameterTypes(), new Class<?>[]{ WriteOptions.class })));
            new ByteBuddy().rebase(Mutation.class)
                           .method(named("apply").and(takesArguments(WriteOptions.class)))
                           .intercept(MethodDelegation.to(QueryDelayHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);

            checkState(Arrays.stream(ReadCommand.class.getDeclaredMethods()).anyMatch(method -> method.getName().equals("executeLocally") && method.getParameterCount() == 1));
            new ByteBuddy().rebase(ReadCommand.class)
                           .method(named("executeLocally").and(takesArguments(1)))
                           .intercept(MethodDelegation.to(QueryDelayHelper.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void apply(WriteOptions writeOptions, @This Mutation mutation, @SuperCall Callable<Void> zuper)
        {
            try
            {
                if (mutation.getKeyspaceName().contains(KEYSPACE))
                    writeBarrier.await();

                zuper.call();
            }
            catch (Exception e)
            {
                throw Throwables.unchecked(e);
            }
        }

        @SuppressWarnings("unused")
        public static UnfilteredPartitionIterator executeLocally(ReadExecutionController executionController,
                                                                 @SuperCall Callable<UnfilteredPartitionIterator> zuper)
        {
            try
            {
                if (executionController.metadata().keyspace.contains(KEYSPACE))
                    readBarrier.await();

                return zuper.call();
            }
            catch (Exception e)
            {
                throw Throwables.unchecked(e);
            }
        }
    }
}
