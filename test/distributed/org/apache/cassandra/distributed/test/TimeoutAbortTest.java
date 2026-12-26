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
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_READ_ITERATION_DELAY_MS;
import static org.apache.cassandra.utils.AssertionUtils.isThrowable;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.fail;

public class TimeoutAbortTest extends TestBaseImpl
{
    private static final long SAI_READ_TIMEOUT_MS = 1000;
    private static final String[] UNEXPECTED_RT_BOUND_ERRORS = { "open RT bound", "Range Tombstones to be closed" };

    @Test
    public void timeoutTest() throws IOException, InterruptedException
    {
        try (WithProperties properties = new WithProperties().set(TEST_READ_ITERATION_DELAY_MS, 5000))
        {
            timeoutTestWithAssertionConsumer(1000, errors -> assertFalse(errors.toString(), errors.stream().anyMatch(s -> s.contains("open RT bound"))));
        }
    }

    @Test
    public void timeoutMidRangeTombstoneTest() throws IOException, InterruptedException
    {
        try (WithProperties properties = new WithProperties().set(TEST_READ_ITERATION_DELAY_MS, 1000))
        {
            timeoutTestWithAssertionConsumer(0, errors -> {
                for (String unexpectedError : UNEXPECTED_RT_BOUND_ERRORS)
                    assertFalse("a truncated range tombstone was reported as an error: " + errors,
                                errors.stream().anyMatch(s -> s.contains(unexpectedError) && s.contains("ERROR")));
            });
        }
    }

    private static void timeoutTestWithAssertionConsumer(long sleepMillis, Consumer<List<String>> assertionConsumer) throws IOException, InterruptedException
    {
        try (Cluster cluster = init(Cluster.build(1).start()))
        {
            cluster.schemaChange(withKeyspace("create table %s.tbl (id int, ck1 int, ck2 int, d int, primary key (id, ck1, ck2))"));
            cluster.coordinator(1).execute(withKeyspace("delete from %s.tbl using timestamp 5 where id = 1 and ck1 = 77 "), ConsistencyLevel.ALL);
            cluster.get(1).flush(KEYSPACE);
            if (sleepMillis > 0) Thread.sleep(sleepMillis);
            for (int i = 0; i < 100; i++)
                cluster.coordinator(1).execute(withKeyspace("insert into %s.tbl (id, ck1, ck2, d) values (1,77,?,1) using timestamp 10"), ConsistencyLevel.ALL, i);
            cluster.get(1).flush(KEYSPACE);
            try
            {
                cluster.coordinator(1).execute(withKeyspace("select * from %s.tbl where id=1 and ck1 = 77"), ConsistencyLevel.ALL);
                fail("the read should not have completed; the iteration delay must abort it");
            }
            catch (Exception e)
            {
                assertEquals("expected a ReadTimeoutException, got " + e.getClass().getName() + ": " + e.getMessage(),
                             ReadTimeoutException.class.getName(), e.getClass().getName());
            }
            List<String> errors = cluster.get(1).logs().grepForErrors().getResult();
            assertionConsumer.accept(errors);
        }
    }

    @Test
    public void localRangeReadTimeoutTest() throws IOException
    {
        try (WithProperties properties = new WithProperties().set(TEST_READ_ITERATION_DELAY_MS, 20);
             Cluster cluster = init(Cluster.build(1)
                                           .withConfig(c -> c.set("read_request_timeout", "500ms").set("range_request_timeout", "60s"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("create table %s.tbl (id int, ck int, primary key (id, ck))"));
            for (int i = 0; i < 100; i++)
                cluster.coordinator(1).execute(withKeyspace("insert into %s.tbl (id, ck) values (1, ?)"), ConsistencyLevel.ALL, i);

            // takes at least 2 seconds
            assertEquals(100, cluster.coordinator(1).execute(withKeyspace("select * from %s.tbl"), ConsistencyLevel.ALL).length);
        }
    }

    @Test
    public void saiTimeoutTest() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withInstanceInitializer(SlowSAISearch::install)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                             .set("read_request_timeout", SAI_READ_TIMEOUT_MS + "ms"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("create table %s.tbl (id int, ck int, v int, primary key (id, ck))"));
            cluster.schemaChange(withKeyspace("create custom index on %s.tbl (v) using 'StorageAttachedIndex'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(cluster, KEYSPACE);
            cluster.coordinator(1).execute(withKeyspace("insert into %s.tbl (id, ck, v) values (1, 1, 1)"), ConsistencyLevel.ONE);
            SharedState.saiAborted.set(false);

            // the read of the coordinator's own replica, aborted by SAI at its deadline
            Assertions.assertThatThrownBy(() -> cluster.coordinator(1).execute(withKeyspace("select * from %s.tbl where id = 1 and v = 1"), ConsistencyLevel.ONE))
                      .is(isThrowable(ReadTimeoutException.class));

            // the SAI timeout is not logged as an uncaught exception
            Awaitility.await().until(SharedState.saiAborted::get);
            Awaitility.await().until(() -> cluster.get(1).callOnInstance(() -> Stage.READ.executor().getActiveTaskCount()) == 0);
            Assertions.assertThat(cluster.get(1).logs().grepForErrors().getResult())
                      .noneMatch(error -> error.contains(AbortedOperationException.class.getName()));
        }
    }

    public static class SlowSAISearch
    {
        @SuppressWarnings("resource")
        public static void install(ClassLoader classLoader, Integer node)
        {
            new ByteBuddy().rebase(StorageAttachedIndexSearcher.class)
                           .method(named("search"))
                           .intercept(MethodDelegation.to(SlowSAISearch.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(QueryContext.class)
                           .method(named("checkpoint"))
                           .intercept(MethodDelegation.to(SlowSAISearch.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static UnfilteredPartitionIterator search(ReadExecutionController executionController,
                                                         @SuperCall Callable<UnfilteredPartitionIterator> zuper) throws Exception
        {
            Uninterruptibles.sleepUninterruptibly(SAI_READ_TIMEOUT_MS * 2, TimeUnit.MILLISECONDS);
            return zuper.call();
        }

        @SuppressWarnings("unused")
        public static void checkpoint(@SuperCall Callable<Void> zuper) throws Exception
        {
            try
            {
                zuper.call();
            }
            catch (AbortedOperationException e)
            {
                SharedState.saiAborted.set(true);
                throw e;
            }
        }
    }

    @Shared
    public static class SharedState
    {
        public static final AtomicBoolean saiAborted = new AtomicBoolean();
    }
}
