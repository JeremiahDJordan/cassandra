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
import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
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
import org.apache.cassandra.service.reads.trie.TrieReadResponse.TrieDataResponse;
import org.apache.cassandra.service.reads.trie.TrieSaiReadExecutor;
import org.apache.cassandra.utils.Shared;
import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;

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
        timeoutTest(false);
    }

    @Test
    public void trieReadTimeoutTest() throws IOException, InterruptedException
    {
        timeoutTest(true);
    }

    private static void timeoutTest(boolean trieReadPath) throws IOException, InterruptedException
    {
        try (WithProperties properties = new WithProperties().set(TEST_READ_ITERATION_DELAY_MS, 5000))
        {
            timeoutTestWithAssertionConsumer(trieReadPath, 1000, errors -> assertFalse(errors.toString(), errors.stream().anyMatch(s -> s.contains("open RT bound"))));
        }
    }

    @Test
    public void timeoutMidRangeTombstoneTest() throws IOException, InterruptedException
    {
        try (WithProperties properties = new WithProperties().set(TEST_READ_ITERATION_DELAY_MS, 1000))
        {
            timeoutTestWithAssertionConsumer(false, 0, errors -> {
                for (String unexpectedError : UNEXPECTED_RT_BOUND_ERRORS)
                    assertFalse("a truncated range tombstone was reported as an error: " + errors,
                                errors.stream().anyMatch(s -> s.contains(unexpectedError) && s.contains("ERROR")));
            });
        }
    }

    private static void timeoutTestWithAssertionConsumer(boolean trieReadPath, long sleepMillis, Consumer<List<String>> assertionConsumer) throws IOException, InterruptedException
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(config -> config.set("trie_read_path_enabled", trieReadPath))
                                           .start()))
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
    public void saiTimeoutTest() throws IOException
    {
        saiTimeoutTest(false);
    }

    @Test
    public void trieReadSaiTimeoutTest() throws IOException
    {
        saiTimeoutTest(true);
    }

    private static void saiTimeoutTest(boolean trieReadPath) throws IOException
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withInstanceInitializer(trieReadPath ? SlowSAISearch::installInTrieReads : SlowSAISearch::install)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                             .set("read_request_timeout", SAI_READ_TIMEOUT_MS + "ms")
                                                             .set("trie_read_path_enabled", trieReadPath))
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
        public static void install(ClassLoader classLoader, Integer node)
        {
            intercept(classLoader, StorageAttachedIndexSearcher.class, "search");
            intercept(classLoader, QueryContext.class, "checkpoint");
        }

        /** Only slows the searches of trie reads, so that a read that takes the other path does not time out. */
        public static void installInTrieReads(ClassLoader classLoader, Integer node)
        {
            intercept(classLoader, TrieSaiReadExecutor.class, "executeData");
            intercept(classLoader, QueryContext.class, "checkpoint");
        }

        @SuppressWarnings("resource")
        private static void intercept(ClassLoader classLoader, Class<?> type, String method)
        {
            new ByteBuddy().rebase(type)
                           .method(named(method))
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
        public static TrieDataResponse executeData(@SuperCall Callable<TrieDataResponse> zuper) throws Exception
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
