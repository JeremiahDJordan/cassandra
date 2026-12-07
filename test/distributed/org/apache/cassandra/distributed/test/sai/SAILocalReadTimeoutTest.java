/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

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
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.utils.Shared;
import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;

import static net.bytebuddy.matcher.ElementMatchers.named;

/**
 * An SAI read of the coordinator's own replica aborted at its deadline.
 */
public class SAILocalReadTimeoutTest extends TestBaseImpl
{
    private static final long SAI_READ_TIMEOUT_MS = 1000;

    @Test
    public void testTimeout() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withInstanceInitializer(SlowSAISearch::install)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                             .set("read_request_timeout_in_ms", SAI_READ_TIMEOUT_MS))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("create table %s.tbl (id int, ck int, v int, primary key (id, ck))"));
            cluster.schemaChange(withKeyspace("create custom index on %s.tbl (v) using 'StorageAttachedIndex'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(cluster, KEYSPACE);
            cluster.coordinator(1).execute(withKeyspace("insert into %s.tbl (id, ck, v) values (1, 1, 1)"), ConsistencyLevel.ONE);
            SharedState.saiAborted.set(false);

            Assertions.assertThatThrownBy(() -> cluster.coordinator(1).execute(withKeyspace("select * from %s.tbl where id = 1 and v = 1"), ConsistencyLevel.ONE))
                      .matches(e -> e.getClass().getName().equals(ReadTimeoutException.class.getName()) ||
                                    e.getClass().getName().equals(ReadFailureException.class.getName()) &&
                                    e.getMessage().contains(RequestFailureReason.TIMEOUT.name()));

            // the SAI timeout is not logged as an uncaught exception
            Awaitility.await().until(SharedState.saiAborted::get);
            Awaitility.await().until(() -> cluster.get(1).callOnInstance(() -> Stage.READ.getActiveTaskCount()) == 0);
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
