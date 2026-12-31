/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test.sai;

import java.util.concurrent.Callable;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.service.reads.ReadCallback;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesNoArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Speculative retries of top-k queries on one partition, when the replicas don't have the same rows.
 */
public class TopKSpeculativeRetryTest extends TestBaseImpl
{
    @Test
    public void testFirstResponseIsTaken() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .withInstanceInitializer(BB::install)
                                           .start()))
        {
            cluster.forEach(i -> i.runOnInstance(() -> org.apache.cassandra.index.sai.SAIUtil.setCurrentVersion(Version.BM25_EARLIEST)));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v text, vec vector<float, 2>, PRIMARY KEY (k, c)) WITH speculative_retry = 'ALWAYS' AND read_repair = 'NONE'"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t(vec) USING 'StorageAttachedIndex'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(cluster, KEYSPACE);
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t (k, c, v, vec) VALUES (0, 1, 'apple', [1, 1])"));
            cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t (k, c, v, vec) VALUES (0, 2, 'apple apple', [1, 2])"));

            // both responses are there, and compared
            assertThat(read(cluster, "")).hasNumberOfRows(2);

            assertThat(read(cluster, "ORDER BY v BM25 OF 'apple' LIMIT 10")).hasNumberOfRows(1);
            assertThat(read(cluster, "ORDER BY vec ANN OF [1, 1] LIMIT 10")).hasNumberOfRows(1);
        }
    }

    private static Object[][] read(Cluster cluster, String order)
    {
        return cluster.coordinator(1).execute(withKeyspace("SELECT c FROM %s.t WHERE k = 0 " + order), ConsistencyLevel.ONE);
    }

    public static class BB
    {
        static void install(ClassLoader classLoader, int node)
        {
            if (node != 1)
                return;
            new ByteBuddy().rebase(ReadCallback.class)
                           .method(named("awaitResults").and(takesNoArguments()))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        /**
         * Waits for the response of the other replica as well.
         */
        @SuppressWarnings("unused")
        public static void awaitResults(@This ReadCallback<?, ?> callback, @SuperCall Callable<Void> zuper) throws Exception
        {
            zuper.call();
            if (callback.command().metadata().name.equals("t"))
                Util.spinAssertEquals(2, () -> callback.resolver.getMessages().size(), 30);
        }
    }
}
