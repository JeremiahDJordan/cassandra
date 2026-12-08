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

package org.apache.cassandra.distributed.test.log;

import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallbackWithFailure;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.DistributedMetadataLogKeyspace;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.FetchCMSLog;
import org.apache.cassandra.tcm.log.LogState;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.junit.Assert.assertEquals;

@RequiresClusterMetadataService
public class FetchCMSLogReadFailureTest extends TestBaseImpl
{
    @Test
    public void testConsistentFetchReadFailureIsReturnedToRequester() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP))
                                             .withInstanceInitializer(BB::install)
                                             .start()))
        {
            cluster.get(1).runOnInstance(() -> BB.failRead.set(true));
            long mark = cluster.get(1).logs().mark();
            String failure = cluster.get(2).callOnInstance(FetchCMSLogReadFailureTest::consistentFetchFromNode1);
            assertEquals(RequestFailureReason.UNKNOWN.name(), failure);
            cluster.get(1).logs().watchFor(mark, "Could not read the metadata log");
            cluster.checkAndResetUncaughtExceptions();
        }
    }

    private static String consistentFetchFromNode1()
    {
        AsyncPromise<String> responded = new AsyncPromise<>();
        Message<FetchCMSLog> request = Message.outWithFlag(Verb.TCM_FETCH_CMS_LOG_REQ, new FetchCMSLog(Epoch.EMPTY, true), MessageFlag.CALL_BACK_ON_FAILURE);
        MessagingService.instance().sendWithCallback(request, InetAddressAndPort.getByNameUnchecked("127.0.0.1"), new RequestCallbackWithFailure<LogState>()
        {
            public void onResponse(Message<LogState> msg)
            {
                responded.trySuccess("response");
            }

            public void onFailure(InetAddressAndPort from, RequestFailure failure)
            {
                responded.trySuccess(failure.reason.name());
            }
        });
        responded.awaitUninterruptibly(1, TimeUnit.MINUTES);
        return responded.getNow();
    }

    public static class BB
    {
        public static final AtomicBoolean failRead = new AtomicBoolean();

        public static void install(ClassLoader cl, int node)
        {
            if (node != 1)
                return;
            new ByteBuddy().rebase(DistributedMetadataLogKeyspace.class)
                           .method(named("getLogState").and(takesArguments(Epoch.class, boolean.class)))
                           .intercept(MethodDelegation.to(BB.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static LogState getLogState(Epoch since, boolean consistentFetch, @SuperCall Callable<LogState> zuper) throws Exception
        {
            if (consistentFetch && failRead.get())
                throw new ReadFailureException(ConsistencyLevel.SERIAL, 0, 1, false, Collections.emptyMap());
            return zuper.call();
        }
    }
}
