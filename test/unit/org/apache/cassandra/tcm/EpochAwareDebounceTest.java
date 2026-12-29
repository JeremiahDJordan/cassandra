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

package org.apache.cassandra.tcm;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class EpochAwareDebounceTest
{
    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test(timeout = 60000)
    public void testCallWhileAnotherStartsToFetch() throws Exception
    {
        AsyncPromise<ClusterMetadata> fetched = new AsyncPromise<>();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<Future<ClusterMetadata>> first = CompletableFuture.supplyAsync(() -> EpochAwareDebounce.instance.getAsync(() -> {
            started.countDown();
            try
            {
                release.await();
            }
            catch (InterruptedException e)
            {
                throw new RuntimeException(e);
            }
            return fetched;
        }, Epoch.create(10)));
        started.await();
        try
        {
            CompletableFuture<Future<ClusterMetadata>> second = CompletableFuture.supplyAsync(() -> EpochAwareDebounce.instance.getAsync(() -> {
                throw new AssertionError();
            }, Epoch.create(10)));
            Future<ClusterMetadata> future = second.get(30, TimeUnit.SECONDS);
            assertFalse(future.isDone());

            // it is cancelled for both
            future.cancel(true);
            release.countDown();
            assertTrue(first.get(30, TimeUnit.SECONDS).isCancelled());
            assertTrue(fetched.isCancelled());
        }
        finally
        {
            release.countDown();
        }
    }
}
