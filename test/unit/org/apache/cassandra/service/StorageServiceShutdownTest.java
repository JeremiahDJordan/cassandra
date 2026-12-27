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

package org.apache.cassandra.service;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.tcm.migration.GossipTopologyDriver;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertTrue;

public class StorageServiceShutdownTest
{
    @BeforeClass
    public static void setUpClass()
    {
        SchemaLoader.prepareServer();
    }

    /**
     * A node that joins the ring holds the lock of StorageService until the join ends.
     */
    @Test
    public void testShutdownDuringJoin() throws Throwable
    {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch joining = new CountDownLatch(1);
        CountDownLatch stopped = new CountDownLatch(1);
        executor.submit(() -> {
            synchronized (StorageService.instance)
            {
                joining.countDown();
                Uninterruptibles.awaitUninterruptibly(stopped);
            }
        });
        joining.await();

        try
        {
            Future<?> shutdown = executor.submit(() -> {
                StorageService.instance.drain(true);
                return null;
            });
            shutdown.get(2, TimeUnit.MINUTES);
            assertTrue(StorageService.instance.isShutdown());
            // a join through gossip goes on
            assertThatThrownBy(() -> GossipTopologyDriver.finishJoiningRing(Collections.emptyList(), true, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("the node is shutting down");
        }
        finally
        {
            stopped.countDown();
            executor.shutdown();
        }
    }
}
