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
package org.apache.cassandra.hints;

import java.util.UUID;
import java.util.concurrent.Future;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.File;

import static org.junit.Assert.assertTrue;

public class HintsWriteExecutorTest
{
    @Rule
    public TemporaryFolder temporaryFolder = new TemporaryFolder();

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization();
        HintsBufferTest.defineSchema();
    }

    @Test
    public void testFlushOfStoresWritesHintsOfTheReplacedBuffer() throws Exception
    {
        HintsCatalog catalog = HintsCatalog.load(new File(temporaryFolder.newFolder().toPath()), ImmutableMap.of());
        HintsWriteExecutor executor = new HintsWriteExecutor(catalog);
        HintsBufferPool pool = new HintsBufferPool(256, executor::flushBuffer);
        HintsBufferPool otherPool = new HintsBufferPool(256, executor::flushBuffer);
        HintsStore store = catalog.get(UUID.randomUUID());
        HintsBuffer first = pool.currentBuffer();
        pool.write(ImmutableList.of(store.hostId), HintsBufferTest.createHint(0, 0));

        // buffers with a pending write hold up the tasks behind them
        HintsBuffer blockedBefore = HintsBuffer.create(256);
        HintsBuffer blockedAfter = HintsBuffer.create(256);
        HintsBuffer.Allocation pendingBefore = blockedBefore.allocate(1);
        HintsBuffer.Allocation pendingAfter = blockedAfter.allocate(1);
        executor.flushBuffer(blockedBefore, otherPool);
        Future<?> flush = executor.flushBufferPool(pool, ImmutableList.of(store));
        executor.flushBuffer(blockedAfter, otherPool);
        while (pool.currentBuffer() == first)
            pool.write(ImmutableList.of(UUID.randomUUID()), HintsBufferTest.createHint(0, 0));

        pendingBefore.close();
        flush.get();
        boolean written = store.isWriting();
        pendingAfter.close();
        executor.shutdownBlocking();

        assertTrue(written);
    }
}
