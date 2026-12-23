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

package org.apache.cassandra.index.sai;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.Assert;
import org.junit.BeforeClass;
import org.slf4j.Logger;

import org.apache.cassandra.db.memtable.TrieMemtable;

import static org.apache.cassandra.config.CassandraRelevantProperties.MEMTABLE_SHARD_COUNT;

/**
 * Runs random operations on a table with a vector index from many threads, flushing now and then.
 */
public abstract class LongVectorTester extends SAITester
{
    private static final Logger logger = org.slf4j.LoggerFactory.getLogger(LongVectorTester.class);

    int numKeys = 100_000;
    int dimension = 16; // getRandom().nextIntBetween(128, 768);

    KeySet keysInserted = new KeySet();
    private static final int threadCount = 12;

    @BeforeClass
    public static void setUpClass()
    {
        MEMTABLE_SHARD_COUNT.setInt(4 * threadCount);
        SAITester.setUpClass();
    }

    @FunctionalInterface
    protected interface Op
    {
        public void run(int i) throws Throwable;
    }

    public void testConcurrentOps(Op op) throws ExecutionException, InterruptedException
    {
        Assert.assertEquals(4 * threadCount, TrieMemtable.getDefaultShardCount());
        createTable(String.format("CREATE TABLE %%s (key int primary key, value vector<float, %s>)", dimension));
        createIndex("CREATE CUSTOM INDEX ON %s(value) USING 'StorageAttachedIndex' WITH OPTIONS = { 'similarity_function': 'dot_product' }");

        AtomicInteger counter = new AtomicInteger();
        long start = System.currentTimeMillis();
        var fjp = new ForkJoinPool(threadCount);
        var keys = IntStream.range(0, numKeys).boxed().collect(Collectors.toList());
        Collections.shuffle(keys);
        var task = fjp.submit(() -> keys.stream().parallel().forEach(i ->
        {
            wrappedOp(op, i);
            if (counter.incrementAndGet() % 10_000 == 0)
            {
                var elapsed = System.currentTimeMillis() - start;
                logger.info("{} ops in {}ms = {} ops/s", counter.get(), elapsed, counter.get() * 1000.0 / elapsed);
            }
            if (ThreadLocalRandom.current().nextDouble() < 0.001)
                flush();
        }));
        fjp.shutdown();
        task.get(); // re-throw
    }

    private static void wrappedOp(Op op, Integer i)
    {
        try
        {
            op.run(i);
        }
        catch (Throwable e)
        {
            throw new RuntimeException(e);
        }
    }

    protected static class KeySet
    {
        private final Map<Integer, Integer> keys = new ConcurrentHashMap<>();
        private final AtomicInteger ordinal = new AtomicInteger();

        public void add(int key)
        {
            var i = ordinal.getAndIncrement();
            keys.put(i, key);
        }

        public int getRandom()
        {
            if (isEmpty())
                throw new IllegalStateException();
            var i = ThreadLocalRandom.current().nextInt(ordinal.get());
            // in case there is race with add(key), retry another random
            return keys.containsKey(i) ? keys.get(i) : getRandom();
        }

        public boolean isEmpty()
        {
            return keys.isEmpty();
        }
    }
}
