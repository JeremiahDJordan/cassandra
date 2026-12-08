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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadCommandVerbHandler;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.metrics.ReadCoordinationMetrics;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.service.StorageProxy;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Replica 2 answers the reads of keys 9, 29, ..., 89, and replica 3 those of keys 19, 39, ..., 99, 100 ms late. Node 1
 * coordinates QUORUM reads of keys 0-99, reading locally and from replica 2 or 3, so about 5% of the reads need a
 * speculative retry, which the other replica answers quickly. With speculative_retry_replica_latency_enabled the 99p
 * threshold must stay well below 100 ms, apart from a busy round's window, and reads must keep speculating.
 */
public class SpeculativeRetryInflationTest extends TestBaseImpl
{
    private static final Logger logger = LoggerFactory.getLogger(SpeculativeRetryInflationTest.class);

    private static final int SLOW_MS = 100;
    private static final int ROUNDS = 30;
    private static final int READS_PER_ROUND = 500;
    private static final long LOW_MICROS = TimeUnit.MILLISECONDS.toMicros(SLOW_MS) / 4;

    @Test
    public void testThresholdStaysLowFromNodeStart() throws Throwable
    {
        try (Cluster cluster = start(true))
        {
            setUp(cluster);
            List<long[]> rounds = new ArrayList<>();
            for (int round = 0; round < ROUNDS; round++)
                rounds.add(round(cluster));

            assertLowAndSpeculating(rounds);
        }
    }

    @Test
    public void testThresholdStartsLowWhenTurnedOn() throws Throwable
    {
        try (Cluster cluster = start(false))
        {
            setUp(cluster);
            // the coordinator latency threshold reaches the slow replica's latency at once and stays there
            List<long[]> before = new ArrayList<>();
            for (int round = 0; round < 5; round++)
                before.add(round(cluster));
            assertThat(before.get(before.size() - 1)[0]).as("thresholds per round (us) with the setting off: %s", thresholds(before))
                                                         .isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toMicros(SLOW_MS));

            cluster.get(1).runOnInstance(() -> StorageProxy.instance.setSpeculativeRetryReplicaLatencyEnabled(true));
            List<long[]> after = new ArrayList<>();
            for (int round = 0; round < ROUNDS; round++)
                after.add(round(cluster));

            assertLowAndSpeculating(after);
        }
    }

    /**
     * Replica 2 answers every read 2.5 s late, and replica 3 250 ms late. Node 1 coordinates many QUORUM reads at once,
     * with a fixed 750 ms threshold, and the reads that wait for replica 2 speculate to replica 3, far more of them than
     * the budget of two allows. Since they all wait for the same replica, most of them may.
     */
    @Test
    public void testSpeculatesAroundSlowReplicaOverBudget() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.set("speculative_retry_replica_latency_enabled", true)
                                                                       .set("speculative_retry_budget_percent", 0)
                                                                       .set("available_processors", 2)
                                                                       .set("dynamic_snitch", false))
                                           .withInstanceInitializer(SlowReplica::install)
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.kv (k int PRIMARY KEY, v int) WITH speculative_retry = 'NONE'"));
            for (int k = 0; k < 100; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.kv (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k);
            // the reads replica 3 gets as one of the first two replicas
            int contacted = readsOnReplica3(cluster, 200, 200);

            cluster.schemaChange(withKeyspace("ALTER TABLE %s.kv WITH speculative_retry = '750ms'"));
            long threshold = cluster.get(1).callOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("kv");
                cfs.updateSpeculationThreshold();
                return cfs.sampleReplicaLatencyMicros;
            });
            assertThat(threshold).isEqualTo(TimeUnit.MILLISECONDS.toMicros(750));
            cluster.get(2).runOnInstance(() -> SlowReplica.allLateMs = 2500);
            // the reads that wait for replica 3 don't speculate
            cluster.get(3).runOnInstance(() -> SlowReplica.allLateMs = 250);
            int speculated = readsOnReplica3(cluster, 200, 200) - contacted;

            long[] retries = cluster.get(1).callOnInstance(() -> new long[]{ ReadCoordinationMetrics.speculativeRetriesOverBudget.getCount(),
                                                                             ReadCoordinationMetrics.speculativeRetriesAroundSlowReplica.getCount() });
            assertThat(speculated).as("speculative retries to replica 3 of %s reads that wait for replica 2, over budget %s, around replica 2 %s",
                                      200 - contacted, retries[0], retries[1])
                                  .isGreaterThan((200 - contacted) / 2);
            assertThat(retries[1]).as("speculative retries over budget around replica 2").isPositive();
        }
    }

    /**
     * Node 1 coordinates QUORUM reads of keys 0-99, with {@code threads} at a time.
     * @return the reads replica 3 got
     */
    static int readsOnReplica3(Cluster cluster, int threads, int count) throws Exception
    {
        int before = cluster.get(3).callOnInstance(() -> SlowReplica.reads.get());
        readConcurrently(cluster, threads, count);
        return cluster.get(3).callOnInstance(() -> SlowReplica.reads.get()) - before;
    }

    private static void readConcurrently(Cluster cluster, int threads, int count) throws Exception
    {
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try
        {
            List<Future<?>> reads = new ArrayList<>();
            for (int i = 0; i < count; i++)
            {
                int k = i % 100;
                reads.add(executor.submit(() -> cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.kv WHERE k = ?"), ConsistencyLevel.QUORUM, k)));
            }
            for (Future<?> read : reads)
                read.get();
        }
        finally
        {
            executor.shutdown();
        }
    }

    private static Cluster start(boolean replicaLatency) throws Throwable
    {
        return init(Cluster.build(3)
                           // starting low, the threshold is the 89th percentile, below the 5% of reads that are slow
                           .withConfig(config -> config.set("speculative_retry_replica_latency_enabled", replicaLatency)
                                                       .set("speculative_retry_budget_percent", 10))
                           .withInstanceInitializer(SlowReplica::install)
                           .start());
    }

    private static void setUp(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.kv (k int PRIMARY KEY, v int) WITH speculative_retry = '99p'"));
        for (int k = 0; k < 100; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.kv (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k);
        cluster.get(2).runOnInstance(() -> SlowReplica.slowKeyRemainder = 9);
        cluster.get(3).runOnInstance(() -> SlowReplica.slowKeyRemainder = 19);
    }

    /**
     * Reads, then updates the threshold of node 1.
     * @return the threshold in microseconds, and the speculative retries so far
     */
    private static long[] round(Cluster cluster)
    {
        for (int i = 0; i < READS_PER_ROUND; i++)
            cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.kv WHERE k = ?"), ConsistencyLevel.QUORUM, i % 100);

        return cluster.get(1).callOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("kv");
            cfs.updateSpeculationThreshold();
            return new long[]{ cfs.speculationThresholdMicros(DatabaseDescriptor.getSpeculativeRetryReplicaLatencyEnabled()),
                               cfs.metric.speculativeRetries.getCount() };
        });
    }

    private static void assertLowAndSpeculating(List<long[]> rounds)
    {
        List<Long> thresholds = thresholds(rounds);
        logger.info("Thresholds per round (us): {}", thresholds);
        // a busy host can slow one round's reads, which stay in the window for its three updates
        assertThat(thresholds.stream().filter(threshold -> threshold >= LOW_MICROS).count()).as("high thresholds per round (us) in %s", thresholds)
                                                                                         .isLessThanOrEqualTo(3);
        List<Long> speculations = new ArrayList<>();
        for (long[] round : rounds)
            speculations.add(round[1]);
        assertThat(rounds.get(rounds.size() - 1)[1]).as("speculative retries after each round: %s", speculations)
                                                     .isGreaterThan(rounds.get(rounds.size() - 6)[1]);
    }

    private static List<Long> thresholds(List<long[]> rounds)
    {
        List<Long> thresholds = new ArrayList<>();
        for (long[] round : rounds)
            thresholds.add(round[0]);
        return thresholds;
    }

    public static class SlowReplica
    {
        // the keys k with k % 20 == slowKeyRemainder are slow
        static volatile int slowKeyRemainder = -1;
        // if set, every read is this late
        static volatile int allLateMs;
        static final AtomicInteger reads = new AtomicInteger();

        static void install(ClassLoader cl, int node)
        {
            if (node == 1)
                return;
            new ByteBuddy().rebase(ReadCommandVerbHandler.class)
                           .method(named("doVerb"))
                           .intercept(MethodDelegation.to(SlowReplica.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void doVerb(@Argument(0) Message<ReadCommand> message, @SuperCall Callable<Void> r) throws Exception
        {
            int lateMs = 0;
            if (message.payload instanceof SinglePartitionReadCommand && message.payload.metadata().name.equals("kv"))
            {
                reads.incrementAndGet();
                int key = Int32Type.instance.compose(((SinglePartitionReadCommand) message.payload).partitionKey().getKey());
                lateMs = allLateMs > 0 ? allLateMs : key % 20 == slowKeyRemainder ? SLOW_MS : 0;
            }
            // later, without holding one of the few read stage threads, so that other reads aren't delayed
            if (lateMs > 0)
                ScheduledExecutors.scheduledTasks.schedule(() -> { r.call(); return null; }, lateMs, TimeUnit.MILLISECONDS);
            else
                r.call();
        }
    }
}
