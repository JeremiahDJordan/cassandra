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

package org.apache.cassandra.distributed.test.accord;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

public abstract class AccordFailedApplyTestBase extends TestBaseImpl
{
    static final String TABLE = "CREATE TABLE ks.tbl (k int PRIMARY KEY, v int)";
    static final String FULL = " WITH transactional_mode='full'";
    static final ExecutorService executor = Executors.newCachedThreadPool();

    static org.apache.cassandra.distributed.api.IInstanceInitializer initializer = (cl, group, num, generation) -> {};

    interface Case { void run(Cluster cluster) throws Throwable; }

    static void log(String s)
    {
        System.out.println("RESULT " + s);
        try
        {
            java.nio.file.Path dir = java.nio.file.Paths.get("build/test/logs");
            java.nio.file.Files.createDirectories(dir);
            java.nio.file.Files.write(dir.resolve("AccordFailedApplyTest.txt"), ("RESULT " + s + "\n").getBytes(), java.nio.file.StandardOpenOption.CREATE, java.nio.file.StandardOpenOption.APPEND);
        }
        catch (java.io.IOException e) { throw new RuntimeException(e); }
    }

    static void run(Case c) throws Throwable
    {
        try (Cluster cluster = Cluster.build(3).addInstanceInitializer(initializer).withConfig(x -> x.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                 .set("write_request_timeout", "10s").set("paxos_variant", "v2")
                                                                 .set("read_request_timeout", "10s")
                                                                 .set("accord.shard_durability_cycle", "5s")
                                                                 .set("accord.global_durability_cycle", "5s")).start())
        {
            cluster.setUncaughtExceptionsFilter((i, t) -> true);
            c.run(cluster);
            log("NullPointerExceptions on node 3: " + cluster.get(3).logs().grep("java.lang.NullPointerException").getResult().size());
            for (String line : cluster.get(3).logs().grep("after it had changed|Unknown column|UnknownColumn|Unknown table|UnknownTable").getResult().subList(0, Math.min(3, cluster.get(3).logs().grep("after it had changed|Unknown column|UnknownColumn|Unknown table|UnknownTable").getResult().size())))
                log("log: " + line.substring(0, Math.min(330, line.length())));
            log("END");
        }
    }

    static void ks(Cluster cluster)
    {
        cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}");
    }

    static void late(Cluster cluster)
    {
        cluster.filters().verbs(Verb.TCM_REPLICATION.id, Verb.TCM_FETCH_CMS_LOG_RSP.id, Verb.TCM_FETCH_PEER_LOG_RSP.id).to(3).messagesMatching((from, to, message) -> {
            Uninterruptibles.sleepUninterruptibly(1500, TimeUnit.MILLISECONDS);
            return false;
        }).drop();
    }

    static void write(Cluster cluster, String cql, int first, int count) throws Throwable
    {
        List<CompletableFuture<?>> writes = new ArrayList<>();
        for (int k = first; k < first + count; k++)
        {
            int key = k;
            writes.add(CompletableFuture.runAsync(() -> cluster.coordinator(1).execute(cql, ConsistencyLevel.QUORUM, key), executor));
        }
        int failed = 0;
        String error = "";
        for (CompletableFuture<?> w : writes)
            try { w.get(); } catch (Throwable t) { failed++; error = String.valueOf(t); }
        log("writes done, failed " + failed + ' ' + error);
    }

    static int count(IInvokableInstance node, String cql)
    {
        try { return node.executeInternal(cql).length; } catch (Throwable t) { return -1; }
    }

    static void await(Cluster cluster, String what, String cql, int expected, int seconds) throws Throwable
    {
        int rows = 0;
        long start = System.nanoTime();
        while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(seconds) && (rows = count(cluster.get(3), cql)) != expected)
            Thread.sleep(1000);
        log(what + ": node 3 has " + rows + " of " + expected + ", node 1 " + count(cluster.get(1), cql) + " after " + TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) + " s");
    }

    static CompletableFuture<Void> start(IInvokableInstance node)
    {
        return CompletableFuture.runAsync(node::startup, executor);
    }

    static boolean finished(CompletableFuture<Void> f, long start, int seconds, String what) throws Throwable
    {
        try { f.get(seconds, TimeUnit.SECONDS); } catch (TimeoutException t) { }
        log(what + ": finished " + f.isDone() + (f.isCompletedExceptionally() ? " with an error" : "") + ", " + TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) + " s after its begin");
        return f.isDone();
    }

    static void repair(Cluster cluster, int node, String options)
    {
        long start = System.nanoTime();
        try
        {
            String[] args = ("repair " + options + " ks tbl").replaceAll(" +", " ").split(" ");
            log("repair " + options + " on node " + node + ": rc " + cluster.get(node).nodetoolResult(args).getRc() + " after " + TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) + " s");
        }
        catch (Throwable t) { log("repair " + options + " on node " + node + ": " + t); }
    }

    static void stopHere(boolean done)
    {
        if (!done)
        {
            log("END (start not finished)");
            Uninterruptibles.sleepUninterruptibly(2, TimeUnit.SECONDS);
            Runtime.getRuntime().halt(3);
        }
    }

    static void damaged(Cluster cluster) throws Throwable
    {
        damaged(cluster, true);
    }

    static void damaged(Cluster cluster, boolean createKeyspace) throws Throwable
    {
        if (createKeyspace)
            ks(cluster);
        late(cluster);
        cluster.get(1).schemaChangeInternal(TABLE + FULL);
        write(cluster, "INSERT INTO ks.tbl (k, v) VALUES (?, 1)", 0, 10);
        await(cluster, "new table", "SELECT * FROM ks.tbl", 10, 20);
        cluster.filters().reset();
    }
}
