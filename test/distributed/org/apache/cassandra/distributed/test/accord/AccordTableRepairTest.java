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

import java.util.concurrent.Callable;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import accord.primitives.Seekable;
import accord.utils.async.AsyncChain;
import accord.utils.async.AsyncChains;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.accord.api.PartitionKey;
import org.apache.cassandra.service.accord.txn.TxnWrite;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * Repairs of tables that use Accord, next to one that doesn't or while they migrate.
 */
@RequiresClusterMetadataService
public class AccordTableRepairTest extends TestBaseImpl
{
    @Test
    public void testRepair() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                             .set("materialized_views_enabled", true)
                                                             .set("accord.default_transactional_mode", "full"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.accord (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %1$s.accord_view AS SELECT * FROM %1$s.accord WHERE v IS NOT NULL AND k IS NOT NULL PRIMARY KEY (v, k)"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.other (k int PRIMARY KEY, v int) WITH transactional_mode = 'off'"));
            for (String table : new String[]{ "accord", "other" })
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (k, v) VALUES (1, 1)"), ConsistencyLevel.QUORUM);

            cluster.get(1).nodetoolResult("repair", KEYSPACE, "accord").asserts().success();
            cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE, "accord").asserts().success();
            cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE).asserts().success();
        }
    }

    @Test
    public void testRepairNextToBlockedTable() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                             .set("accord.repair_timeout", "20s"))
                                           .withInstanceInitializer(BlockedTable::install)
                                           .start()))
        {
            for (String table : new String[]{ "accord", "blocked" })
                cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));

            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.accord (k, v) VALUES (1, 1)"), ConsistencyLevel.QUORUM);
            try
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.blocked (k, v) VALUES (1, 1)"), ConsistencyLevel.QUORUM);
            }
            catch (RuntimeException e)
            {
                // the write is agreed, but the replicas don't apply it
            }

            cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE, "accord").asserts().success();
            cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE, "blocked").asserts().failure();
        }
    }

    @Test
    public void testRepairBeforeRangesMigrate() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK)
                                                             .set("accord.range_migration", "explicit")
                                                             .set("paxos_variant", "v2"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.to_accord (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.to_accord WITH transactional_mode = 'full'"));
            cluster.get(1).nodetoolResult("repair", "--full", KEYSPACE, "to_accord").asserts().success();

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.from_accord (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            cluster.filters().outbound().from(1).to(2).verbs(Verb.ACCORD_APPLY_REQ.id).drop();
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.from_accord (k, v) VALUES (1, 1)"), ConsistencyLevel.QUORUM);
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.from_accord WITH transactional_mode = 'off'"));
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT k, v FROM %s.from_accord")));
            cluster.filters().reset();

            // Accord still manages the table, so the repair waits for its writes
            cluster.get(1).nodetoolResult("repair", "--accord-only", KEYSPACE, "from_accord").asserts().success();
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT k, v FROM %s.from_accord")), row(1, 1));
        }
    }

    public static class BlockedTable
    {
        static void install(ClassLoader classLoader, int node)
        {
            new ByteBuddy().rebase(TxnWrite.class)
                           .method(named("applyDirect"))
                           .intercept(MethodDelegation.to(BlockedTable.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        public static AsyncChain<Void> applyDirect(@Argument(1) Seekable key, @SuperCall Callable<AsyncChain<Void>> zuper) throws Exception
        {
            if (Schema.instance.getTableMetadata(((PartitionKey) key).table()).name.equals("blocked"))
                return AsyncChains.failure(new RuntimeException("blocked"));
            return zuper.call();
        }
    }
}
