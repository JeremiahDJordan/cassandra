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

import java.io.IOException;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.local.CommandStores.StoreFinder;
import accord.local.Node;
import accord.primitives.Ranges;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.utils.Clock;

import static accord.local.RedundantStatus.Property.LOCALLY_APPLIED;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;

public class AccordTombstonePurgeTest extends AccordTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(AccordTombstonePurgeTest.class);

    @Override
    protected Logger logger()
    {
        return logger;
    }

    @BeforeClass
    public static void setupClass() throws IOException
    {
        AccordTestBase.setupCluster(builder -> builder.withConfig(config -> config.with(Feature.NETWORK)
                                                                                  .set("paxos_variant", "v2")
                                                                                  .set("hinted_handoff_enabled", false)
                                                                                  .set("accord.shard_durability_cycle", "10s")
                                                                                  .set("accord.global_durability_cycle", "10s")), 3);
    }

    /**
     * Node 3 misses a delete from before the table was altered. The repair of the migration must not bring the row back.
     */
    @Test
    public void testDeleteBeforeMigration() throws Exception
    {
        String keyspace = KEYSPACE;
        String table = accordTableName;
        test("CREATE TABLE " + qualifiedAccordTableName + " (k int PRIMARY KEY, v int)", cluster -> {
            cluster.coordinator(1).execute("INSERT INTO " + qualifiedAccordTableName + " (k, v) VALUES (1, 1)", ConsistencyLevel.ALL);
            IMessageFilters.Filter filter = cluster.filters().verbs(Verb.MUTATION_REQ.id).to(3).drop();
            cluster.coordinator(1).execute("DELETE FROM " + qualifiedAccordTableName + " WHERE k = 1", ConsistencyLevel.QUORUM);
            filter.off();
            long deleted = TimeUnit.MILLISECONDS.toMicros(Clock.Global.currentTimeMillis());
            cluster.schemaChange("ALTER TABLE " + qualifiedAccordTableName + " WITH transactional_mode = 'full'");
            for (int node = 1; node <= 2; node++)
            {
                int id = node;
                // tombstones have a time in seconds
                Awaitility.await().atMost(3, TimeUnit.MINUTES)
                          .until(() -> cluster.get(id).callOnInstance(() -> appliedBefore(keyspace, table)) > deleted + TimeUnit.SECONDS.toMicros(2));
                cluster.get(id).flush(KEYSPACE);
                cluster.get(id).forceCompact(KEYSPACE, table);
            }

            cluster.get(1).nodetoolResult("repair", "-full", KEYSPACE, table).asserts().success();
            assertRows(cluster.coordinator(1).execute("SELECT * FROM " + qualifiedAccordTableName + " WHERE k = 1", ConsistencyLevel.QUORUM));
        });
    }

    @Test
    public void testPurgeAfterGcGrace() throws Exception
    {
        String keyspace = KEYSPACE;
        String table = accordTableName;
        test("CREATE TABLE " + qualifiedAccordTableName + " (k int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND gc_grace_seconds = 0", cluster -> {
            cluster.coordinator(1).execute("INSERT INTO " + qualifiedAccordTableName + " (k, v) VALUES (1, 1)", ConsistencyLevel.QUORUM);
            cluster.coordinator(1).execute("DELETE FROM " + qualifiedAccordTableName + " WHERE k = 1", ConsistencyLevel.QUORUM);
            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> {
                cluster.get(1).flush(KEYSPACE);
                cluster.get(1).forceCompact(KEYSPACE, table);
                return cluster.get(1).callOnInstance(() -> ColumnFamilyStore.getIfExists(keyspace, table).getLiveSSTables().isEmpty());
            });
        });
    }

    /**
     * The time in microseconds up to which this node and all other replicas have applied the transactions
     */
    private static long appliedBefore(String keyspace, String table)
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(keyspace, table);
        Ranges ranges = Ranges.of(TokenRange.fullRange(cfs.metadata().id, cfs.getPartitioner()));
        Node node = AccordService.unsafeInstance().node();
        long universal = node.durableBefore().foldlWithDefault(ranges, (e, v) -> e == null ? 0L : Math.min(e.universal.hlc(), v), null, Long.MAX_VALUE);
        return node.commandStores().mapReduceUnsafe(StoreFinder.selector(ranges, Long.MIN_VALUE, Long.MAX_VALUE),
                                                    (ignore, store) -> ((AccordCommandStore) store).safeGetRedundantBefore().foldl(ranges, (bounds, v) -> bounds.maxBound(LOCALLY_APPLIED).hlc(), Long.MAX_VALUE),
                                                    Math::min, universal);
    }
}
