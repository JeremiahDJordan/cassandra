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

import java.util.Collections;
import java.util.Comparator;

import com.google.common.collect.ImmutableMap;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ViewReadRepairRefreshedMarkerTest extends TestBaseImpl
{
    private static final int TTL = 10;

    /**
     * A view row read-repaired with a newer row marker keeps its cells when its expired older marker is purged by a
     * compaction without the repair's sstable.
     */
    @Test
    public void testRepairedMarkerKeepsCellsThroughPartialCompaction() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                               .set("materialized_views_enabled", true)
                                                               .set("hinted_handoff_enabled", false))
                                             .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, a int, c int, m map<int, int>)"));
            cluster.schemaChange(String.format("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %s.t " +
                                               "WHERE k IS NOT NULL AND a IS NOT NULL PRIMARY KEY (a, k) WITH gc_grace_seconds = 0",
                                               KEYSPACE, KEYSPACE));
            for (int i = 1; i <= 2; i++)
            {
                int node = i;
                await().atMost(1, MINUTES).until(() -> cluster.get(node).callOnInstance(() -> SystemKeyspace.isViewBuilt(KEYSPACE, "mv")));
                cluster.get(node).nodetoolResult("disableautocompaction", KEYSPACE, "mv").asserts().success();
            }

            long beforeInsert = FBUtilities.nowInSeconds();
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, a) VALUES (1, 1) USING TTL " + TTL + " AND TIMESTAMP 10"), ALL);
            long insertedAt = System.currentTimeMillis();
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t USING TIMESTAMP 20 SET c = 1, m = {1: 1} WHERE k = 1"), ALL);
            cluster.get(2).flush(KEYSPACE);

            // node 2 misses the rewrite of the view key, which gives the view row a marker without a TTL
            cluster.filters().verbs(Verb.MUTATION_REQ.id).to(2).drop();
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t USING TIMESTAMP 30 SET a = 1 WHERE k = 1"), ONE);

            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a, k, c, m FROM %s.mv WHERE a = 1 AND k = 1"), ALL),
                       row(1, 1, 1, ImmutableMap.of(1, 1)));
            // the read ran before the older marker expired
            assertTrue(FBUtilities.nowInSeconds() < beforeInsert + TTL);
            cluster.get(2).flush(KEYSPACE);

            Thread.sleep(Math.max(0, insertedAt + (TTL + 1) * 1000L - System.currentTimeMillis()));
            cluster.get(2).runOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("mv");
                assertEquals(2, cfs.getLiveSSTables().size());
                SSTableReader older = cfs.getLiveSSTables().stream().min(Comparator.comparingLong(SSTableReader::getMinTimestamp)).get();
                SSTableReader repaired = cfs.getLiveSSTables().stream().max(Comparator.comparingLong(SSTableReader::getMinTimestamp)).get();
                long gcBefore = CompactionManager.getDefaultGcBefore(cfs, FBUtilities.nowInSeconds());
                FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(cfs, Collections.singleton(older.descriptor), gcBefore));
                assertFalse(cfs.getLiveSSTables().contains(older));
                // the older row's cells, at timestamp 20, are purged
                assertTrue(cfs.getLiveSSTables().stream().allMatch(s -> s == repaired || s.getMaxTimestamp() < 20));
            });

            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT a, k, c, m FROM %s.mv")), row(1, 1, 1, ImmutableMap.of(1, 1)));
        }
    }
}
