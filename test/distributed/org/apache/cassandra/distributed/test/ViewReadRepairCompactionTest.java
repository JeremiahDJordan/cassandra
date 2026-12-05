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
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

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

public class ViewReadRepairCompactionTest extends TestBaseImpl
{
    /**
     * A view row repaired with a cell tombstone only (the replica already has the row marker) keeps the tombstone when
     * the repair's sstable is compacted without the sstable holding the marker.
     */
    @Test
    public void testRepairedTombstoneSurvivesCompactionWithoutRowMarker() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                               .set("materialized_views_enabled", true)
                                                               .set("hinted_handoff_enabled", false))
                                             .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, a int, PRIMARY KEY (k, c))"));
            cluster.schemaChange(String.format("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %s.t " +
                                               "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (k, c, v)",
                                               KEYSPACE, KEYSPACE));
            for (int i = 1; i <= 2; i++)
            {
                int node = i;
                await().atMost(1, MINUTES).until(() -> cluster.get(node).callOnInstance(() -> SystemKeyspace.isViewBuilt(KEYSPACE, "mv")));
                cluster.get(node).nodetoolResult("disableautocompaction", KEYSPACE, "mv").asserts().success();
            }

            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v, a) VALUES (1, 1, 1, 1)"), ALL);
            cluster.get(1).flush(KEYSPACE);
            cluster.get(2).flush(KEYSPACE);

            // node 2 misses the deletion of a in the base and in the view, including the view batchlog replays
            cluster.filters().verbs(Verb.MUTATION_REQ.id).to(2).drop();
            cluster.coordinator(1).execute(withKeyspace("DELETE a FROM %s.t WHERE k = 1 AND c = 1"), ONE);

            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a FROM %s.mv WHERE k = 1 AND c = 1 AND v = 1"), ALL),
                       row((Integer) null));
            cluster.get(2).flush(KEYSPACE);

            cluster.get(2).runOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("mv");
                assertEquals(2, cfs.getLiveSSTables().size());
                SSTableReader repair = cfs.getLiveSSTables().stream().max(Comparator.comparingLong(SSTableReader::getMaxTimestamp)).get();
                long gcBefore = CompactionManager.getDefaultGcBefore(cfs, FBUtilities.nowInSeconds());
                FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(cfs, Collections.singleton(repair.descriptor), gcBefore));
            });

            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT k, c, v, a FROM %s.mv")), row(1, 1, 1, null));
        }
    }

    /**
     * A view row repaired with a newer cell only (the replica already has the row marker) keeps that cell when the
     * repair's sstable is compacted with an older sstable holding the row's purgeable expired marker, without the
     * sstable holding the current marker.
     */
    @Test
    public void testRepairedCellSurvivesCompactionWithOlderExpiredRowMarker() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(c -> c.with(GOSSIP, NETWORK)
                                                               .set("materialized_views_enabled", true)
                                                               .set("hinted_handoff_enabled", false))
                                             .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, a int, PRIMARY KEY (k, c))"));
            cluster.schemaChange(String.format("CREATE MATERIALIZED VIEW %s.mv AS SELECT * FROM %s.t " +
                                               "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (k, c, v) " +
                                               "WITH gc_grace_seconds = 0",
                                               KEYSPACE, KEYSPACE));
            for (int i = 1; i <= 2; i++)
            {
                int node = i;
                await().atMost(1, MINUTES).until(() -> cluster.get(node).callOnInstance(() -> SystemKeyspace.isViewBuilt(KEYSPACE, "mv")));
                cluster.get(node).nodetoolResult("disableautocompaction", KEYSPACE, "mv").asserts().success();
            }

            // view row (1, 1, 1) is written, then deleted with an expired marker
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c, v, a) VALUES (1, 1, 1, 1)"), ALL);
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t SET v = 2 WHERE k = 1 AND c = 1"), ALL);
            cluster.get(1).flush(KEYSPACE);
            cluster.get(2).flush(KEYSPACE);

            // and written again with a newer marker
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t SET v = 1, a = 2 WHERE k = 1 AND c = 1"), ALL);
            cluster.get(1).flush(KEYSPACE);
            cluster.get(2).flush(KEYSPACE);

            // node 2 misses the next update of a, and gets it from read repair
            cluster.filters().verbs(Verb.MUTATION_REQ.id).to(2).drop();
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t SET a = 3 WHERE k = 1 AND c = 1"), ONE);
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a FROM %s.mv WHERE k = 1 AND c = 1 AND v = 1"), ALL),
                       row(3));
            cluster.get(2).flush(KEYSPACE);

            cluster.get(2).runOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("mv");
                List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
                assertEquals(3, sstables.size());
                sstables.sort(Comparator.comparingLong(SSTableReader::getMaxTimestamp));
                long expiredMarkerTime = FBUtilities.nowInSeconds();
                await().atMost(1, MINUTES).until(() -> CompactionManager.getDefaultGcBefore(cfs, FBUtilities.nowInSeconds()) > expiredMarkerTime);
                long gcBefore = CompactionManager.getDefaultGcBefore(cfs, FBUtilities.nowInSeconds());
                FBUtilities.waitOnFuture(CompactionManager.instance.submitUserDefined(cfs, Arrays.asList(sstables.get(0).descriptor, sstables.get(2).descriptor), gcBefore));
            });

            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT k, c, v, a FROM %s.mv")), row(1, 1, 1, 3));
        }
    }
}
