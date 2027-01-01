/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test;

import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PAXOS2_COMMIT_AND_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_COMMIT_REMOTE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS_COMMIT_REQ;

/**
 * Partition deletions whose update holds nothing else, which depend on the stats of the update.
 */
public class TrieMemtableStage3PartitionDeletionTest extends TestBaseImpl
{
    private Cluster createCluster(int nodes) throws Exception
    {
        return init(Cluster.build(nodes)
                           .withConfig(c -> c.set("paxos_variant", "v2")
                                             .set("memtable", ImmutableMap.of(
                                                 "configurations", ImmutableMap.of(
                                                     "default", ImmutableMap.of("class_name", "TrieMemtableStage3")))))
                           .start());
    }

    @Test
    public void testAcceptedDeletionIsCompleted() throws Exception
    {
        try (Cluster cluster = createCluster(3))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (1, 1)"), ConsistencyLevel.ALL);

            // the deletion is accepted by a majority, but only the coordinator gets its commit
            IMessageFilters.Filter commits = cluster.filters()
                                                    .verbs(PAXOS_COMMIT_REQ.id, PAXOS2_COMMIT_REMOTE_REQ.id, PAXOS2_COMMIT_AND_PREPARE_REQ.id)
                                                    .from(1).to(2, 3).drop();
            assertRows(cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t WHERE k = 1 IF EXISTS"), ConsistencyLevel.ONE), row(true));
            cluster.filters().allVerbs().from(1).to(2, 3).drop();
            cluster.filters().allVerbs().from(2, 3).to(1).drop();
            commits.off();

            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT * FROM %s.t WHERE k = 1"), ConsistencyLevel.SERIAL));
        }
    }

    @Test
    public void testUnrepairedDeletionIsNotPurgedOnRead() throws Exception
    {
        try (Cluster cluster = createCluster(2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, PRIMARY KEY (k, c)) WITH gc_grace_seconds = 1 " +
                                              "AND compaction = {'class': 'SizeTieredCompactionStrategy', 'only_purge_repaired_tombstones': 'true'}"));
            for (int k = 1; k <= 2; k++)
            {
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, c) VALUES (?, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL, k);
                // node 2 misses the deletion
                cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t USING TIMESTAMP 2 WHERE k = ?"), k);
            }
            Uninterruptibles.sleepUninterruptibly(3, TimeUnit.SECONDS);

            // the first read repairs its partition, the second one reads the other partition, too
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT * FROM %s.t WHERE k = 1"), ConsistencyLevel.ALL));
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT * FROM %s.t"), ConsistencyLevel.ALL));
        }
    }
}
