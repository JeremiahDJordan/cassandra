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

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;

public class TrieMemtableStage3PartitionDeletionTest extends TestBaseImpl
{
    @Test
    public void testUnrepairedDeletionIsNotPurgedOnRead() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.set("memtable", ImmutableMap.of(
                                               "configurations", ImmutableMap.of(
                                                   "default", ImmutableMap.of("class_name", "TrieMemtableStage3")))))
                                           .start()))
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
