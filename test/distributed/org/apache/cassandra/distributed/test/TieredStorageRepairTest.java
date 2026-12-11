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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Repair streams a table on TieredCompactionStrategy into the tiers of the node that lacks its rows, in NONE, with a
 * tier set without local_options, although the node's data directories have no space left.
 */
public class TieredStorageRepairTest extends TestBaseImpl
{
    @Test
    public void testRepairInNone() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> {
                                               File root = new File(((String[]) config.get("data_file_directories"))[0]).parent();
                                               config.with(NETWORK, GOSSIP)
                                                     .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.toString())
                                                     .set("dse_table_features_enabled", true)
                                                     .set("tiered_storage_options",
                                                          Map.of("strategy1", Map.of("tiers", List.of(Map.of("paths", List.of(new File(root, "tier0").path())),
                                                                                                       Map.of("paths", List.of(new File(root, "tier1").path()))))));
                                           })
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH compaction = {'class': 'TieredCompactionStrategy', " +
                                              "'tiering_strategy': 'TimeWindowStorageStrategy', 'config': 'strategy1', 'max_tier_ages': '3600'}"));
            long now = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
            for (int k = 0; k < 10; k++)
            {
                cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?) USING TIMESTAMP ?"), k, k, now);
                cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?) USING TIMESTAMP ?"), k + 10, k, now - TimeUnit.HOURS.toMicros(2));
            }
            cluster.get(1).flush(KEYSPACE);

            cluster.get(2).nodetoolResult("disableautocompaction", KEYSPACE, "t").asserts().success();
            cluster.get(2).runOnInstance(() -> DatabaseDescriptor.setMinFreeSpacePerDriveInMebibytes(Integer.MAX_VALUE - 1));
            cluster.get(2).nodetoolResult("repair", "--full", KEYSPACE, "t").asserts().success();

            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT count(*) FROM %s.t")), row(20L));
            // tier0 has only the rows of the last hour, and tier1 only older ones
            List<String> tiers = cluster.get(2).callOnInstance(() -> {
                long hourAgo = now - TimeUnit.HOURS.toMicros(1);
                List<String> names = new ArrayList<>();
                for (SSTableReader sstable : Keyspace.open(KEYSPACE).getColumnFamilyStore("t").getLiveSSTables())
                {
                    String tier = sstable.descriptor.directory.parent().parent().name();
                    boolean byAge = tier.equals("tier0") ? sstable.getMinTimestamp() >= hourAgo : tier.equals("tier1") && sstable.getMaxTimestamp() < hourAgo;
                    names.add(byAge ? tier : sstable.toString());
                }
                return names.stream().distinct().sorted().collect(Collectors.toList());
            });
            assertThat(tiers).containsExactly("tier0", "tier1");
        }
    }
}
