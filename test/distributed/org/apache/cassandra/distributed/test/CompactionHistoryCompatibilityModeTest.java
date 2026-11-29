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

import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

public class CompactionHistoryCompatibilityModeTest extends TestBaseImpl
{
    /**
     * A node restarted in HCD_1 reads the compaction history written in NONE, which has compaction_properties, from
     * sstables and from the commit log.
     */
    @Test
    public void testCompactionHistoryAfterSwitchToHcd1() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withDataDirCount(1)
                                           .withConfig(config -> config.set("storage_compatibility_mode", StorageCompatibilityMode.NONE.toString())
                                                                       .set("sstable", Map.of("selected_format", "bti")))
                                           .start()))
        {
            IInvokableInstance node = cluster.get(1);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            node.nodetool("disableautocompaction", KEYSPACE);
            node.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"));
            node.flush(KEYSPACE);
            node.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (2, 2)"));
            node.flush(KEYSPACE);
            node.forceCompact(KEYSPACE, "tbl");
            node.flush(SchemaConstants.SYSTEM_KEYSPACE_NAME);
            node.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (2, 2)"));
            node.flush(KEYSPACE);
            node.forceCompact(KEYSPACE, "tbl");
            assertThat(compactionHistoryRows(node)).isEqualTo(2);

            node.shutdown().get();
            node.config().set("storage_compatibility_mode", StorageCompatibilityMode.HCD_1.toString());
            node.startup();

            assertRows(node.executeInternal(withKeyspace("SELECT pk, v FROM %s.tbl")), row(1, 1), row(2, 2));
            assertThat(compactionHistoryRows(node)).isEqualTo(2);
        }
    }

    private static int compactionHistoryRows(IInvokableInstance node)
    {
        return node.executeInternal("SELECT id FROM system.compaction_history WHERE keyspace_name = ? AND columnfamily_name = 'tbl' ALLOW FILTERING", KEYSPACE).length;
    }
}
