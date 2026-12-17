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

import java.util.List;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.db.rows.CellData;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node in storage_compatibility_mode DSE_6_8 writes sstables DSE reads (bti bb, numeric generations, deletion times
 * capped at 2038), stores batches and Paxos state at messaging version 12 and its commit log and hints at 11, and
 * doesn't start with settings that would write what DSE can't read; a node in UPGRADING writes bti da sstables with
 * UUID generations, and stores batches and Paxos state, its commit log and hints at a later messaging version.
 */
public class DseModeSSTablesTest extends TestBaseImpl
{
    @Test
    public void testWrites() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1).withConfig(config -> config.set("storage_compatibility_mode", "DSE_6_8")).start())
        {
            IInvokableInstance node = cluster.get(1);
            writeAndCompact(node);
            assertThat(sstables(node)).containsExactly("bb numeric");
            assertThat(storage(node)).containsExactly(MessagingService.VERSION_40, CommitLogDescriptor.VERSION_30, 1);

            node.shutdown().get();
            node.config().set("paxos_variant", "v2");
            assertThatThrownBy(node::startup).hasMessageContaining("storage_compatibility_mode DSE_6_8 doesn't allow settings")
                                             .hasMessageContaining("paxos_variant: v2");
        }

        try (Cluster cluster = Cluster.build(1).withConfig(config -> config.set("storage_compatibility_mode", "UPGRADING")).start())
        {
            IInvokableInstance node = cluster.get(1);
            writeAndCompact(node);
            assertThat(sstables(node)).containsExactly("da uuid");
            assertThat(storage(node)).doesNotContain(MessagingService.VERSION_40, CommitLogDescriptor.VERSION_40, CommitLogDescriptor.VERSION_30);
        }
    }

    private static void writeAndCompact(IInvokableInstance node)
    {
        node.schemaChangeInternal(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
        node.schemaChangeInternal(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
        for (int i = 0; i < 2; i++)
        {
            node.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), i, i);
            node.flush(KEYSPACE);
        }
        node.forceCompact(KEYSPACE, "tbl");
    }

    private static List<String> sstables(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> {
            return Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").getLiveSSTables().stream()
                           .map(SSTableReader::getDescriptor)
                           .map(d -> d.version.version + (d.id instanceof SequenceBasedSSTableId ? " numeric" : " uuid"))
                           .collect(Collectors.toList());
        });
    }

    // the storage messaging version, the commit log version and whether deletion times are capped at 2038
    private static List<Integer> storage(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> List.of(StorageCompatibilityMode.current().storageMessagingVersion(),
                                                     CommitLogDescriptor.currentStorageVersion(),
                                                     CellData.getVersionedMaxDeletiontionTime() == CellData.MAX_DELETION_TIME_2038_LEGACY_CAP ? 1 : 0));
    }
}
