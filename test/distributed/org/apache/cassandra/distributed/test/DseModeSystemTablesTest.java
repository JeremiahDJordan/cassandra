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

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node in storage_compatibility_mode DSE_6_8 writes system.compaction_history, system.peer_events and system.local
 * with DSE's definitions of them, and reads them after moving to UPGRADING and NONE; a node in HCD_1 writes its own. A
 * node in DSE_5_1 doesn't write the definitions of its own system keyspaces into system_schema.
 */
public class DseModeSystemTablesTest extends TestBaseImpl
{
    @Test
    public void testSystemTables() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1).withConfig(config -> config.set("storage_compatibility_mode", "DSE_6_8")).start())
        {
            IInvokableInstance node = cluster.get(1);
            writeAndCompact(node);
            assertThat(headers(node)).containsExactly("compaction_history key org.apache.cassandra.db.marshal.UUIDType",
                                                      "peer_events hints_dropped org.apache.cassandra.db.marshal.MapType(org.apache.cassandra.db.marshal.UUIDType,org.apache.cassandra.db.marshal.Int32Type)",
                                                      "local ports false");

            UUID hostId = node.callOnInstance(SystemKeyspace::getLocalHostId);
            List<String> history = compactionHistory(node);
            assertThat(history).isNotEmpty();
            String hintsDropped = hintsDropped(node);
            assertThat(hintsDropped).isNotEqualTo("{}");
            for (String mode : new String[]{ "UPGRADING", "NONE" })
            {
                node.shutdown().get();
                node.config().set("storage_compatibility_mode", mode);
                node.startup();
                assertThat(node.callOnInstance(SystemKeyspace::getLocalHostId)).isEqualTo(hostId);
                assertThat(compactionHistory(node)).isEqualTo(history);
                assertThat(hintsDropped(node)).isEqualTo(hintsDropped);
                node.nodetoolResult("compactionhistory").asserts().success();
            }
            // the sstables written in DSE_6_8 compact with those written in NONE into sstables of this software's definitions
            writeAndCompact(node);
            node.forceCompact(SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.COMPACTION_HISTORY);
            node.forceCompact(SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.LEGACY_PEER_EVENTS);
            assertThat(headers(node)).containsExactly("compaction_history key org.apache.cassandra.db.marshal.TimeUUIDType",
                                                      "peer_events hints_dropped org.apache.cassandra.db.marshal.MapType(org.apache.cassandra.db.marshal.TimeUUIDType,org.apache.cassandra.db.marshal.Int32Type)",
                                                      "local ports true");
            assertThat(compactionHistory(node)).containsAll(history).hasSizeGreaterThan(history.size());
            assertThat((Map<?, ?>) node.executeInternal("SELECT hints_dropped FROM system.peer_events")[0][0]).hasSize(2);
        }

        try (Cluster cluster = Cluster.build(1).withConfig(config -> config.set("storage_compatibility_mode", "HCD_1")).start())
        {
            IInvokableInstance node = cluster.get(1);
            writeAndCompact(node);
            assertThat(headers(node)).containsExactly("compaction_history key org.apache.cassandra.db.marshal.TimeUUIDType",
                                                      "peer_events hints_dropped org.apache.cassandra.db.marshal.MapType(org.apache.cassandra.db.marshal.TimeUUIDType,org.apache.cassandra.db.marshal.Int32Type)",
                                                      "local ports true");
        }
    }

    @Test
    public void testNoSystemKeyspaceSchemaInDse51() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1).withConfig(config -> config.set("storage_compatibility_mode", "DSE_5_1")
                                                                           .set("sstable", Map.of("selected_format", "big"))).start())
        {
            IInvokableInstance node = cluster.get(1);
            String query = "SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'system'";
            assertThat(node.executeInternal(query)).isEmpty();
            node.shutdown().get();
            node.config().set("storage_compatibility_mode", "NONE");
            node.startup();
            assertThat(node.executeInternal(query)).isNotEmpty();
        }
    }

    // writes compaction_history, peer_events and local, and flushes them
    private static void writeAndCompact(IInvokableInstance node)
    {
        node.schemaChangeInternal(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
        node.schemaChangeInternal(withKeyspace("CREATE TABLE IF NOT EXISTS %s.tbl (pk int PRIMARY KEY, v int)"));
        for (int i = 0; i < 2; i++)
        {
            node.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), i, i);
            node.flush(KEYSPACE);
        }
        node.forceCompact(KEYSPACE, "tbl");
        node.runOnInstance(() -> SystemKeyspace.updateHintsDropped(FBUtilities.getBroadcastAddressAndPort(), TimeUUID.Generator.nextTimeUUID(), 1));
        node.flush(SchemaConstants.SYSTEM_KEYSPACE_NAME);
    }

    private static String hintsDropped(IInvokableInstance instance)
    {
        Object[][] rows = instance.executeInternal("SELECT hints_dropped FROM system.peer_events");
        assertThat(rows.length).isEqualTo(1);
        return String.valueOf(rows[0][0]);
    }

    private static List<String> compactionHistory(IInvokableInstance instance)
    {
        List<String> ids = new ArrayList<>();
        for (Object[] row : instance.executeInternal("SELECT id FROM system.compaction_history WHERE keyspace_name = ? ALLOW FILTERING", KEYSPACE))
            ids.add(row[0].toString());
        Collections.sort(ids);
        return ids;
    }

    // the partition key type of compaction_history's sstables, the type of hints_dropped in peer_events', and whether
    // local's have the port columns
    private static List<String> headers(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> {
            Keyspace system = Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME);
            Set<String> headers = new LinkedHashSet<>();
            for (SSTableReader sstable : system.getColumnFamilyStore(SystemKeyspace.COMPACTION_HISTORY).getLiveSSTables())
                headers.add("compaction_history key " + sstable.header.keyType());
            for (SSTableReader sstable : system.getColumnFamilyStore(SystemKeyspace.LEGACY_PEER_EVENTS).getLiveSSTables())
                sstable.header.columns().forEach(column -> headers.add("peer_events " + column.name + ' ' + sstable.header.getType(column)));
            ColumnFamilyStore local = system.getColumnFamilyStore(SystemKeyspace.LOCAL);
            boolean ports = false;
            for (SSTableReader sstable : local.getLiveSSTables())
                ports |= sstable.header.columns().regulars.stream().anyMatch(column -> column.name.toString().endsWith("_port"));
            headers.add(local.getLiveSSTables().isEmpty() ? "local no sstable" : "local ports " + ports);
            return new ArrayList<>(headers);
        });
    }
}
