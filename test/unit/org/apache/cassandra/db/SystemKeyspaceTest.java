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
package org.apache.cassandra.db;

import java.io.IOException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import com.google.common.collect.Sets;

import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.dht.ByteOrderedPartitioner.BytesToken;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.ILocalInfo;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.snapshot.SnapshotManager;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static java.lang.String.format;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.db.SystemKeyspace.LOCAL;
import static org.apache.cassandra.db.SystemKeyspace.PEERS_V2;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class SystemKeyspaceTest
{
    @BeforeClass
    public static void prepSnapshotTracker()
    {
        DatabaseDescriptor.daemonInitialization();
        CommitLog.instance.start();
        SchemaLoader.prepareServer();
    }

    @Test
    public void testLocalTokens()
    {
        // Remove all existing tokens
        Collection<Token> current = SystemKeyspace.loadTokens().asMap().get(FBUtilities.getLocalAddressAndPort());
        if (current != null && !current.isEmpty())
            SystemKeyspace.updateLocalTokens(current);

        List<Token> tokens = new ArrayList<Token>()
        {{
            for (int i = 0; i < 9; i++)
                add(new BytesToken(ByteBufferUtil.bytes(String.format("token%d", i))));
        }};

        SystemKeyspace.updateLocalTokens(tokens);
        int count = 0;

        for (Token tok : SystemKeyspace.getSavedTokens())
            assert tokens.get(count++).equals(tok);
    }

    @Test
    public void testNonLocalToken() throws UnknownHostException
    {
        BytesToken token = new BytesToken(ByteBufferUtil.bytes("token3"));
        InetAddressAndPort address = InetAddressAndPort.getByName("127.0.0.2");
        SystemKeyspace.updateTokens(address, Sets.newHashSet(token));
        assert SystemKeyspace.loadTokens().get(address).contains(token);
        SystemKeyspace.removeEndpoint(address);
        assert !SystemKeyspace.loadTokens().containsValue(token);
    }

    private void assertDeleted()
    {
        assertTrue(getSystemSnapshotFiles(SchemaConstants.SYSTEM_KEYSPACE_NAME).isEmpty());
    }

    @Test
    public void snapshotSystemKeyspaceIfUpgrading() throws IOException
    {
        // First, check that in the absence of any previous installed version, we don't create snapshots
        for (ColumnFamilyStore cfs : Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStores())
            cfs.clearUnsafe();
        SnapshotManager.instance.clearSnapshot(null, Collections.emptyMap(), SchemaConstants.SYSTEM_KEYSPACE_NAME);

        SystemKeyspace.snapshotOnVersionChange();
        assertDeleted();

        // now setup system.local as if we're upgrading from a previous version
        setupReleaseVersion(getOlderVersionString());
        SnapshotManager.instance.clearSnapshot(null, Collections.emptyMap(), SchemaConstants.SYSTEM_KEYSPACE_NAME);
        assertDeleted();

        // Compare versions again & verify that snapshots were created for all tables in the system ks
        SystemKeyspace.snapshotOnVersionChange();

        Set<String> snapshottedSystemTables = getSystemSnapshotFiles(SchemaConstants.SYSTEM_KEYSPACE_NAME);
        SystemKeyspace.metadata().tables.forEach(t -> assertTrue(snapshottedSystemTables.contains(t.name)));
        Set<String> snapshottedSchemaTables = getSystemSnapshotFiles(SchemaConstants.SCHEMA_KEYSPACE_NAME);
        SchemaKeyspace.metadata().tables.forEach(t -> assertTrue(snapshottedSchemaTables.contains(t.name)));

        // clear out the snapshots & set the previous recorded version equal to the latest, we shouldn't
        // see any new snapshots created this time.
        SnapshotManager.instance.clearSnapshot(null, Collections.emptyMap(), SchemaConstants.SYSTEM_KEYSPACE_NAME);
        setupReleaseVersion(FBUtilities.getReleaseVersionString());

        SystemKeyspace.snapshotOnVersionChange();

        // snapshotOnVersionChange for upgrade case will open a SSTR when the CFS is flushed.
        // 10 files expected.
        assertDeleted();

        SnapshotManager.instance.clearSnapshot(null, Collections.emptyMap(), SchemaConstants.SYSTEM_KEYSPACE_NAME);
    }

    @Test
    public void testPersistLocalMetadata()
    {
        SystemKeyspace.persistLocalMetadata();

        UntypedResultSet result = executeInternal(format("SELECT * FROM system.%s WHERE key='%s'", LOCAL, LOCAL));

        assertNotNull(result);
        UntypedResultSet.Row row = result.one();

        assertEquals(DatabaseDescriptor.getClusterName(), row.getString("cluster_name"));
        assertEquals(FBUtilities.getReleaseVersionString(), row.getString("release_version"));
        assertEquals(QueryProcessor.CQL_VERSION.toString(), row.getString("cql_version"));
        assertEquals(String.valueOf(ProtocolVersion.CURRENT.asInt()), row.getString("native_protocol_version"));
        assertEquals(DatabaseDescriptor.getLocator().local().datacenter, row.getString("data_center"));
        assertEquals(DatabaseDescriptor.getLocator().local().rack, row.getString("rack"));
        assertEquals(DatabaseDescriptor.getPartitioner().getClass().getName(), row.getString("partitioner"));
        assertEquals(FBUtilities.getJustBroadcastNativeAddress(), row.getInetAddress("rpc_address"));
        assertEquals(DatabaseDescriptor.getNativeTransportPort(), row.getInt("rpc_port"));
        assertEquals(FBUtilities.getJustBroadcastAddress(), row.getInetAddress("broadcast_address"));
        assertEquals(DatabaseDescriptor.getStoragePort(), row.getInt("broadcast_port"));
        assertEquals(FBUtilities.getJustLocalAddress(), row.getInetAddress("listen_address"));
        assertEquals(DatabaseDescriptor.getStoragePort(), row.getInt("listen_port"));
    }

    @Test
    public void testCompactionHistory()
    {
        // the layout of the modes before 5.0 has no compaction_properties
        Assume.assumeFalse(DatabaseDescriptor.getStorageCompatibilityMode().isBefore(CassandraVersion.CASSANDRA_5_0.major));
        String ks = "test_ks";
        String cf = "test_cf";
        long now = System.currentTimeMillis();
        Map<Integer, Long> rowsMerged = Collections.singletonMap(1, 100L);
        Map<String, String> props = Collections.singletonMap("strategy", "STCS");
        String compactionType = "TestMajor";

        Map<String, String> propertiesWithType = new HashMap<>(props);
        propertiesWithType.put("compaction_type", compactionType);

        SystemKeyspace.updateCompactionHistory(
            TimeUUID.Generator.nextTimeUUID(),
            ks,
            cf,
            now,
            1000,
            500,
            rowsMerged,
            propertiesWithType
        );

        UntypedResultSet result = executeInternal("SELECT compaction_properties FROM system.compaction_history WHERE keyspace_name=? AND columnfamily_name=? ALLOW FILTERING", ks, cf);

        assertNotNull(result);

        Map<String, String> resProps = result.one().getMap("compaction_properties", org.apache.cassandra.db.marshal.UTF8Type.instance, org.apache.cassandra.db.marshal.UTF8Type.instance);
        assertEquals(compactionType, resProps.get("compaction_type"));
    }

    @Test
    public void testIncrementAndGetGenerationAfterUpgrade()
    {
        // a gossip generation stored by an earlier version, which wrote system.local directly
        int ahead = (int) (System.currentTimeMillis() / 1000) + 3600;
        Nodes.getInstance().awaitInflightUpdateCompletion();
        executeInternal(format("INSERT INTO system.%s (key, gossip_generation) VALUES ('%s', ?)", LOCAL, LOCAL), ahead);
        Nodes.getInstance().reload();

        assertEquals(ahead + 1, SystemKeyspace.incrementAndGetGeneration());
        assertEquals(ahead + 2, SystemKeyspace.incrementAndGetGeneration());
        // stored where earlier versions read it
        assertEquals(ahead + 2, readGossipGeneration());

        // one behind the clock gives way to the current time
        Nodes.getInstance().awaitInflightUpdateCompletion();
        executeInternal(format("INSERT INTO system.%s (key, gossip_generation) VALUES ('%s', ?)", LOCAL, LOCAL), 1000);
        Nodes.getInstance().reload();

        int now = (int) (System.currentTimeMillis() / 1000);
        int generation = SystemKeyspace.incrementAndGetGeneration();
        assertThat(generation).isBetween(now, now + 1);
        assertEquals(generation, readGossipGeneration());
    }

    @Test
    public void testLoadHostIdsSkipsPeerWithoutHostId() throws UnknownHostException
    {
        // a peer row that has some of its columns but no host id yet
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.42");
        Nodes.getInstance().awaitInflightUpdateCompletion();
        executeInternal(format("INSERT INTO system.%s (peer, peer_port, data_center) VALUES (?, ?, 'dc1')", PEERS_V2),
                        peer.getAddress(), peer.getPort());
        Nodes.getInstance().reload();
        try
        {
            assertNotNull(Nodes.peers().get(peer));
            assertFalse(SystemKeyspace.loadHostIds().containsKey(peer));
        }
        finally
        {
            Nodes.peers().remove(peer, true, true);
        }
    }

    private String getOlderVersionString()
    {
        String version = FBUtilities.getReleaseVersionString();
        CassandraVersion semver = new CassandraVersion(version.contains("-") ? version.substring(0, version.indexOf('-'))
                                                                           : version);
        return (String.format("%s.%s.%s", semver.major - 1, semver.minor, semver.patch));
    }

    private Set<String> getSystemSnapshotFiles(String keyspace)
    {
        Set<String> snapshottedTableNames = new HashSet<>();
        for (ColumnFamilyStore cfs : Keyspace.open(keyspace).getColumnFamilyStores())
        {
            if (!Util.listSnapshots(cfs).isEmpty())
                snapshottedTableNames.add(cfs.getTableName());
        }
        return snapshottedTableNames;
    }

    private void setupReleaseVersion(String version)
    {
        // besides the release_version, we also need to insert the cluster_name or the check
        // in SystemKeyspace.checkHealth were we verify it matches DatabaseDescriptor will fail
        Nodes.local().update(current -> current.setReleaseVersion(new CassandraVersion(version)).setClusterName(DatabaseDescriptor.getClusterName()), true);
        String r = readLocalVersion();
        assertEquals(String.format("Expected %s, got %s", version, r), version, r);
    }

    private String readLocalVersion()
    {
        ILocalInfo info = Nodes.local().get();
        return info != null && info.getReleaseVersion() != null ? info.getReleaseVersion().toString() : null;
    }

    @Test
    public void testCompactionHistoryTableSelectionByCompatMode()
    {
        StorageCompatibilityMode original = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_4);
            TableMetadata v1Table = SystemKeyspace.metadata().tables.getNullable(SystemKeyspace.COMPACTION_HISTORY);
            assertNotNull(v1Table);
            Set<String> v1Columns = v1Table.columns().stream().map(c -> c.name.toString()).collect(Collectors.toSet());
            assertThat(v1Columns).doesNotContain("compaction_properties");

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            TableMetadata cc4Table = SystemKeyspace.metadata().tables.getNullable(SystemKeyspace.COMPACTION_HISTORY);
            assertNotNull(cc4Table);
            Set<String> cc4Columns = cc4Table.columns().stream().map(c -> c.name.toString()).collect(Collectors.toSet());
            assertThat(cc4Columns).doesNotContain("compaction_properties");

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            TableMetadata v2Table = SystemKeyspace.metadata().tables.getNullable(SystemKeyspace.COMPACTION_HISTORY);
            assertNotNull(v2Table);
            Set<String> v2Columns = v2Table.columns().stream().map(c -> c.name.toString()).collect(Collectors.toSet());
            assertThat(v2Columns).contains("compaction_properties");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(original);
        }
    }

    @Test
    public void testUpdateCompactionHistoryBefore5()
    {
        StorageCompatibilityMode original = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_4);
            TimeUUID taskId1 = TimeUUID.Generator.nextTimeUUID();
            Map<Integer, Long> partitionsMerged = Collections.singletonMap(2, 10L);
            Map<String, String> compactionProperties = Collections.singletonMap("type", "COMPACTION");

            SystemKeyspace.updateCompactionHistory(taskId1, "ks1", "cf1", System.currentTimeMillis(), 100L, 50L, partitionsMerged, compactionProperties);

            UntypedResultSet result = executeInternal(format("SELECT * FROM system.%s WHERE id = ?", SystemKeyspace.COMPACTION_HISTORY), taskId1);
            assertThat(result).isNotNull();
            assertThat(result.isEmpty()).isFalse();
            UntypedResultSet.Row row = result.one();
            assertEquals("ks1", row.getString("keyspace_name"));
            assertEquals("cf1", row.getString("columnfamily_name"));
            assertEquals(100L, row.getLong("bytes_in"));
            assertEquals(50L, row.getLong("bytes_out"));
            assertThat(row.has("compaction_properties")).isFalse();

            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
            TimeUUID taskId2 = TimeUUID.Generator.nextTimeUUID();

            SystemKeyspace.updateCompactionHistory(taskId2, "ks2", "cf2", System.currentTimeMillis(), 200L, 100L, partitionsMerged, compactionProperties);

            result = executeInternal(format("SELECT * FROM system.%s WHERE id = ?", SystemKeyspace.COMPACTION_HISTORY), taskId2);
            assertThat(result).isNotNull();
            assertThat(result.isEmpty()).isFalse();
            row = result.one();
            assertEquals("ks2", row.getString("keyspace_name"));
            assertEquals("cf2", row.getString("columnfamily_name"));
            assertEquals(200L, row.getLong("bytes_in"));
            assertEquals(100L, row.getLong("bytes_out"));
            assertThat(row.has("compaction_properties")).isFalse();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(original);
        }
    }

    private int readGossipGeneration()
    {
        return executeInternal(format("SELECT gossip_generation FROM system.%s WHERE key='%s'", LOCAL, LOCAL)).one().getInt("gossip_generation");
    }
}
