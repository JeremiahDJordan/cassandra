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

package org.apache.cassandra.cql3.validation.entities;


import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.schema.AlterSchemaStatement;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.StubIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.tcm.transformations.AlterSchema;
import org.apache.cassandra.tcm.transformations.ForceSnapshot;
import org.apache.cassandra.tcm.transformations.Startup;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRUSTED_INDEX_IMPLEMENTATIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.VECTOR_FLOAT_ONLY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class Apache60SchemaTest extends CQLTester
{
    private NodeId peerId;

    @Before
    public void registerApachePeer() throws Throwable
    {
        // Start this node before adding a V11 peer to its directory.
        requireNetwork();
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        peerId = ClusterMetadataTestHelper.register(peer, "dc1", "rack1");
        ClusterMetadata metadata = ClusterMetadata.current();
        Directory directory = metadata.directory.withNodeVersion(peerId, new NodeVersion(new CassandraVersion("6.0.0"), Version.V11));
        ClusterMetadataTestHelper.commit(new ForceSnapshot(metadata.transformer().with(directory).build().metadata));
    }

    @After
    public void unregisterPeer()
    {
        ClusterMetadataTestHelper.unregister(peerId);
    }

    @Test
    public void testSchemaCompatibilityBeforeCommit() throws Throwable
    {
        String table = KEYSPACE + ".apache_v11";
        executeNet("CREATE TABLE " + table + " (k int PRIMARY KEY, v int CHECK v > 0)");
        String addType = "ALTER TABLE " + table + " ADD d map<int, frozen<list<'DateRangeType'>>>";
        assertRefused(addType, "DateRangeType");
        assertInvalidMessageNet("DROPPED COLUMN RECORD", "CREATE TABLE " + table + "_copy (k int PRIMARY KEY) " +
                                                         "WITH DROPPED COLUMN RECORD d int USING TIMESTAMP 1680702275400000");
        assertInvalidMessageNet("TieredCompactionStrategy", "ALTER TABLE " + table + " WITH compaction = {'class': 'TieredCompactionStrategy'}");
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
            assertInvalidMessageNet("MemoryOnlyStrategy", "CREATE TABLE " + table + "_copy LIKE " + table + " WITH compaction = {'class': 'MemoryOnlyStrategy'}");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
        ClusterMetadataTestHelper.commit(new Startup(peerId, new NodeAddresses(InetAddressAndPort.getByName("127.0.0.2")), NodeVersion.CURRENT));
        executeNet(addType);
    }

    @Test
    public void testViewRestrictions() throws Throwable
    {
        String table = KEYSPACE + ".vbase";
        executeNet("CREATE TABLE " + table + " (k int, c int, PRIMARY KEY (k, c))");
        assertRefused("CREATE MATERIALIZED VIEW " + KEYSPACE + ".vor AS SELECT * FROM " + table +
                      " WHERE k IS NOT NULL AND c IS NOT NULL AND (c = 1 OR c = 2) PRIMARY KEY (c, k)", "OR in WHERE clause");
        assertRefused("CREATE MATERIALIZED VIEW " + KEYSPACE + ".vgroup AS SELECT * FROM " + table +
                      " WHERE k IS NOT NULL AND c IS NOT NULL AND (c > 1 AND c < 5) PRIMARY KEY (c, k)", "parenthesized conditions");
        executeNet("CREATE TABLE " + KEYSPACE + ".vpoints (k int PRIMARY KEY, v vector<float, 2>)");
        assertRefused("CREATE MATERIALIZED VIEW " + KEYSPACE + ".vgeo AS SELECT * FROM " + KEYSPACE + ".vpoints" +
                      " WHERE k IS NOT NULL AND v IS NOT NULL AND GEO_DISTANCE(v, [1.0, 2.0]) < 100 PRIMARY KEY (v, k)", "GEO_DISTANCE");
        executeNet("CREATE MATERIALIZED VIEW " + KEYSPACE + ".vrange AS SELECT * FROM " + table +
                   " WHERE k IS NOT NULL AND c IS NOT NULL AND c > 1 AND c < 5 PRIMARY KEY (c, k)");
    }

    @Test
    public void testTypeRestrictions() throws Throwable
    {
        executeNet("CREATE TYPE " + KEYSPACE + ".inner_type (k int)");
        assertRefused("CREATE TYPE " + KEYSPACE + ".outer_type (nested inner_type)", "non-frozen UDT");
        assertRefused("CREATE TYPE " + KEYSPACE + ".outer_type (l list<inner_type>)", "non-frozen type inside");
        assertRefused("CREATE TYPE " + KEYSPACE + ".outer_type (l list<list<int>>)", "non-frozen type inside");
        assertRefused("CREATE TYPE " + KEYSPACE + ".outer_type (s set<duration>)", "duration as a set element");
        executeNet("CREATE TYPE " + KEYSPACE + ".outer_type (nested frozen<inner_type>, l frozen<list<list<int>>>, s list<int>)");
        assertRefused("ALTER TYPE " + KEYSPACE + ".outer_type ADD m map<duration, int>", "duration as a map key");
        assertRefused("ALTER TYPE " + KEYSPACE + ".outer_type ADD n list<inner_type>", "non-frozen type inside");

        String table = KEYSPACE + ".durations";
        assertRefused("CREATE TABLE " + table + " (k int PRIMARY KEY, s frozen<set<duration>>)", "duration as a set element");
        executeNet("CREATE TABLE " + table + " (k int PRIMARY KEY, v inner_type, m map<int, duration>)");
        assertRefused("ALTER TABLE " + table + " ADD d frozen<map<duration, int>>", "duration as a map key");
        assertRefused("ALTER TABLE " + table + " DROP v", "cannot drop non-frozen user type column v");

        String function = "CREATE FUNCTION " + KEYSPACE + ".f (a %s) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 1;'";
        assertRefused(String.format(function, "map<counter, int>"), "counter as a map key");
        assertRefused(String.format(function, "tuple<counter, int>"), "counter inside a tuple");
        assertRefused(String.format(function, "list<frozen<list<counter>>>"), "counter inside a nested collection");
        try (WithProperties properties = new WithProperties().set(VECTOR_FLOAT_ONLY, false))
        {
            assertRefused(String.format(function, "vector<list<list<int>>, 2>"), "non-frozen type inside");
        }
        executeNet(String.format(function, "map<int, counter>"));
    }

    @Test
    public void testEarlierDropTimestamp() throws Throwable
    {
        String table = KEYSPACE + ".twodrops";
        executeNet("CREATE TABLE " + table + " (k int PRIMARY KEY, v int)");
        executeNet("ALTER TABLE " + table + " DROP v USING TIMESTAMP 2000");
        executeNet("ALTER TABLE " + table + " ADD v int");
        executeNet("ALTER TABLE " + table + " DROP v USING TIMESTAMP 1000");
        executeNet("ALTER TABLE " + table + " ADD v int");
    }

    @Test
    public void testApacheCompactionAndIdentifiers() throws Throwable
    {
        executeNet("CREATE TYPE " + KEYSPACE + ".geo_distance (k int)");
        executeNet("CREATE FUNCTION " + KEYSPACE + ".GEO_DISTANCE(x int) RETURNS NULL ON NULL INPUT RETURNS int " +
                   "LANGUAGE java AS 'return x;'");
        assertRowsNet(executeNet("SELECT function_name FROM system_schema.functions WHERE keyspace_name = ? AND function_name = 'geo_distance'",
                                 KEYSPACE), row("geo_distance"));
        String table = KEYSPACE + ".geo_distance";
        executeNet("CREATE TABLE " + table + " (k int PRIMARY KEY, geo_distance int)");
        executeNet("ALTER TABLE " + table + " WITH compaction = {'class': 'UnifiedCompactionStrategy', " +
                   "'parallelize_output_shards': 'false', 'max_sstables_per_shard_factor': '2'}");
        executeNet("ALTER TABLE " + table + " ADD v int");
    }

    @Test
    public void testCoordinatorSettings() throws Throwable
    {
        String table = KEYSPACE + ".memtable_v11";
        executeNet("CREATE TABLE " + table + " (k int PRIMARY KEY)");
        String statement = "ALTER TABLE " + table + " WITH memtable = 'trie_stage1'";
        assertInvalidMessageNet("trie_stage1", statement);
        // A change validated by another coordinator must survive different settings on the CMS.
        ClusterMetadataService.instance().commit(new AlterSchema((AlterSchemaStatement) QueryProcessor.parseStatement(statement, ClientState.forInternalCalls())));
        executeNet("ALTER TABLE " + table + " ADD other int");
    }

    /**
     * The new table only gets a memtable configuration that Apache doesn't have once the statement is made again.
     */
    @Test
    public void testChangeMadeAgain()
    {
        String source = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        AlterSchemaStatement copy = parse("CREATE TABLE " + KEYSPACE + ".copied LIKE " + source);
        ClusterMetadata validated = ClusterMetadata.current();
        // another coordinator with other settings
        ClusterMetadataService.instance().commit(new AlterSchema(parse("ALTER TABLE " + source + " WITH memtable = 'trie_stage1'")));

        assertThatThrownBy(() -> Schema.instance.submitWithDiff(copy, validated)).isInstanceOf(InvalidRequestException.class).hasMessageContaining("trie_stage1");
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, "copied")).isNull();
    }

    private static AlterSchemaStatement parse(String statement)
    {
        return (AlterSchemaStatement) QueryProcessor.parseStatement(statement, ClientState.forInternalCalls());
    }

    @Test
    public void testTrustedAlias() throws Throwable
    {
        try
        {
            IndexMetadata.loadTrustedIndexImplementations(StubIndex.class.getName());
            executeNet("CREATE TABLE " + KEYSPACE + ".alias_base (k int PRIMARY KEY, v int)");
            String statement = "CREATE CUSTOM INDEX stub_index ON " + KEYSPACE + ".alias_base (v) USING 'StubIndex'";
            AlterSchemaStatement parsed = (AlterSchemaStatement) QueryProcessor.parseStatement(statement, ClientState.forInternalCalls());
            assertThat(parsed.apply(ClusterMetadata.current()).getNullable(KEYSPACE).getTableNullable("alias_base").indexes.get("stub_index").get().options)
            .containsEntry(IndexTarget.CUSTOM_INDEX_OPTION_NAME, StubIndex.class.getName());
        }
        finally
        {
            IndexMetadata.loadTrustedIndexImplementations(TRUSTED_INDEX_IMPLEMENTATIONS.getString());
        }
    }

    private void assertRefused(String statement, String reason) throws Throwable
    {
        ClusterMetadata before = ClusterMetadata.current();
        assertInvalidMessageNet(reason, statement);
        AlterSchema transformation = new AlterSchema((AlterSchemaStatement) QueryProcessor.parseStatement(statement, ClientState.forInternalCalls()));
        assertThatThrownBy(() -> ClusterMetadataService.instance().commit(transformation))
        .hasMessageContaining(reason);
        assertThat(ClusterMetadata.current().epoch).isEqualTo(before.epoch);
    }

    @Test
    public void testIgnoredOptionsAreOmittedFromTheLog()
    {
        assertLogText("ALTER TABLE ks.t WITH nodesync = {'enabled': 'false'} AND comment = 'kept'", "nodesync");
        assertLogText("CREATE TABLE ks.copy LIKE ks.t WITH nodesync = {'enabled': 'false'} AND comment = 'kept'", "nodesync");
        assertLogText("ALTER KEYSPACE ks WITH graph_engine = 'Core' AND durable_writes = false", "graph_engine");
    }

    private static void assertLogText(String statement, String ignored)
    {
        AlterSchemaStatement parsed = (AlterSchemaStatement) QueryProcessor.parseStatement(statement, ClientState.forInternalCalls());
        assertThat(parsed.cql()).doesNotContain(ignored);
        QueryProcessor.parseStatement(parsed.cql(), ClientState.forInternalCalls());
    }
}
