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

package org.apache.cassandra.schema;

import java.util.List;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.WhereClause;
import org.apache.cassandra.cql3.statements.schema.AlterSchemaStatement;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.migration.GossipSchemaGate;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRUSTED_INDEX_IMPLEMENTATIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.UCS_TARGET_SSTABLE_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.VECTOR_FLOAT_ONLY;
import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_5;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SchemaCompatibilityTest extends CQLTester
{
    @Test
    public void testCompaction()
    {
        checkStatement("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'min_threshold': '6', 'bucket_high': '2'}");
        checkStatement("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'LeveledCompactionStrategy', 'sstable_size_in_mb': '80'}");
        checkStatement("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '2', 'bucket_high': '2'}");
        checkStatement("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T4, L10, N, -2'}");
        checkStatement("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'min_sstable_size': '700MiB', 'flush_size_override': '1MiB'}");

        assertRefused("compaction option 'log' of SizeTieredCompactionStrategy",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'log': 'all'}");
        assertRefused("compaction option 'adaptive' of UnifiedCompactionStrategy",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'adaptive': 'false'}");
        assertRefused("compaction option 'max_sstables_per_shard_factor' of UnifiedCompactionStrategy",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'max_sstables_per_shard_factor': '2'}");
        assertRefused("compaction options of UnifiedCompactionStrategy: ",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'min_sstable_size': 'auto'}");
        assertRefused("compaction options of UnifiedCompactionStrategy: min_sstable_size 800MiB",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'min_sstable_size': '800MiB'}");
        assertRefused("compaction options of UnifiedCompactionStrategy: flush_size_override 512KiB",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'flush_size_override': '512KiB'}");

        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertRefused("compaction option 'num_shards' of UnifiedCompactionStrategy",
                      "ALTER TABLE " + KEYSPACE + '.' + table + " WITH compaction = {'class': 'UnifiedCompactionStrategy', 'num_shards': '4'}");
    }

    @Test
    public void testCompression()
    {
        checkStatement("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': '32', 'lz4_compressor_type': 'high'}");
        checkStatement("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compression = {'class': 'ZstdCompressor', 'compression_level': '5'}");
        checkStatement("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compression = {'enabled': 'false'}");

        assertRefused("compressor org.apache.cassandra.io.compress.AdaptiveCompressor",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compression = {'class': 'AdaptiveCompressor'}");
    }

    @Test
    public void testStorageAttachedIndex()
    {
        createTable("CREATE TABLE %s (k int, ck text, t text, t2 text, i int, b blob, fl frozen<list<blob>>, v vector<float, 2>, PRIMARY KEY (k, ck))");
        createIndex("CREATE INDEX ON %s (t) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false', 'normalize': 'true'}");
        checkStatement("CREATE INDEX ON %s (i) USING 'StorageAttachedIndex'");
        checkStatement("CREATE INDEX ON %s (FULL(fl)) USING 'sai'");
        checkStatement("CREATE INDEX ON %s (v) USING 'sai' WITH OPTIONS = {'similarity_function': 'dot_product', 'optimize_for': 'recall'}");

        String table = KEYSPACE + '.' + currentTable();
        assertRefused("index on blob values of column b", "CREATE INDEX b_blob ON " + table + " (b) USING 'sai'");
        assertRefused("option 'index_analyzer'",
                      "CREATE INDEX t2_analyzed ON " + table + " (t2) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        assertRefused("analysis options on column ck",
                      "CREATE INDEX ck_analyzed ON " + table + " (ck) USING 'sai' WITH OPTIONS = {'ascii': 'true'}");
        assertRefused("more than one storage-attached index on column t", "CREATE INDEX t_unanalyzed ON " + table + " (t) USING 'sai'");

        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>)");
        table = KEYSPACE + '.' + currentTable();
        assertRefused("option 'maximum_node_connections' needs cassandra.sai.vector.allow_custom_parameters",
                      "CREATE INDEX v_index ON " + table + " (v) USING 'sai' WITH OPTIONS = {'maximum_node_connections': '32'}");

        createTable("CREATE TABLE %s (k int, v vector<float, 2>, PRIMARY KEY (k, v)) WITH CLUSTERING ORDER BY (v DESC)");
        assertRefused("vector index on descending clustering column v",
                      "CREATE INDEX v_descending ON " + KEYSPACE + '.' + currentTable() + " (v) USING 'sai'");

        String longColumn = "c".repeat(49);
        createTable("CREATE TABLE %s (k int PRIMARY KEY, " + longColumn + " int)");
        assertRefused("target column name '" + longColumn + "' isn't a word of at most 48 characters",
                      "CREATE INDEX long_target ON " + KEYSPACE + '.' + currentTable() + " (" + longColumn + ") USING 'sai'");
    }

    @Test
    public void testKeyspacesAndTypes()
    {
        checkStatement("CREATE KEYSPACE test_apache WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}");

        assertRefused("replication strategy org.apache.cassandra.locator.EverywhereStrategy",
                      "CREATE KEYSPACE everywhere WITH replication = {'class': 'EverywhereStrategy'}");
        assertRefused("name longer than 48 characters",
                      "CREATE KEYSPACE " + "k".repeat(49) + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        assertRefused("type 'org.apache.cassandra.db.marshal.DateRangeType'",
                      "CREATE TABLE %s (k int PRIMARY KEY, m map<int, frozen<list<'DateRangeType'>>>)");

        assertRefused("type 'org.apache.cassandra.db.marshal.DateRangeType'",
                      "CREATE TABLE %s (k int PRIMARY KEY) WITH DROPPED COLUMN RECORD old 'DateRangeType' USING TIMESTAMP 1680702275400000");

        String type = createType("CREATE TYPE %s (a int, b text)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, u " + type + ", fu frozen<" + type + ">)");
        String table = KEYSPACE + '.' + currentTable();
        checkStatement("ALTER TABLE " + table + " DROP fu");
        assertRefused("cannot drop non-frozen user type column u", "ALTER TABLE " + table + " DROP u");
    }

    @Test
    public void testCollectionTypes()
    {
        String type = createType("CREATE TYPE %s (a int)");
        String holder = "CREATE TYPE " + KEYSPACE + ".holder ";
        checkStatement(holder + "(u " + type + ", l list<frozen<" + type + ">>, m map<int, duration>)");
        assertRefused("non-frozen type inside", holder + "(l list<" + type + ">)");
        assertRefused("non-frozen type inside", holder + "(l list<list<int>>)");
        assertRefused("duration as a set element", holder + "(s set<duration>)");
        assertRefused("duration as a map key", holder + "(m map<duration, int>)");
        assertRefused("duration as a set element", "CREATE TABLE %s (k int PRIMARY KEY, s frozen<set<duration>>)");
        assertRefused("duration as a map key", "CREATE TABLE %s (k int PRIMARY KEY, m frozen<map<duration, int>>)");

        String function = "CREATE FUNCTION " + KEYSPACE + ".f (a %s) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 1;'";
        checkStatement(String.format(function, "map<int, counter>"));
        assertRefused("counter as a map key", String.format(function, "map<counter, int>"));
        assertRefused("counter inside a tuple", String.format(function, "tuple<counter, int>"));
        assertRefused("counter inside a nested collection", String.format(function, "list<frozen<list<counter>>>"));
        try (WithProperties properties = new WithProperties().set(VECTOR_FLOAT_ONLY, false))
        {
            assertRefused("non-frozen type inside", String.format(function, "vector<list<list<int>>, 2>"));
        }
    }

    @Test
    public void testThresholdBounds()
    {
        for (String strategy : List.of("SizeTieredCompactionStrategy", "LeveledCompactionStrategy", "TimeWindowCompactionStrategy"))
        {
            String cql = "CREATE TABLE %s (k int PRIMARY KEY) WITH compaction = {'class': '" + strategy + "', ";
            checkStatement(cql + "'min_threshold': '2', 'max_threshold': '2'}");
            assertRefused("min_threshold", cql + "'min_threshold': '1'}");
            assertRefused("min_threshold", cql + "'min_threshold': '0'}");
            assertRefused("max_threshold", cql + "'max_threshold': '0'}");
            assertRefused("max_threshold", cql + "'min_threshold': '40', 'max_threshold': '10'}");
        }
    }

    @Test
    public void testConfiguredTargetSize()
    {
        try (WithProperties properties = new WithProperties().set(UCS_TARGET_SSTABLE_SIZE, "4GiB"))
        {
            String cql = "CREATE TABLE %s (k int PRIMARY KEY) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'min_sstable_size': ";
            checkStatement(cql + "'2GiB'}");
            assertRefused("min_sstable_size", cql + "'3GiB'}");
            checkStatement(cql + "'4GiB', 'target_sstable_size': '8GiB'}");
        }
        try (WithProperties properties = new WithProperties().set(UCS_TARGET_SSTABLE_SIZE, "512MiB"))
        {
            assertRefused("min_sstable_size",
                          "CREATE TABLE %s (k int PRIMARY KEY) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'min_sstable_size': '400MiB'}");
        }
    }

    @Test
    public void testMemtable()
    {
        checkStatement("CREATE TABLE %s (k int PRIMARY KEY) WITH memtable = 'skiplist_remapped'");
        checkStatement("CREATE TABLE %s (k int PRIMARY KEY) WITH memtable = 'trie_stage1'");
        TableMetadata table = table().unbuild().memtable(MemtableParams.forTesting(MemtableParams.DEFAULT.factory(), "missing")).build();
        assertThatThrownBy(() -> check(table)).hasMessageContaining("memtable configuration 'missing'");
    }

    @Test
    public void testFunctionsAndAggregates() throws Throwable
    {
        String function = createFunction(KEYSPACE, "int, int", "CREATE FUNCTION %s (a int, b int) CALLED ON NULL INPUT RETURNS int " +
                                                               "LANGUAGE java AS 'return a == null || b == null ? null : a + b;'");
        checkStatement("CREATE AGGREGATE " + KEYSPACE + ".total (int) SFUNC " + shortFunctionName(function) + " STYPE int INITCOND 0");

        assertRefused("DETERMINISTIC or MONOTONIC",
                      "CREATE FUNCTION " + KEYSPACE + ".deterministic_plus (a int, b int) CALLED ON NULL INPUT RETURNS int " +
                      "DETERMINISTIC LANGUAGE java AS 'return a == null || b == null ? null : a + b;'");
        assertRefused("DETERMINISTIC",
                      "CREATE AGGREGATE " + KEYSPACE + ".deterministic_total (int) SFUNC " + shortFunctionName(function) +
                      " STYPE int DETERMINISTIC");
    }

    @Test
    public void testChangedTableCheckedWhole()
    {
        TableMetadata table = CreateTableStatement.parse("CREATE TABLE t (k int PRIMARY KEY, v int) " +
                                                         "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'log': 'all'}", KEYSPACE)
                                                  .build();
        KeyspaceMetadata keyspace = KeyspaceMetadata.create(KEYSPACE, KeyspaceParams.simple(1), Tables.of(table));
        KeyspaceMetadata commented = keyspace.withSwapped(keyspace.tables.withSwapped(table.withSwapped(table.params.unbuild().comment("c").build())));

        Keyspaces before = Keyspaces.of(keyspace);
        GossipSchemaGate.checkValues(CASSANDRA_5, Keyspaces.diff(before, before));
        assertThatThrownBy(() -> GossipSchemaGate.checkValues(CASSANDRA_5, Keyspaces.diff(before, Keyspaces.of(commented))))
        .hasMessageContaining("Schema changes incompatible with Apache Cassandra 5.0 are refused until the cluster metadata service is initialized")
        .hasMessageContaining("compaction option 'log' of SizeTieredCompactionStrategy");
    }

    @Test
    public void testTriggers()
    {
        check(table().withSwapped(Triggers.of(TriggerMetadata.create("tr", "org.apache.cassandra.triggers.AuditTrigger"))));
        check(table().withSwapped(Triggers.of(TriggerMetadata.create("tr", "com.example.Trigger"))));
    }

    @Test
    public void testCustomIndex()
    {
        try
        {
            IndexMetadata.loadTrustedIndexImplementations("com.example.CustomIndex");
            check(withIndex("com.example.CustomIndex"));
            assertThatThrownBy(() -> check(withIndex("CustomIndex"))).hasMessageContaining("CustomIndex");
        }
        finally
        {
            IndexMetadata.loadTrustedIndexImplementations(TRUSTED_INDEX_IMPLEMENTATIONS.getString());
        }
    }

    @Test
    public void testViewRestrictions() throws Exception
    {
        TableMetadata base = CreateTableStatement.parse("CREATE TABLE t (k int, c int, v map<int, int>, PRIMARY KEY (k, c))", KEYSPACE).build();
        TableMetadata viewTable = CreateTableStatement.parse("CREATE TABLE mv (c int, k int, v map<int, int>, PRIMARY KEY (c, k))", KEYSPACE)
                                                       .kind(TableMetadata.Kind.VIEW).build();
        KeyspaceMetadata ks = KeyspaceMetadata.create(KEYSPACE, KeyspaceParams.simple(1), Tables.of(base));
        for (String restriction : List.of("c NOT IN (1, 2)", "c BETWEEN 1 AND 2", "v NOT CONTAINS 3", "v NOT CONTAINS KEY 4",
                                          "(c = 1 OR c = 2)", "(c > 0 AND c < 5)", "c != 2", "GEO_DISTANCE(v, [1.0, 2.0]) < 100"))
        {
            WhereClause where = WhereClause.parse("k IS NOT NULL AND c IS NOT NULL AND " + restriction);
            ViewMetadata view = new ViewMetadata(base.id, base.name, true, where, viewTable);
            Keyspaces before = Keyspaces.of(ks);
            Keyspaces after = Keyspaces.of(ks.withSwapped(Views.of(List.of(view))));
            assertThatThrownBy(() -> GossipSchemaGate.checkValues(CASSANDRA_5, Keyspaces.diff(Keyspaces.none(), after)))
            .as(restriction).isInstanceOf(InvalidRequestException.class).hasMessageContaining("WHERE");
            assertThatThrownBy(() -> GossipSchemaGate.checkValues(CASSANDRA_5, Keyspaces.diff(before, after)))
            .as(restriction).isInstanceOf(InvalidRequestException.class).hasMessageContaining("WHERE");
        }
    }

    private static TableMetadata table()
    {
        return CreateTableStatement.parse("CREATE TABLE t (k int PRIMARY KEY, v int)", KEYSPACE).build();
    }

    private static TableMetadata withIndex(String indexClass)
    {
        IndexMetadata index = IndexMetadata.fromSchemaMetadata("i", IndexMetadata.Kind.CUSTOM, Map.of(IndexTarget.CUSTOM_INDEX_OPTION_NAME, indexClass));
        return table().withSwapped(Indexes.of(index));
    }

    private static void check(TableMetadata table)
    {
        KeyspaceMetadata keyspace = KeyspaceMetadata.create(KEYSPACE, KeyspaceParams.simple(1), Tables.of(table));
        GossipSchemaGate.checkValues(CASSANDRA_5, Keyspaces.diff(Keyspaces.none(), Keyspaces.of(keyspace)));
    }

    private void checkStatement(String query)
    {
        String cql = query.startsWith("CREATE TABLE") ? query.replace("%s", KEYSPACE + ".candidate") : query;
        AlterSchemaStatement statement = (AlterSchemaStatement) parseStatement(cql);
        ClusterMetadata before = ClusterMetadata.current();
        GossipSchemaGate.checkValues(CASSANDRA_5, Keyspaces.diff(before.schema.getKeyspaces(), statement.apply(before)));
    }

    private void assertRefused(String reason, String query)
    {
        assertThatThrownBy(() -> checkStatement(query)).as(query)
        .isInstanceOf(InvalidRequestException.class)
        .hasMessageContaining("Apache Cassandra 5.0")
        .hasMessageContaining(reason);
    }
}
