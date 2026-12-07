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

import java.net.UnknownHostException;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import com.google.common.collect.ImmutableMap;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.compaction.DateTieredCompactionStrategy;
import org.apache.cassandra.db.compaction.MemoryOnlyStrategy;
import org.apache.cassandra.db.compaction.TieredCompactionStrategy;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.NoopIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_5_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_8;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_6_9;
import static org.apache.cassandra.utils.StorageCompatibilityMode.NONE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Schema changes in the DSE modes, and in UPGRADING after them beside a node in one of them: accepted when the DSE
 * release loads the result, and accepts it on its own next change, refused otherwise, and accepted in NONE. In DSE_5_1
 * the rows are written with DSE 5.1's columns and values.
 */
public class DseSchemaCompatibilityTest extends CQLTester
{
    // the test configuration's default_compaction is UnifiedCompactionStrategy, which DSE doesn't load
    private static final String STCS = " WITH compaction = {'class': 'SizeTieredCompactionStrategy'}";

    private static InetAddressAndPort member;

    @BeforeClass
    public static void setUpFixtures() throws UnknownHostException
    {
        member = InetAddressAndPort.getByName("127.0.0.2");
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        requireNetwork();
    }

    @After
    public void restore()
    {
        StorageService.instance.getTokenMetadata().removeEndpoint(member);
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.unsafeAnnulEndpoint(member));
        start(NONE);
    }

    @Test
    public void testAccepted() throws Throwable
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ DSE_5_1, DSE_6_8, DSE_6_9 })
        {
            boolean dse6 = mode != DSE_5_1;
            start(mode);
            createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}");
            createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'EverywhereStrategy'}");
            String type = createType("CREATE TYPE %s (a int, b text)");
            schemaChange("ALTER TYPE " + KEYSPACE + '.' + type + " ADD c int");
            String leveled = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'LeveledCompactionStrategy', 'sstable_size_in_mb': '64', 'fanout_size': '8'} " +
                                         "AND compression = {'class': 'DeflateCompressor'} AND speculative_retry = '50ms'");
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_unit': 'DAYS'} " +
                        "AND compression = {'class': 'LZ4Compressor', 'lz4_compressor_type': 'high'} AND default_time_to_live = 60 AND speculative_retry = 'ALWAYS'");
            String table = createTable("CREATE TABLE %s (k int, c int, v text, n int, b boolean, u " + type + ", d 'DateRangeType', p 'PointType', " +
                                       "PRIMARY KEY (k, c))" + STCS + " AND speculative_retry = '99p'" + (dse6 ? " AND additional_write_policy = 'NONE'" : ""));
            String name = KEYSPACE + '.' + table;
            schemaChange("ALTER TABLE " + name + " ADD x int");
            schemaChange("ALTER TABLE " + name + " DROP u");
            schemaChange("ALTER TABLE " + name + " WITH comment = 'dse'");
            createIndex("CREATE INDEX ON %s (n) USING 'legacy_local_table'");
            if (dse6)
            {
                createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
                createIndex("CREATE CUSTOM INDEX ON %s (x) USING 'org.apache.cassandra.index.sai.StorageAttachedIndex'");
            }
            if (dse6)
            {
                // types DSE 5.1 doesn't load
                createType("CREATE TYPE %s (l list<list<int>>, s frozen<set<duration>>)");
                createFunction(KEYSPACE, "map<counter, int>, tuple<counter, int>", "CREATE FUNCTION %s (a map<counter, int>, b tuple<counter, int>) CALLED ON NULL INPUT " +
                                                                               "RETURNS int LANGUAGE java AS 'return 1;'");
            }
            String deterministic = dse6 ? "DETERMINISTIC " : "";
            String function = createFunction(KEYSPACE, "int, int", "CREATE FUNCTION %s (a int, b int) CALLED ON NULL INPUT RETURNS int " +
                                                                   deterministic + "LANGUAGE java AS 'return a == null || b == null ? null : a + b;'");
            createAggregate(KEYSPACE, "int", "CREATE AGGREGATE %s (int) SFUNC " + shortFunctionName(function) + " STYPE int INITCOND 0 " + deterministic);

            String tableRow = "SELECT %s FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?";
            if (dse6)
            {
                // DSE reads NEVER only as NONE
                assertRows(execute(String.format(tableRow, "additional_write_policy"), KEYSPACE, table), row("NONE"));
            }
            else
            {
                // DSE 5.1's values and columns: no thresholds for LCS, 99PERCENTILE, no additional_write_policy or read_repair
                assertRows(execute(String.format(tableRow, "compaction, speculative_retry, additional_write_policy, read_repair"), KEYSPACE, leveled),
                           row(ImmutableMap.of("class", "org.apache.cassandra.db.compaction.LeveledCompactionStrategy", "sstable_size_in_mb", "64", "fanout_size", "8"), "50ms", null, null));
                assertRows(execute(String.format(tableRow, "speculative_retry"), KEYSPACE, table), row("99PERCENTILE"));
                assertRows(execute("SELECT kind FROM system_schema.dropped_columns WHERE keyspace_name = ? AND table_name = ?", KEYSPACE, table), row((Object) null));
                assertRows(execute("SELECT deterministic FROM system_schema.functions WHERE keyspace_name = ? AND function_name = ?", KEYSPACE, shortFunctionName(function)),
                           row((Object) null));
            }
            schemaChange("DROP TABLE " + name);
        }
    }

    @Test
    public void testRefused() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, n int, o boolean, t frozen<tuple<int, int>>, mb map<text, boolean>)" + STCS);
        String name = KEYSPACE + '.' + table;
        Map<String, String> refusedByAll = ImmutableMap.<String, String>builder()
            .put("CREATE TABLE " + KEYSPACE + ".ucs (k int PRIMARY KEY) WITH compaction = {'class': 'UnifiedCompactionStrategy'}",
                 "compaction strategy org.apache.cassandra.db.compaction.UnifiedCompactionStrategy")
            .put("CREATE TABLE " + KEYSPACE + ".zstd (k int PRIMARY KEY)" + STCS + " AND compression = {'class': 'ZstdCompressor'}",
                 "compressor org.apache.cassandra.io.compress.ZstdCompressor")
            .put("CREATE TABLE " + KEYSPACE + ".memtable (k int PRIMARY KEY)" + STCS + " AND memtable = 'skiplist'", ": memtable")
            .put("ALTER TABLE " + name + " WITH allow_auto_snapshot = false", ": allow_auto_snapshot")
            .put("ALTER TABLE " + name + " WITH incremental_backups = false", ": incremental_backups")
            .put("CREATE TABLE " + KEYSPACE + ".compact (k int PRIMARY KEY, v int)" + STCS + " AND COMPACT STORAGE", ": COMPACT STORAGE")
            .put("ALTER TABLE " + name + " ALTER v MASKED WITH DEFAULT", ": mask of column v")
            .build();
        Map<String, String> refusedByDse6 = ImmutableMap.<String, String>builder()
            .put("CREATE TABLE " + KEYSPACE + ".noop (k int PRIMARY KEY)" + STCS + " AND compression = {'class': 'NoopCompressor'}",
                 "compressor org.apache.cassandra.io.compress.NoopCompressor")
            .put("ALTER TABLE " + name + " WITH additional_write_policy = 'MIN(99p,50ms)'", ": additional_write_policy 'MIN(")
            .put("CREATE INDEX sai_alias ON " + name + " (v) USING 'sai'", ": index class 'sai'")
            .put("CREATE CUSTOM INDEX custom ON " + name + " (v) USING 'org.apache.cassandra.index.StubIndex'", ": index class 'org.apache.cassandra.index.StubIndex'")
            .put("CREATE INDEX equals ON " + name + " (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false', 'equals_behaviour_when_analyzed': 'MATCH'}",
                 ": option 'equals_behaviour_when_analyzed'")
            .build();
        Map<String, String> refusedBy68 = ImmutableMap.<String, String>builder()
            .put("CREATE INDEX boolean_index ON " + name + " (o) USING 'StorageAttachedIndex'", "values of column o")
            .put("CREATE INDEX tuple_index ON " + name + " (t) USING 'StorageAttachedIndex'", "values of column t")
            .put("CREATE INDEX entries_index ON " + name + " (entries(mb)) USING 'StorageAttachedIndex'", "values of column mb")
            .put("CREATE INDEX int_analyzed ON " + name + " (n) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'true'}", "analysis options on column n")
            .put("CREATE INDEX segments ON " + name + " (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'enable_segment_compaction': 'true'}",
                 ": option 'enable_segment_compaction'")
            .put("CREATE INDEX analyzed ON " + name + " (v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}", ": option 'index_analyzer'")
            .put("CREATE TABLE " + KEYSPACE + ".vector (k int PRIMARY KEY, e vector<float, 2>)" + STCS, ": type vector<float, 2>")
            .build();
        String vectorTable = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, e vector<float, 2>)" + STCS);
        Map<String, String> refusedBy69 = ImmutableMap.of("CREATE INDEX connections ON " + vectorTable + " (e) USING 'StorageAttachedIndex' WITH OPTIONS = {'maximum_node_connections': '16'}",
                                                          ": option 'maximum_node_connections'",
                                                          "CREATE INDEX hierarchy ON " + vectorTable + " (e) USING 'StorageAttachedIndex' WITH OPTIONS = {'enable_hierarchy': 'true'}",
                                                          ": option 'enable_hierarchy'");
        String longName = "t" + "x".repeat(48);
        String sfunc = shortFunctionName(createFunction(KEYSPACE, "int, int", "CREATE FUNCTION %s (s int, v int) CALLED ON NULL INPUT RETURNS int " +
                                                                             "LANGUAGE java AS 'return s;'"));
        String function = "CREATE FUNCTION " + KEYSPACE + ".counters (a %s) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 1;'";
        Map<String, String> refusedBy51 = ImmutableMap.<String, String>builder()
            .put("CREATE TABLE " + KEYSPACE + ".ratio (k int PRIMARY KEY)" + STCS + " AND compression = {'class': 'LZ4Compressor', 'min_compress_ratio': '1.1'}",
                 "compression option 'min_compress_ratio'")
            .put("CREATE TABLE " + KEYSPACE + ".leveled (k int PRIMARY KEY) WITH compaction = {'class': 'LeveledCompactionStrategy', 'min_threshold': '2'}",
                 "compaction options min_threshold and max_threshold of LeveledCompactionStrategy")
            .put("CREATE TABLE " + KEYSPACE + ".uplevel (k int PRIMARY KEY) WITH compaction = {'class': 'LeveledCompactionStrategy', 'single_sstable_uplevel': 'true'}",
                 "compaction option 'single_sstable_uplevel'")
            .put("CREATE TABLE " + KEYSPACE + '.' + longName + " (k int PRIMARY KEY)" + STCS, "name longer than 48 characters")
            .put("CREATE KEYSPACE k" + "x".repeat(48) + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
                 "name longer than 48 characters")
            .put("ALTER TABLE " + name + " WITH read_repair = 'NONE'", ": read_repair")
            .put("ALTER TABLE " + name + " WITH additional_write_policy = '50ms'", ": additional_write_policy")
            .put("CREATE CUSTOM INDEX sai ON " + name + " (v) USING 'StorageAttachedIndex'", ": index class 'StorageAttachedIndex'")
            .put("CREATE TABLE " + KEYSPACE + ".vector (k int PRIMARY KEY, e vector<float, 2>)" + STCS, ": type vector<float, 2>")
            .put("CREATE FUNCTION " + KEYSPACE + ".f (a int) CALLED ON NULL INPUT RETURNS int DETERMINISTIC LANGUAGE java AS 'return a;'",
                 ": DETERMINISTIC or MONOTONIC")
            .put("CREATE AGGREGATE " + KEYSPACE + ".a (int) SFUNC " + sfunc + " STYPE int DETERMINISTIC", ": DETERMINISTIC")
            .put("CREATE TYPE " + KEYSPACE + ".nested (l list<list<int>>)", ": non-frozen type inside list<list<int>>")
            .put("CREATE TABLE " + KEYSPACE + ".durations (k int PRIMARY KEY, s frozen<set<duration>>)" + STCS, ": duration as a set element")
            .put("ALTER TABLE " + name + " ADD fm frozen<map<duration, int>>", ": duration as a map key")
            .put(String.format(function, "map<counter, int>"), ": counter as a map key")
            .put(String.format(function, "tuple<counter, int>"), ": counter inside a tuple")
            .put(String.format(function, "list<frozen<list<counter>>>"), ": counter inside a nested collection")
            .build();

        start(DSE_5_1);
        assertRefused("storage_compatibility_mode DSE_5_1", "DSE 5.1", refusedByAll);
        assertRefused("storage_compatibility_mode DSE_5_1", "DSE 5.1", refusedBy51);
        start(DSE_6_8);
        assertRefused("storage_compatibility_mode DSE_6_8", "DSE 6.8", refusedByAll);
        assertRefused("storage_compatibility_mode DSE_6_8", "DSE 6.8", refusedByDse6);
        assertRefused("storage_compatibility_mode DSE_6_8", "DSE 6.8", refusedBy68);
        start(DSE_6_9);
        assertRefused("storage_compatibility_mode DSE_6_9", "DSE 6.9", refusedByAll);
        assertRefused("storage_compatibility_mode DSE_6_9", "DSE 6.9", refusedByDse6);
        assertRefused("storage_compatibility_mode DSE_6_9", "DSE 6.9", refusedBy69);
        schemaChange("CREATE INDEX boolean_index ON " + name + " (o) USING 'StorageAttachedIndex'");
        schemaChange("CREATE INDEX tuple_index ON " + name + " (t) USING 'StorageAttachedIndex'");
        schemaChange("CREATE INDEX entries_index ON " + name + " (entries(mb)) USING 'StorageAttachedIndex'");
        schemaChange("CREATE INDEX int_analyzed ON " + name + " (n) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'true'}");

        // a transient replication factor, with transient replication enabled
        KeyspaceMetadata transientKeyspace = KeyspaceMetadata.create("dse_transient", KeyspaceParams.nts("datacenter1", "3/1"));
        assertThat(SchemaCompatibility.incompatibilities(SchemaCompatibility.Target.DSE_6_9, Keyspaces.none(), Keyspaces.of(transientKeyspace)))
        .containsExactly("keyspace dse_transient: transient replication");

        start(NONE);
        schemaChange(refusedBy69.keySet().iterator().next());
        schemaChange("CREATE TABLE " + KEYSPACE + ".ucs (k int PRIMARY KEY) WITH compaction = {'class': 'UnifiedCompactionStrategy'}");
        schemaChange("CREATE TABLE " + KEYSPACE + '.' + longName + " (k int PRIMARY KEY)" + STCS);
        schemaChange("ALTER TABLE " + name + " WITH speculative_retry = 'NEVER' AND allow_auto_snapshot = false");
    }

    @Test
    public void testDse51TableSettings()
    {
        // as DSE 5.1 stores them, and LCS's thresholds at their defaults, which this release gives every LCS table
        for (TableMetadata.Builder table : Arrays.asList(table().compaction(CompactionParams.create(DateTieredCompactionStrategy.class, ImmutableMap.of("max_window_size_seconds", "3600"))),
                                                         tiered("TimeWindowStorageStrategy", "compaction_window_unit", "HOURS"),
                                                         tiered("DateTieredStorageStrategy", "base_time_seconds", "60"),
                                                         table().compaction(CompactionParams.lcs(ImmutableMap.of())),
                                                         table().indexes(Indexes.of(customIndex("sasi", ImmutableMap.of("class_name", NoopIndex.DSE_SASI_INDEX, "target", "v")),
                                                                                    customIndex("search", ImmutableMap.of("class_name", "com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex", "target", "v")))),
                                                         table().flags(EnumSet.noneOf(TableMetadata.Flag.class))))
            assertDse51Incompatibilities(table);
        assertDse51Incompatibilities(table().compaction(CompactionParams.twcs(ImmutableMap.of("split_during_flush", "true"))),
                                     "table dse_settings.t: compaction option 'split_during_flush' of TimeWindowCompactionStrategy");
        assertDse51Incompatibilities(tiered("TimeWindowStorageStrategy", "split_during_flush", "true"),
                                     "table dse_settings.t: compaction option 'split_during_flush' of TieredCompactionStrategy");
    }

    @Test
    public void testUpgradingBesideNodeInDseMode() throws Throwable
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ DSE_6_9, DSE_5_1 })
        {
            String ucs = "CREATE TABLE " + KEYSPACE + ".ucs_" + mode.name().toLowerCase() + " (k int PRIMARY KEY) WITH compaction = {'class': 'UnifiedCompactionStrategy'}";
            start(mode);
            addMember("mode=" + mode + ";compat=" + mode);
            start(UPGRADING);
            assertRefused("storage_compatibility_mode UPGRADING after " + mode, mode == DSE_5_1 ? "DSE 5.1" : "DSE 6.9", ImmutableMap.of(ucs, "UnifiedCompactionStrategy"));

            Gossiper.instance.injectApplicationState(member, ApacheUpgradePath.GOSSIP_STATE,
                                                     StorageService.instance.valueFactory.compatibilityModes("mode=UPGRADING;compat=" + mode));
            start(UPGRADING);
            schemaChange(ucs);
        }
    }

    @Test
    public void testMemberOfUnknownVersion() throws Throwable
    {
        start(DSE_6_8);
        addMember("mode=DSE_6_8;compat=DSE_6_8");
        String change = "CREATE TABLE " + KEYSPACE + ".created (k int PRIMARY KEY)" + STCS;
        String refusal = "Refused in storage_compatibility_mode DSE_6_8 while the members [" + member + "] are down or of unknown version";
        assertThatThrownBy(() -> executeNet(change)).hasMessageContaining(refusal);
        // or of a known version and down
        MessagingService.instance().versions.set(member, MessagingService.VERSION_3014);
        Gossiper.instance.getEndpointStateForEndpoint(member).markDead();
        assertThatThrownBy(() -> executeNet(change)).hasMessageContaining(refusal);
        MessagingService.instance().versions.reset(member);
        // a change the node makes itself
        schemaChange(change);
    }

    @Test
    public void testDseTableSettings()
    {
        // as DSE stores them
        assertDseIncompatibilities(table().compaction(CompactionParams.create(DateTieredCompactionStrategy.class, ImmutableMap.of("max_window_size_seconds", "3600"))));
        assertDseIncompatibilities(table().compaction(CompactionParams.create(MemoryOnlyStrategy.class, ImmutableMap.of("mos_min_threshold", "4"))));
        assertDseIncompatibilities(tiered("TimeWindowStorageStrategy", "compaction_window_unit", "HOURS"));
        assertDseIncompatibilities(tiered("DateTieredStorageStrategy", "base_time_seconds", "60"));
        assertDseIncompatibilities(table().compaction(CompactionParams.twcs(ImmutableMap.of("split_during_flush", "true"))));
        assertDseIncompatibilities(table().indexes(Indexes.of(customIndex("sasi", ImmutableMap.of("class_name", NoopIndex.DSE_SASI_INDEX, "target", "v")),
                                                              customIndex("config", ImmutableMap.of("class_name", NoopIndex.DSE_CONFIG_ONLY_INDEX)),
                                                              customIndex("search", ImmutableMap.of("class_name", "com.datastax.bdp.search.solr.Cql3SolrSecondaryIndex", "target", "v")))));
        // options of this release that DSE doesn't have
        assertDseIncompatibilities(table().compaction(CompactionParams.create(DateTieredCompactionStrategy.class, ImmutableMap.of("log", "all"))),
                                   "table dse_settings.t: compaction option 'log' of DateTieredCompactionStrategy");
        assertDseIncompatibilities(table().compaction(CompactionParams.create(MemoryOnlyStrategy.class, ImmutableMap.of("log", "all"))),
                                   "table dse_settings.t: compaction option 'log' of MemoryOnlyStrategy");
        assertDseIncompatibilities(tiered("TimeWindowStorageStrategy", "enabled", "true"),
                                   "table dse_settings.t: compaction option 'enabled' of TieredCompactionStrategy");
        assertDseIncompatibilities(tiered("DateTieredStorageStrategy", "bucket_low", "0.5"),
                                   "table dse_settings.t: compaction option 'bucket_low' of TieredCompactionStrategy");
    }

    /**
     * Asserts that each statement is refused, naming what {@code release} doesn't support.
     */
    private static void assertRefused(String mode, String release, Map<String, String> statements)
    {
        statements.forEach((statement, refused) -> assertThatThrownBy(() -> schemaChange(statement)).as(statement)
                                                                                                    .hasMessageStartingWith("Refused in " + mode + ", as " + release + " doesn't support: ")
                                                                                                    .hasMessageContaining(refused));
    }

    /**
     * Asserts that both DSE releases find {@code incompatibilities} in an ALTER TABLE of the table {@code table} builds.
     */
    private static void assertDseIncompatibilities(TableMetadata.Builder table, String... incompatibilities)
    {
        TableMetadata before = table.build();
        Keyspaces altered = keyspace(before.unbuild().comment("altered").build());
        for (SchemaCompatibility.Target target : new SchemaCompatibility.Target[]{ SchemaCompatibility.Target.DSE_6_8, SchemaCompatibility.Target.DSE_6_9 })
            assertThat(SchemaCompatibility.incompatibilities(target, keyspace(before), altered)).as(target.toString()).containsExactly(incompatibilities);
    }

    /**
     * Asserts that DSE 5.1 finds {@code incompatibilities} in an ALTER TABLE of the table {@code table} builds.
     */
    private static void assertDse51Incompatibilities(TableMetadata.Builder table, String... incompatibilities)
    {
        TableMetadata before = table.build();
        Keyspaces altered = keyspace(before.unbuild().comment("altered").build());
        assertThat(SchemaCompatibility.incompatibilities(SchemaCompatibility.Target.DSE_5_1, keyspace(before), altered)).containsExactly(incompatibilities);
    }

    private static Keyspaces keyspace(TableMetadata table)
    {
        return Keyspaces.of(KeyspaceMetadata.create("dse_settings", KeyspaceParams.simple(1), Tables.of(table)));
    }

    private static IndexMetadata customIndex(String name, Map<String, String> options)
    {
        return IndexMetadata.fromSchemaMetadata(name, IndexMetadata.Kind.CUSTOM, options);
    }

    private static TableMetadata.Builder tiered(String tieringStrategy, String option, String value)
    {
        return table().compaction(CompactionParams.create(TieredCompactionStrategy.class, ImmutableMap.of("tiering_strategy", tieringStrategy,
                                                                                                          "config", "strategy1",
                                                                                                          "max_tier_ages", "3600",
                                                                                                          option, value)));
    }

    private static TableMetadata.Builder table()
    {
        return TableMetadata.builder("dse_settings", "t")
                            .addPartitionKeyColumn("k", Int32Type.instance)
                            .addRegularColumn("v", UTF8Type.instance)
                            .compaction(CompactionParams.stcs(ImmutableMap.of()));
    }

    /**
     * Adds a ring member advertising {@code modes}, of which this node has no connection, so no messaging version.
     */
    private static void addMember(String modes)
    {
        UUID hostId = UUID.randomUUID();
        Gossiper.instance.initializeNodeUnsafe(member, hostId, 1);
        Gossiper.instance.injectApplicationState(member, ApacheUpgradePath.GOSSIP_STATE, StorageService.instance.valueFactory.compatibilityModes(modes));
        StorageService.instance.getTokenMetadata().updateHostId(hostId, member);
        // with a token, so that gossip doesn't evict it as a fat client
        StorageService.instance.getTokenMetadata().updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(), member);
    }

    private static void start(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ApacheUpgradePath.instance.initialize();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
    }
}
