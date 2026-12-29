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

import java.util.Collection;
import java.util.Map;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Schema changes refused while the Apache upgrade path is active, because Apache Cassandra 4.0 doesn't read or
 * accept the result, and the ones it accepts.
 */
public class SchemaCompatibilityTest extends CQLTester
{
    @BeforeClass
    public static void setUpApacheUpgradePath()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.CASSANDRA_4);
    }

    @AfterClass
    public static void tearDownApacheUpgradePath()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @Test
    public void testKeyspaces()
    {
        createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}");

        assertRefused("replication strategy org.apache.cassandra.locator.EverywhereStrategy",
                      "CREATE KEYSPACE everywhere WITH replication = {'class': 'EverywhereStrategy'}");
        assertRefused("name longer than 48 characters",
                      "CREATE KEYSPACE " + "k".repeat(49) + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
    }

    @Test
    public void testCompaction()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'min_threshold': '6', 'bucket_high': '2'}");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'LeveledCompactionStrategy', 'sstable_size_in_mb': '80', 'bucket_low': '0.4'}");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '2', 'bucket_high': '2'}");

        assertRefused("compaction strategy org.apache.cassandra.db.compaction.UnifiedCompactionStrategy",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'UnifiedCompactionStrategy'}");
        assertRefused("compaction option 'log' of SizeTieredCompactionStrategy",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'log': 'all'}");

        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertRefused("compaction option 'log' of TimeWindowCompactionStrategy",
                      "ALTER TABLE " + KEYSPACE + '.' + table + " WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'log': 'all'}");
    }

    @Test
    public void testCompression()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compression = {'class': 'LZ4Compressor', 'chunk_length_in_kb': '32', 'lz4_compressor_type': 'high'}");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compression = {'class': 'ZstdCompressor', 'compression_level': '5'}");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compression = {'enabled': 'false'}");

        assertRefused("compressor org.apache.cassandra.io.compress.AdaptiveCompressor",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compression = {'class': 'AdaptiveCompressor'}");
    }

    @Test
    public void testMemtable()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = {}");

        assertRefused("memtable {class=SkipListMemtable}",
                      "CREATE TABLE %s (k int PRIMARY KEY, v int) WITH memtable = {'class': 'SkipListMemtable'}");
    }

    @Test
    public void testTypes()
    {
        assertRefused("type vector<float, 2>", "CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>)");
        assertRefused("type 'org.apache.cassandra.db.marshal.PointType'",
                      "CREATE TABLE %s (k int PRIMARY KEY, m map<int, frozen<list<'PointType'>>>)");
        assertRefused("type 'org.apache.cassandra.db.marshal.DateRangeType'",
                      "CREATE TABLE %s (k int PRIMARY KEY) WITH DROPPED COLUMN RECORD old 'DateRangeType' USING TIMESTAMP 1680702275400000");
        assertInvalidMessage("type 'org.apache.cassandra.db.marshal.LineStringType'",
                             "CREATE TYPE " + KEYSPACE + ".refused (a int, b 'LineStringType')");
        assertInvalidMessage("type vector<float, 2>",
                             "CREATE FUNCTION " + KEYSPACE + ".refused (a int) CALLED ON NULL INPUT RETURNS vector<float, 2> " +
                             "LANGUAGE java AS 'return null;'");

        String type = createType("CREATE TYPE %s (a int, b text)");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, u " + type + ", fu frozen<" + type + ">)");
        String table = KEYSPACE + '.' + currentTable();
        execute("ALTER TABLE " + table + " DROP fu");
        assertRefused("dropped non-frozen column u of a user type", "ALTER TABLE " + table + " DROP u");
    }

    @Test
    public void testIndexes()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, w int)");
        createIndex("CREATE INDEX ON %s (v)");

        String table = KEYSPACE + '.' + currentTable();
        assertRefused("index org.apache.cassandra.index.sai.StorageAttachedIndex", "CREATE CUSTOM INDEX w_sai ON " + table + " (w) USING 'StorageAttachedIndex'");
        assertRefused("index org.apache.cassandra.index.sasi.SASIIndex",
                      "CREATE CUSTOM INDEX w_sasi ON " + table + " (w) USING 'org.apache.cassandra.index.sasi.SASIIndex'");
    }

    @Test
    public void testChangedTableCheckedWhole()
    {
        TableMetadata table = CreateTableStatement.parse("CREATE TABLE t (k int PRIMARY KEY, v int) " +
                                                         "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'log': 'all'}", KEYSPACE)
                                                  .build();
        KeyspaceMetadata keyspace = KeyspaceMetadata.create(KEYSPACE, KeyspaceParams.simple(1), Tables.of(table));
        KeyspaceMetadata commented = keyspace.withSwapped(keyspace.tables.withSwapped(table.withSwapped(table.params.unbuild().comment("c").build())));

        assertThat(SchemaCompatibility.incompatibilities(Keyspaces.of(keyspace), Keyspaces.of(keyspace))).isEmpty();
        assertThat(SchemaCompatibility.incompatibilities(Keyspaces.of(keyspace), Keyspaces.of(commented)))
        .containsExactly("table " + KEYSPACE + ".t: compaction option 'log' of SizeTieredCompactionStrategy");
    }

    @Test
    public void testTriggerClasses()
    {
        TableMetadata table = CreateTableStatement.parse("CREATE TABLE t (k int PRIMARY KEY, v int)", KEYSPACE).build();
        KeyspaceMetadata keyspace = KeyspaceMetadata.create(KEYSPACE, KeyspaceParams.simple(1), Tables.of(table));

        assertThat(SchemaCompatibility.incompatibilities(Keyspaces.none(), Keyspaces.of(withTrigger(keyspace, table, "com.example.Trigger")))).isEmpty();
        assertThat(SchemaCompatibility.incompatibilities(Keyspaces.none(), Keyspaces.of(withTrigger(keyspace, table, "org.apache.cassandra.triggers.Trigger"))))
        .containsExactly("table " + KEYSPACE + ".t: trigger org.apache.cassandra.triggers.Trigger");
    }

    @Test
    public void testReceivedSchemaNotChecked()
    {
        TableMetadata table = CreateTableStatement.parse("CREATE TABLE received (k int PRIMARY KEY, v int) " +
                                                         "WITH compaction = {'class': 'UnifiedCompactionStrategy'}", KEYSPACE)
                                                  .build();
        KeyspaceMetadata before = Schema.instance.getKeyspaceMetadata(KEYSPACE);
        KeyspaceMetadata after = before.withSwapped(before.tables.with(table));
        long timestamp = FBUtilities.timestampMicros();
        Collection<Mutation> mutations = SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.of(before), Keyspaces.of(after)), timestamp, timestamp);

        ((DefaultSchemaUpdateHandler) Schema.instance.updateHandler).applyMutations(mutations);
        assertThat(Schema.instance.getTableMetadata(KEYSPACE, "received")).isNotNull();
    }

    @Test
    public void testCompressionOverride()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThatThrownBy(() -> cfs.setCompressionParameters(Map.of("class", "AdaptiveCompressor")))
        .hasMessageContaining("Compression Apache Cassandra 4.0 can't read isn't allowed while Apache Cassandra 4.0 nodes may be in the cluster")
        .hasMessageContaining("compressor org.apache.cassandra.io.compress.AdaptiveCompressor");
        cfs.setCompressionParameters(Map.of("class", "ZstdCompressor"));
    }

    private static KeyspaceMetadata withTrigger(KeyspaceMetadata keyspace, TableMetadata table, String triggerClass)
    {
        return keyspace.withSwapped(keyspace.tables.withSwapped(table.withSwapped(Triggers.of(TriggerMetadata.create("tr", triggerClass)))));
    }

    /**
     * Checks that {@code query}, in which a table to create is {@code %s}, is refused for {@code incompatibility}.
     */
    private void assertRefused(String incompatibility, String query)
    {
        String formatted = query.replace("%s", KEYSPACE + ".refused");
        assertInvalidMessage("as Apache Cassandra 4.0 doesn't support: ", formatted);
        assertInvalidMessage(incompatibility, formatted);
    }
}
