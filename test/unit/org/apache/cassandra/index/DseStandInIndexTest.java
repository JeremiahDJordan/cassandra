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

package org.apache.cassandra.index;

import java.util.HashMap;
import java.util.Map;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.schema.CreateIndexStatement;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The SASI, ConfigOnlyIndex and DSE Search indexes DSE created load as indexes that maintain nothing, a query that needs
 * one is refused, and CREATE INDEX refuses the SASI and ConfigOnlyIndex ones. SASIIndex, which has the name of Apache
 * Cassandra's SASI index, is found only with dse_table_features_enabled.
 */
public class DseStandInIndexTest extends CQLTester
{
    private static final String SASI = "org.apache.cassandra.index.sasi.SASIIndex";

    private StorageCompatibilityMode mode;

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restore()
    {
        start(mode);
        DatabaseDescriptor.setDseTableFeaturesEnabled(false);
    }

    @Test
    public void testSasi() throws Throwable
    {
        start(StorageCompatibilityMode.DSE_6_9);
        DatabaseDescriptor.setDseTableFeaturesEnabled(true);
        indexFromDse(SASI);
        assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName("dse_index")).isInstanceOf(NoopIndex.class);
        assertStandIn("SASI index " + KEYSPACE + ".dse_index isn't supported by this release");
        execute("DROP INDEX " + KEYSPACE + ".dse_index");

        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s (v) USING '" + SASI + "'"))
        .hasStackTraceContaining(SASI + " is only for the indexes DSE 6.8 and 6.9 created with it");
    }

    @Test
    public void testSasiWithDseTableFeatures()
    {
        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE })
        {
            start(mode);
            DatabaseDescriptor.setDseTableFeaturesEnabled(false);
            assertThatThrownBy(() -> SecondaryIndexManager.loadIndexClass(SASI)).isInstanceOf(ConfigurationException.class)
                                                                               .hasMessageContaining("only nodes with dse_table_features_enabled load")
                                                                               .hasCauseInstanceOf(ClassNotFoundException.class);
            DatabaseDescriptor.setDseTableFeaturesEnabled(true);
            assertThat(SecondaryIndexManager.loadIndexClass(SASI)).isEqualTo(NoopIndex.class);
        }
    }

    @Test
    public void testConfigOnlyIndex() throws Throwable
    {
        indexFromDse("com.datastax.bdp.util.ConfigOnlyIndex");
        assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName("dse_index")).isInstanceOf(NoopIndex.class);
        assertStandIn("Index " + KEYSPACE + ".dse_index is DSE's ConfigOnlyIndex, which supports no query");

        // DSE keeps a ConfigOnlyIndex with no target, or whose target column was dropped
        for (Map<String, String> options : ImmutableList.of(ImmutableMap.of("class_name", "com.datastax.bdp.util.ConfigOnlyIndex"),
                                                            ImmutableMap.of("class_name", "com.datastax.bdp.util.ConfigOnlyIndex", "target", "dropped")))
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
            execute("INSERT INTO system_schema.indexes (keyspace_name, table_name, index_name, kind, options) VALUES (?, ?, 'dse_index', 'CUSTOM', ?)",
                    KEYSPACE, currentTable(), options);
            Schema.instance.reloadSchemaAndAnnounceVersion();
            assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName("dse_index")).isInstanceOf(NoopIndex.class);
            execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
            assertRows(execute("SELECT k FROM %s WHERE v = 'one' ALLOW FILTERING"), row(1));
        }

        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'com.datastax.bdp.util.ConfigOnlyIndex'"))
        .hasStackTraceContaining("com.datastax.bdp.util.ConfigOnlyIndex is only for the indexes DSE 6.8 and 6.9 created with it");
    }

    @Test
    public void testSearch() throws Throwable
    {
        for (String className : CreateIndexStatement.DSE_INDEXES)
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v text, solr_query text)");
            execute("INSERT INTO system_schema.indexes (keyspace_name, table_name, index_name, kind, options) VALUES (?, ?, 'dse_index', 'CUSTOM', ?)",
                    KEYSPACE, currentTable(), ImmutableMap.of("class_name", className, "target", "solr_query"));
            Schema.instance.reloadSchemaAndAnnounceVersion();
            assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName("dse_index")).isInstanceOf(NoopIndex.class);

            execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
            assertRows(execute("SELECT k, v FROM %s"), row(1, "one"));
            String message = "DSE Search index " + KEYSPACE + ".dse_index isn't supported by this release";
            assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE solr_query = 'v:one'")).hasMessageContaining(message);
            assertEmpty(execute("SELECT k FROM %s WHERE solr_query = 'v:one' ALLOW FILTERING"));
            execute("DROP INDEX " + KEYSPACE + ".dse_index");
            assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName("dse_index")).isNull();
        }
    }

    private void indexFromDse(String className) throws Throwable
    {
        // the test configuration's default_compaction is UnifiedCompactionStrategy, which DSE doesn't load
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        execute("INSERT INTO system_schema.indexes (keyspace_name, table_name, index_name, kind, options) VALUES (?, ?, 'dse_index', 'CUSTOM', ?)",
                KEYSPACE, currentTable(), ImmutableMap.of("class_name", className, "target", "v"));
        Schema.instance.reloadSchemaAndAnnounceVersion();
    }

    private void assertStandIn(String message) throws Throwable
    {
        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        flush();
        execute("INSERT INTO %s (k, v) VALUES (2, 'two')");
        assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v = 'one'")).hasMessageContaining(message);
        assertRows(execute("SELECT k FROM %s WHERE v = 'one' ALLOW FILTERING"), row(1));
    }

    private static void start(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ApacheUpgradePath.instance.initialize();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
    }
}
