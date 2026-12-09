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

package org.apache.cassandra.config;

import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;

import com.google.common.collect.ImmutableMap;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import org.apache.cassandra.auth.AllowAllCIDRAuthorizer;
import org.apache.cassandra.auth.AllowAllNetworkAuthorizer;
import org.apache.cassandra.auth.CassandraCIDRAuthorizer;
import org.apache.cassandra.auth.CassandraNetworkAuthorizer;
import org.apache.cassandra.auth.IAuthenticator;
import org.apache.cassandra.auth.MutualTlsAuthenticator;
import org.apache.cassandra.auth.MutualTlsWithPasswordFallbackAuthenticator;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.NoopIndex;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.AUTOREPAIR_ENABLE;
import static org.apache.cassandra.config.CassandraRelevantProperties.INDEX_UNKNOWN_IGNORE;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node on the DSE upgrade path doesn't start with a materialized view, a network or CIDR authorizer, a mutual TLS
 * authenticator, or ignoring index classes it doesn't have, and a node in a DSE mode doesn't load keyspaces or tables
 * whose replication, compaction or compression this release doesn't have.
 */
public class DseModeStartChecksTest extends CQLTester
{
    private StorageCompatibilityMode mode;

    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
        // building and dropping a view record it there
        StorageService.instance.setUpDistributedSystemKeyspaces();
    }

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restore()
    {
        start(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.setNetworkAuthorizer(new AllowAllNetworkAuthorizer());
        DatabaseDescriptor.setCIDRAuthorizer(new AllowAllCIDRAuthorizer());
    }

    @Test
    public void testView()
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        String view = createViewAsync("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE v IS NOT NULL AND pk IS NOT NULL AND ck IS NOT NULL PRIMARY KEY (v, pk, ck)");
        assertStartRefused("materialized view " + KEYSPACE + '.' + view);
    }

    @Test
    public void testAuthorizers()
    {
        DatabaseDescriptor.setNetworkAuthorizer(new CassandraNetworkAuthorizer());
        assertStartRefused("network_authorizer " + CassandraNetworkAuthorizer.class.getName());
        DatabaseDescriptor.setNetworkAuthorizer(new AllowAllNetworkAuthorizer());

        DatabaseDescriptor.setCIDRAuthorizer(new CassandraCIDRAuthorizer(null));
        assertStartRefused("cidr_authorizer " + CassandraCIDRAuthorizer.class.getName());
        DatabaseDescriptor.setCIDRAuthorizer(new AllowAllCIDRAuthorizer());

        IAuthenticator authenticator = DatabaseDescriptor.getAuthenticator();
        try
        {
            DatabaseDescriptor.setAuthenticator(Mockito.mock(MutualTlsAuthenticator.class));
            assertStartRefused("authenticator " + MutualTlsAuthenticator.class.getName());
            DatabaseDescriptor.setAuthenticator(Mockito.mock(MutualTlsWithPasswordFallbackAuthenticator.class));
            assertStartRefused("authenticator " + MutualTlsWithPasswordFallbackAuthenticator.class.getName());
        }
        finally
        {
            DatabaseDescriptor.setAuthenticator(authenticator);
        }
    }

    @Test
    public void testUnknownIndexClasses()
    {
        try (WithProperties properties = new WithProperties().set(INDEX_UNKNOWN_IGNORE, true))
        {
            assertStartRefused("-Dcassandra.index.unknown_custom_class.ignore=true");
        }
    }

    @Test
    public void testAutoRepair()
    {
        try (WithProperties properties = new WithProperties().set(AUTOREPAIR_ENABLE, true))
        {
            DatabaseDescriptor.getAutoRepairConfig().setAutoRepairSchedulingEnabled(true);
            assertStartRefused("auto_repair.enabled: true");
        }
        finally
        {
            DatabaseDescriptor.getAutoRepairConfig().setAutoRepairSchedulingEnabled(false);
        }
    }

    @Test
    public void testTableOptions()
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        // as DSE leaves them in the schema
        assertLoadRefused(table, ImmutableMap.of("class", "org.apache.cassandra.db.compaction.NoopCompactionStrategy"), null,
                          "Unable to find compaction strategy class 'org.apache.cassandra.db.compaction.NoopCompactionStrategy'");
        assertLoadRefused(table, ImmutableMap.of("class", "org.apache.cassandra.db.compaction.DateTieredCompactionStrategy", "max_window_size_seconds", "0"), null,
                          "max_window_size_seconds 0 can't be a TimeWindowCompactionStrategy window");
        assertLoadRefused(table, null, ImmutableMap.of("class", "org.apache.cassandra.io.compress.EncryptingLZ4Compressor", "chunk_length_in_kb", "64"),
                          "Could not create Compression for type org.apache.cassandra.io.compress.EncryptingLZ4Compressor");
        assertLoadRefused(table, null, ImmutableMap.of("class", "org.apache.cassandra.io.compress.Encryptor", "chunk_length_in_kb", "64"),
                          "DSE's transparent data encryption (org.apache.cassandra.io.compress.Encryptor)");
        assertLoadRefused(table, ImmutableMap.of("class", "org.apache.cassandra.db.compaction.UnifiedCompactionStrategy", "adaptive_gain", "0.15"), null,
                          "adaptive_gain");
        assertLoadRefused(table, ImmutableMap.of("class", "org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy", "split_during_flush", "true"), null,
                          null);
    }

    @Test
    public void testViewEncryptor()
    {
        createTable("CREATE TABLE %s (k int, c int, PRIMARY KEY (k, c))");
        String view = createViewAsync("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)");
        String query = "SELECT compression FROM system_schema.views WHERE keyspace_name = ? AND view_name = ?";
        Map<String, String> stored = QueryProcessor.executeInternal(query, KEYSPACE, view).one().getFrozenTextMap("compression");
        String update = "UPDATE system_schema.views SET compression = ? WHERE keyspace_name = ? AND view_name = ?";
        QueryProcessor.executeInternal(update, ImmutableMap.of("class", "Encryptor", "chunk_length_in_kb", "64"), KEYSPACE, view);
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            assertThatThrownBy(SchemaKeyspace::fetchNonSystemKeyspaces).isInstanceOf(ConfigurationException.class)
                                                                       .hasMessage(KEYSPACE + '.' + view + ": DSE's transparent data encryption (Encryptor). " +
                                                                                   "ALTER it on DSE before the upgrade");
        }
        finally
        {
            QueryProcessor.executeInternal(update, stored, KEYSPACE, view);
        }
    }

    @Test
    public void testReplication()
    {
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        QueryProcessor.executeInternal("UPDATE system_schema.keyspaces SET replication = ? WHERE keyspace_name = ?",
                                       ImmutableMap.of("class", "org.apache.cassandra.locator.OldNetworkTopologyStrategy", "replication_factor", "1"), keyspace);
        try
        {
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
            assertThatThrownBy(SchemaKeyspace::fetchNonSystemKeyspaces).isInstanceOf(ConfigurationException.class)
                                                                       .hasMessageStartingWith("keyspace " + keyspace + ": The support for the OldNetworkTopologyStrategy has been removed")
                                                                       .hasMessageEndingWith(". ALTER it on DSE before the upgrade");
        }
        finally
        {
            QueryProcessor.executeInternal("UPDATE system_schema.keyspaces SET replication = ? WHERE keyspace_name = ?",
                                           ImmutableMap.of("class", "org.apache.cassandra.locator.SimpleStrategy", "replication_factor", "1"), keyspace);
        }
    }

    /**
     * A node in a DSE mode doesn't load a table with these stored options, and names it with the cause, or loads it if
     * there is no cause.
     */
    private static void assertLoadRefused(String table, Map<String, String> compaction, Map<String, String> compression, @Nullable String cause)
    {
        UntypedResultSet.Row stored = QueryProcessor.executeInternal("SELECT compaction, compression FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?", KEYSPACE, table).one();
        setStoredOptions(table, compaction, compression);
        try
        {
            for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
            {
                DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
                if (cause == null)
                    assertThatCode(SchemaKeyspace::fetchNonSystemKeyspaces).doesNotThrowAnyException();
                else
                    assertThatThrownBy(SchemaKeyspace::fetchNonSystemKeyspaces).isInstanceOf(ConfigurationException.class)
                                                                               .hasMessageStartingWith(KEYSPACE + '.' + table + ": ")
                                                                               .hasMessageContaining(cause)
                                                                               .hasMessageEndingWith(". ALTER it on DSE before the upgrade");
            }
        }
        finally
        {
            setStoredOptions(table, stored.getFrozenTextMap("compaction"), stored.getFrozenTextMap("compression"));
        }
    }

    private static void setStoredOptions(String table, Map<String, String> compaction, Map<String, String> compression)
    {
        if (compaction != null)
            QueryProcessor.executeInternal("UPDATE system_schema.tables SET compaction = ? WHERE keyspace_name = ? AND table_name = ?", compaction, KEYSPACE, table);
        if (compression != null)
            QueryProcessor.executeInternal("UPDATE system_schema.tables SET compression = ? WHERE keyspace_name = ? AND table_name = ?", compression, KEYSPACE, table);
    }

    @Test
    public void testDseTableFeatures() throws Throwable
    {
        DatabaseDescriptor.setDseTableFeaturesEnabled(true);
        try
        {
            start(StorageCompatibilityMode.NONE);
            String mos = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'MemoryOnlyStrategy'}");
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
            String view = createViewAsync("CREATE MATERIALIZED VIEW %s AS SELECT * FROM %s WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k) " +
                                          "WITH compaction = {'class': 'MemoryOnlyStrategy'}");
            // the test node builds no view
            SystemKeyspace.finishViewBuildStatus(KEYSPACE, view);
            String sasi = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
            execute("INSERT INTO system_schema.indexes (keyspace_name, table_name, index_name, kind, options) VALUES (?, ?, 'dse_sasi', 'CUSTOM', ?)",
                    KEYSPACE, sasi, ImmutableMap.of("class_name", NoopIndex.DSE_SASI_INDEX, "target", "v"));
            Schema.instance.reloadSchemaAndAnnounceVersion();
            start(StorageCompatibilityMode.DSE_6_8);
            assertThatCode(DseModeChecks::validateStart).doesNotThrowAnyException();

            DatabaseDescriptor.setDseTableFeaturesEnabled(false);
            // with the other problems of the start
            DatabaseDescriptor.setNetworkAuthorizer(new CassandraNetworkAuthorizer());
            assertThatThrownBy(DseModeChecks::validateStart).hasMessageContaining("network_authorizer " + CassandraNetworkAuthorizer.class.getName())
                                                            .hasMessageContaining("MemoryOnlyStrategy table " + KEYSPACE + '.' + mos);
            DatabaseDescriptor.setNetworkAuthorizer(new AllowAllNetworkAuthorizer());
            for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_5_1 })
            {
                for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ dseMode, StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE })
                {
                    start(mode);
                    String description = mode == dseMode ? dseMode.name() : mode + " after " + dseMode;
                    assertThatThrownBy(DseModeChecks::validateStart).isInstanceOf(ConfigurationException.class)
                                                                    .hasMessageStartingWith("storage_compatibility_mode " + description + " doesn't start with ")
                                                                    .hasMessageContaining("MemoryOnlyStrategy table " + KEYSPACE + '.' + mos)
                                                                    .hasMessageContaining("MemoryOnlyStrategy view " + KEYSPACE + '.' + view)
                                                                    .hasMessageContaining("SASI index " + KEYSPACE + ".dse_sasi without dse_table_features_enabled: true");
                }
                // the first start in NONE deleted the record
                start(StorageCompatibilityMode.NONE);
                assertThatCode(DseModeChecks::validateStart).doesNotThrowAnyException();
            }
        }
        finally
        {
            DatabaseDescriptor.setDseTableFeaturesEnabled(false);
        }
    }

    private static void assertStartRefused(String refusal)
    {
        start(StorageCompatibilityMode.NONE);
        assertThatCode(DseModeChecks::validateStart).doesNotThrowAnyException();

        start(StorageCompatibilityMode.DSE_6_8);
        assertThatThrownBy(DseModeChecks::validateStart).isInstanceOf(ConfigurationException.class)
                                                        .hasMessageStartingWith("storage_compatibility_mode DSE_6_8 doesn't start with ")
                                                        .hasMessageContaining(refusal);
        start(StorageCompatibilityMode.UPGRADING);
        assertThatThrownBy(DseModeChecks::validateStart).isInstanceOf(ConfigurationException.class)
                                                        .hasMessageStartingWith("storage_compatibility_mode UPGRADING after DSE_6_8 doesn't start with ")
                                                        .hasMessageContaining(refusal);

        start(StorageCompatibilityMode.HCD_1);
        start(StorageCompatibilityMode.UPGRADING);
        assertThatCode(DseModeChecks::validateStart).doesNotThrowAnyException();
    }

    private static void start(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ApacheUpgradePath.instance.initialize();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
    }
}
