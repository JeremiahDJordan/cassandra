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

import java.nio.ByteBuffer;

import com.google.common.collect.ImmutableMap;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node in storage_compatibility_mode DSE_6_8 or DSE_6_9 doesn't start while its system_auth or schema has a DSE
 * RESTRICT, a row-level grant or a table or view restricted to rows.
 */
public class DseModeAccessControlsTest extends CQLTester
{
    private StorageCompatibilityMode mode;

    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
        requireAuthentication();
        requireNetworkWithoutDriver();
        DseFixtures.addDseRolePermissionsColumns();
    }

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restore()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        execute("TRUNCATE system_auth.role_permissions");
    }

    @Test
    public void testRestrict()
    {
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions, restricted) VALUES ('r', 'data/ks/t', {'SELECT'}, {'MODIFY'})");
        assertRefused("RESTRICT MODIFY on data/ks/t of role r");
    }

    @Test
    public void testRowLevelGrant()
    {
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('r', 'rows/eu/data/ks/t', {'SELECT'})");
        assertRefused("row-level grant of SELECT on rows/eu/data/ks/t of role r");
    }

    @Test
    public void testRestrictRows()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, region text)");
        TableMetadata table = currentTableMetadata();
        TableMetadata restricted = table.unbuild().extensions(ImmutableMap.of("DSE_RLACA", ByteBuffer.wrap(new byte[]{ 1 }))).build();
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(KEYSPACE);
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.tables.withSwapped(restricted)));
        });
        assertRefused("RESTRICT ROWS on " + table);
    }

    @Test
    public void testRestrictRowsOnView()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, region text)");
        String name = createView("CREATE MATERIALIZED VIEW %s AS SELECT pk, region FROM %s WHERE pk IS NOT NULL AND region IS NOT NULL PRIMARY KEY (region, pk)");
        Schema.instance.transform(schema -> {
            KeyspaceMetadata keyspace = schema.getNullable(KEYSPACE);
            ViewMetadata view = keyspace.views.getNullable(name);
            TableMetadata restricted = view.metadata.unbuild().extensions(ImmutableMap.of("DSE_RLACA", ByteBuffer.wrap(new byte[]{ 1 }))).build();
            return schema.withAddedOrUpdated(keyspace.withSwapped(keyspace.views.withSwapped(view.copy(restricted))));
        });
        assertRefused("RESTRICT ROWS on " + KEYSPACE + '.' + name);
    }

    private static void assertRefused(String found)
    {
        for (StorageCompatibilityMode other : new StorageCompatibilityMode[]{ StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(other);
            assertThatCode(DseModeChecks::validateAccessControls).doesNotThrowAnyException();
        }
        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
            assertThatThrownBy(DseModeChecks::validateAccessControls).isInstanceOf(ConfigurationException.class)
                                                                     .hasMessageStartingWith("storage_compatibility_mode " + dseMode + " doesn't start while DSE access restrictions")
                                                                     .hasMessageEndingWith(found);
        }
    }
}
