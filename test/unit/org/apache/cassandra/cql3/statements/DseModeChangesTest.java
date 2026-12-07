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

package org.apache.cassandra.cql3.statements;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Set;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.google.common.collect.ImmutableSet;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Identities and the datacenter and CIDR restrictions of roles that clients request are refused in
 * storage_compatibility_mode DSE_6_8 and DSE_6_9, and in UPGRADING after them, and accepted in the other modes. Schema
 * changes, TRUNCATE and the other changes of roles and permissions are accepted in every mode; in DSE_6_8 and DSE_6_9
 * grants leave out UNMASK and SELECT_MASKED.
 */
public class DseModeChangesTest extends CQLTester
{
    private StorageCompatibilityMode mode;

    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setRolesValidity(0);
        CQLTester.setUpClass();
        requireAuthentication();
        requireNetwork();
    }

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restore() throws Throwable
    {
        start(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        useSuperUser();
        executeNet("DROP ROLE IF EXISTS dse_role");
        executeNet("DROP ROLE IF EXISTS dse_other_role");
        executeNet("DROP ROLE IF EXISTS dse_admin");
    }

    @Test
    public void testRefusedUntilNone() throws Throwable
    {
        useSuperUser();
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        executeNet("CREATE ROLE dse_role");

        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            start(dseMode);
            assertRefused("storage_compatibility_mode " + dseMode, table);
            // without UNMASK and SELECT_MASKED, which DSE doesn't authorize
            executeNet("CREATE TABLE " + KEYSPACE + ".dse_created (pk int PRIMARY KEY) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
            assertRows(execute("SELECT permissions FROM system_auth.role_permissions WHERE role = 'cassandra' AND resource = ?", "data/" + KEYSPACE + "/dse_created"),
                       row(set("ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE")));
            executeNet("DROP TABLE " + KEYSPACE + ".dse_created");
            start(StorageCompatibilityMode.UPGRADING);
            assertRefused("storage_compatibility_mode UPGRADING after " + dseMode, table);
            start(StorageCompatibilityMode.NONE);
        }

        // in NONE after the DSE path, with the tables a node adds in NONE, and in UPGRADING after another mode; CREATE and
        // DROP ROLE also need the auth setup of a node started in NONE, which this test's node may not have
        StorageService.instance.setUpDistributedSystemKeyspaces();
        executeChangesExceptRoles(table);
        start(StorageCompatibilityMode.HCD_1);
        start(StorageCompatibilityMode.UPGRADING);
        executeChangesExceptRoles(table);

        start(mode);
        for (String change : changes(table))
            executeNet(change);
        assertTruncates(table);
    }

    private void executeChangesExceptRoles(String table) throws Throwable
    {
        for (String change : changes(table))
        {
            if (!change.contains(" ROLE "))
                executeNet(change);
        }
    }

    @Test
    public void testMaskingPermissions() throws Throwable
    {
        useSuperUser();
        String name = createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        String table = KEYSPACE + '.' + name;
        executeNet("CREATE ROLE dse_role");
        executeNet("CREATE ROLE dse_admin WITH LOGIN = true AND PASSWORD = 'secret'");
        Set<String> withoutMasking = ImmutableSet.of("ALTER", "AUTHORIZE", "DROP", "MODIFY", "SELECT");
        Set<String> all = ImmutableSet.<String>builder().addAll(withoutMasking).add("UNMASK", "SELECT_MASKED").build();

        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9, StorageCompatibilityMode.DSE_5_1 })
        {
            start(dseMode);
            for (String grant : Arrays.asList("GRANT UNMASK ON " + table + " TO dse_role",
                                              "GRANT SELECT, SELECT_MASKED ON " + table + " TO dse_role",
                                              "GRANT ALTER, DROP, SELECT, MODIFY, AUTHORIZE, UNMASK, SELECT_MASKED ON " + table + " TO dse_role"))
                assertThatThrownBy(() -> executeNet(grant)).isInstanceOf(InvalidQueryException.class)
                                                           .hasMessage("Granting UNMASK and SELECT_MASKED is refused in storage_compatibility_mode " +
                                                                       dseMode + ", as DSE doesn't have them");
            assertGrantAll(table, name, withoutMasking);
            // by a role granted ALL on the table, which can't be granted UNMASK and SELECT_MASKED
            executeNet("GRANT ALL ON " + table + " TO dse_admin");
            useUser("dse_admin", "secret");
            assertGrantAll(table, name, withoutMasking);
            useSuperUser();
            executeNet("REVOKE ALL ON " + table + " FROM dse_admin");
            start(StorageCompatibilityMode.UPGRADING);
            assertGrantAll(table, name, all);
            start(StorageCompatibilityMode.NONE);
        }

        start(mode);
        assertGrantAll(table, name, all);
    }

    @Test
    public void testSchemaChangesRefusedInDse51() throws Throwable
    {
        useSuperUser();
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        start(StorageCompatibilityMode.DSE_5_1);
        assertThatThrownBy(() -> executeNet("ALTER TABLE " + table + " WITH comment = 'dse'")).isInstanceOf(InvalidQueryException.class)
                                                                                         .hasMessage("Schema changes are refused in storage_compatibility_mode DSE_5_1");
        // no other node, so none in DSE_5_1
        start(StorageCompatibilityMode.UPGRADING);
        executeNet("ALTER TABLE " + table + " WITH comment = 'dse'");
    }

    private void assertGrantAll(String table, String name, Set<String> granted) throws Throwable
    {
        executeNet("GRANT ALL ON " + table + " TO dse_role");
        assertRows(execute("SELECT permissions FROM system_auth.role_permissions WHERE role = 'dse_role' AND resource = ?", "data/" + KEYSPACE + '/' + name),
                   row(granted));
        executeNet("REVOKE ALL ON " + table + " FROM dse_role");
        assertEmpty(execute("SELECT permissions FROM system_auth.role_permissions WHERE role = 'dse_role' AND resource = ?", "data/" + KEYSPACE + '/' + name));
    }

    private void assertRefused(String mode, String table) throws Throwable
    {
        for (String change : changes(table))
            executeNet(change);
        // statements on tables that DSE's system_auth doesn't have
        assertThatThrownBy(() -> executeNet("ADD IDENTITY 'spiffe://dse' TO ROLE 'dse_role'")).isInstanceOf(InvalidQueryException.class)
                                                                                               .hasMessage(refusal("ADD IDENTITY is", mode));
        assertThatThrownBy(() -> executeNet("DROP IDENTITY 'spiffe://dse'")).isInstanceOf(InvalidQueryException.class)
                                                                             .hasMessage(refusal("DROP IDENTITY is", mode));
        for (String change : Arrays.asList("CREATE ROLE dse_other_role WITH ACCESS FROM CIDRS {'region1'}", "ALTER ROLE dse_role WITH ACCESS FROM CIDRS {'region1'}"))
            assertThatThrownBy(() -> executeNet(change)).isInstanceOf(InvalidQueryException.class)
                                                        .hasMessage(refusal("ACCESS FROM CIDRS is", mode));
        for (String change : Arrays.asList("CREATE ROLE dse_other_role WITH ACCESS TO DATACENTERS {'datacenter1'}", "ALTER ROLE dse_role WITH ACCESS TO DATACENTERS {'datacenter1'}"))
            assertThatThrownBy(() -> executeNet(change)).isInstanceOf(InvalidQueryException.class)
                                                        .hasMessage(refusal("ACCESS TO DATACENTERS is", mode));
        executeNet("CREATE ROLE dse_other_role WITH ACCESS TO ALL DATACENTERS AND ACCESS FROM ALL CIDRS");
        executeNet("DROP ROLE dse_other_role");

        // the node's own statements
        schemaChange("ALTER TABLE " + table + " WITH comment = 'local'");

        assertTruncates(table);
        executeNet("INSERT INTO " + table + " (pk, v) VALUES (1, 1)");
        executeNet("SELECT * FROM " + table);
        executeNet("ALTER ROLE dse_role WITH LOGIN = false");
        executeNet("LIST ALL PERMISSIONS OF dse_role");
    }

    private void assertTruncates(String table) throws Throwable
    {
        executeNet("INSERT INTO " + table + " (pk, v) VALUES (1, 1)");
        executeNet("TRUNCATE " + table);
        assertRowsNet(executeNet("SELECT * FROM " + table));
        execute("INSERT INTO " + table + " (pk, v) VALUES (1, 1)");
        String[] name = table.split("\\.");
        StorageService.instance.truncate(name[0], name[1]);
        assertEmpty(execute("SELECT * FROM " + table));
    }

    private static String refusal(String refused, String mode)
    {
        return refused + " refused in " + mode + " until every node runs in storage_compatibility_mode NONE";
    }

    private static List<String> changes(String table)
    {
        return Arrays.asList("CREATE TABLE " + KEYSPACE + ".dse_new (pk int PRIMARY KEY) WITH compaction = {'class': 'SizeTieredCompactionStrategy'}",
                             "DROP TABLE IF EXISTS " + KEYSPACE + ".dse_new",
                             "ALTER TABLE " + table + " WITH comment = 'dse'",
                             "CREATE KEYSPACE IF NOT EXISTS " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
                             "CREATE ROLE IF NOT EXISTS dse_other_role",
                             "GRANT SELECT ON " + table + " TO dse_role",
                             "REVOKE SELECT ON " + table + " FROM dse_role",
                             "GRANT dse_role TO cassandra",
                             "REVOKE dse_role FROM cassandra",
                             "DROP ROLE IF EXISTS dse_other_role");
    }

    private static void start(StorageCompatibilityMode mode)
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        ApacheUpgradePath.instance.initialize();
        ApacheUpgradePath.instance.beforeGossipStart(new HashMap<>());
    }
}
