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

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.service.ApacheUpgradePath;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Schema changes, TRUNCATE and changes of roles and permissions that clients request are refused in
 * storage_compatibility_mode DSE_6_8 and DSE_6_9, and in UPGRADING after them, and accepted in the other modes.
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
    }

    @Test
    public void testRefusedUntilNone() throws Throwable
    {
        useSuperUser();
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        executeNet("CREATE ROLE dse_role");

        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            start(dseMode);
            assertRefused("storage_compatibility_mode " + dseMode, table);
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
    }

    private void executeChangesExceptRoles(String table) throws Throwable
    {
        for (String change : changes(table))
        {
            if (!change.contains(" ROLE "))
                executeNet(change);
        }
    }

    private void assertRefused(String mode, String table) throws Throwable
    {
        for (String change : changes(table))
        {
            String refused = change.startsWith("TRUNCATE") ? "TRUNCATE is"
                             : change.contains("ROLE") || change.startsWith("GRANT") || change.startsWith("REVOKE")
                               ? "Changes of roles and permissions are"
                               : "Schema changes are";
            assertThatThrownBy(() -> executeNet(change)).isInstanceOf(InvalidQueryException.class)
                                                        .hasMessage(refusal(refused, mode));
        }
        // statements on tables that DSE's system_auth doesn't have, and a truncation over JMX
        for (String change : Arrays.asList("ADD IDENTITY 'spiffe://dse' TO ROLE 'dse_role'", "DROP IDENTITY 'spiffe://dse'"))
            assertThatThrownBy(() -> executeNet(change)).isInstanceOf(InvalidQueryException.class)
                                                        .hasMessage(refusal("Changes of roles and permissions are", mode));
        assertThatThrownBy(() -> executeNet("ALTER ROLE dse_role WITH ACCESS FROM CIDRS {'region1'}")).isInstanceOf(InvalidQueryException.class)
                                                                                                      .hasMessage(refusal("ACCESS FROM CIDRS is", mode));
        String[] name = table.split("\\.");
        assertThatThrownBy(() -> StorageService.instance.truncate(name[0], name[1])).hasMessage(refusal("TRUNCATE is", mode));

        // the node's own statements
        schemaChange("ALTER TABLE " + table + " WITH comment = 'local'");
        execute("TRUNCATE " + table);

        executeNet("INSERT INTO " + table + " (pk, v) VALUES (1, 1)");
        executeNet("SELECT * FROM " + table);
        executeNet("ALTER ROLE dse_role WITH LOGIN = false");
        executeNet("LIST ALL PERMISSIONS OF dse_role");
    }

    private static String refusal(String refused, String mode)
    {
        return refused + " refused in " + mode + " until every node runs in storage_compatibility_mode NONE";
    }

    private static List<String> changes(String table)
    {
        return Arrays.asList("CREATE TABLE " + KEYSPACE + ".dse_new (pk int PRIMARY KEY)",
                             "DROP TABLE IF EXISTS " + KEYSPACE + ".dse_new",
                             "ALTER TABLE " + table + " WITH comment = 'dse'",
                             "CREATE KEYSPACE IF NOT EXISTS " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
                             "TRUNCATE " + table,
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
