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

package org.apache.cassandra.auth;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.dsecompat.DseFixtures;

import static org.apache.cassandra.auth.Permission.ALTER;
import static org.apache.cassandra.auth.Permission.AUTHORIZE;
import static org.apache.cassandra.auth.Permission.DESCRIBE;
import static org.apache.cassandra.auth.Permission.DROP;
import static org.apache.cassandra.auth.Permission.MODIFY;
import static org.apache.cassandra.auth.Permission.SELECT;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * In a system_auth that came from DSE and has no resource_role_permissons_index yet, GRANT, REVOKE, the permissions of
 * a role's creator and DROP ROLE change role_permissions only, and dropping a resource finds its grants there.
 */
public class CassandraAuthorizerDseNoIndexTest extends CQLTester
{
    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
        requireAuthentication();
        requireNetwork();
    }

    @Test
    public void testWithoutIndex() throws Throwable
    {
        useSuperUser();
        DseFixtures.addDseRolePermissionsColumns();
        DseFixtures.dropResourceRoleIndex();
        String name = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String table = KEYSPACE + '.' + name;
        DataResource tableResource = DataResource.table(KEYSPACE, name);
        executeNet("CREATE ROLE dse_user WITH login = true AND password = 'secret'");
        executeNet("CREATE ROLE dse_admin WITH login = true AND password = 'secret'");
        IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();
        AuthenticatedUser user = new AuthenticatedUser("dse_user");
        AuthenticatedUser admin = new AuthenticatedUser("dse_admin");

        executeNet("GRANT SELECT, MODIFY ON " + table + " TO dse_user");
        assertThat(authorizer.authorize(user, tableResource)).containsExactlyInAnyOrder(SELECT, MODIFY);
        executeNet("REVOKE MODIFY ON " + table + " FROM dse_user");
        assertThat(authorizer.authorize(user, tableResource)).containsExactly(SELECT);

        executeNet("GRANT CREATE ON ALL ROLES TO dse_admin");
        useUser("dse_admin", "secret");
        executeNet("CREATE ROLE dse_created");
        useSuperUser();
        assertThat(authorizer.authorize(admin, RoleResource.role("dse_created"))).containsExactlyInAnyOrder(ALTER, DROP, AUTHORIZE, DESCRIBE);
        executeNet("DROP ROLE dse_created");
        assertThat(authorizer.authorize(admin, RoleResource.role("dse_created"))).isEmpty();

        executeNet("DROP TABLE " + table);
        assertThat(authorizer.authorize(user, tableResource)).isEmpty();

        executeNet("GRANT SELECT ON ALL KEYSPACES TO dse_user");
        executeNet("DROP ROLE dse_user");
        assertRowCount(execute("SELECT * FROM system_auth.role_permissions WHERE role = 'dse_user'"), 0);
        assertRows(execute("SELECT role, resource FROM system_auth.role_permissions WHERE role = 'dse_admin'"), row("dse_admin", "roles"));
    }
}
