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

import java.nio.file.Path;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

import com.google.common.collect.ImmutableSet;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.DseFixtures.DseNode;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.auth.Permission.ALTER;
import static org.apache.cassandra.auth.Permission.AUTHORIZE;
import static org.apache.cassandra.auth.Permission.DESCRIBE;
import static org.apache.cassandra.auth.Permission.DROP;
import static org.apache.cassandra.auth.Permission.MODIFY;
import static org.apache.cassandra.auth.Permission.SELECT;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rows DSE leaves in system_auth.role_permissions: permission names and resources this release doesn't have are
 * ignored; when the table has DSE 6's grantables column, UPDATE and TRUNCATE together on a data resource are read as
 * MODIFY, one alone is ignored, and REVOKE MODIFY removes them.
 */
public class CassandraAuthorizerDseTest extends CQLTester
{
    private static final String ROLE = "dse_user";

    @BeforeClass
    public static void setUpClass()
    {
        CQLTester.setUpClass();
        requireAuthentication();
        requireNetwork();
    }

    @Test
    public void testDseGrants() throws Throwable
    {
        useSuperUser();
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String other = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        executeNet("CREATE ROLE " + ROLE + " WITH login = true AND password = 'secret'");
        insertGrant(ROLE, "data/" + KEYSPACE + '/' + table, "'SELECT', 'UPDATE', 'TRUNCATE', 'BACKUP'");
        insertGrant(ROLE, "data/" + KEYSPACE + '/' + other, "'SELECT', 'TRUNCATE'");
        insertGrant(ROLE, "rows/secret/data/" + KEYSPACE + '/' + table, "'SELECT'");
        insertGrant(ROLE, "roles/cassandra", "'DESCRIBE', 'PROXY.LOGIN'");

        IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();
        AuthenticatedUser user = new AuthenticatedUser(ROLE);
        assertThat(authorizer.authorize(user, DataResource.table(KEYSPACE, table))).containsExactly(SELECT);
        assertThat(authorizer.authorize(user, RoleResource.role("cassandra"))).containsExactly(DESCRIBE);

        DseFixtures.addDseRolePermissionsColumns();
        assertThat(authorizer.authorize(user, DataResource.table(KEYSPACE, table))).containsExactlyInAnyOrder(SELECT, MODIFY);
        assertThat(authorizer.authorize(user, DataResource.table(KEYSPACE, other))).containsExactly(SELECT);
        assertThat(authorizer.authorize(user, RoleResource.role("cassandra"))).containsExactly(DESCRIBE);
        assertThat(authorizer.list(AuthenticatedUser.SYSTEM_USER, Permission.ALL, null, RoleResource.role(ROLE)))
        .containsExactlyInAnyOrder(new PermissionDetails(ROLE, DataResource.table(KEYSPACE, table), SELECT),
                                   new PermissionDetails(ROLE, DataResource.table(KEYSPACE, table), MODIFY),
                                   new PermissionDetails(ROLE, DataResource.table(KEYSPACE, other), SELECT),
                                   new PermissionDetails(ROLE, RoleResource.role("cassandra"), DESCRIBE));
        Map<Pair<AuthenticatedUser, IResource>, Set<Permission>> cache = ((CassandraAuthorizer) authorizer).bulkLoader().get();
        assertThat(cache.get(Pair.create(user, DataResource.table(KEYSPACE, table)))).containsExactlyInAnyOrder(SELECT, MODIFY);

        // REVOKE MODIFY removes DSE's pair, which granted it
        executeNet("REVOKE MODIFY ON " + KEYSPACE + '.' + table + " FROM " + ROLE);
        assertRows(execute("SELECT permissions FROM system_auth.role_permissions WHERE role = ? AND resource = ?", ROLE, "data/" + KEYSPACE + '/' + table),
                   row(ImmutableSet.of("SELECT", "BACKUP")));
        assertThat(authorizer.authorize(user, DataResource.table(KEYSPACE, table))).containsExactly(SELECT);

        // the grants on a dropped table, which DSE made without an entry in the index, don't come back with the table
        executeNet("DROP TABLE " + KEYSPACE + '.' + other);
        executeNet("CREATE TABLE " + KEYSPACE + '.' + other + " (k int PRIMARY KEY, v int)");
        assertThat(authorizer.authorize(user, DataResource.table(KEYSPACE, other))).isEmpty();

        // the creator's permissions and the proxy grants DSE 6.8.65 wrote
        executeNet("CREATE ROLE dseadmin");
        String fixture = DseFixtures.schemaDataDirectory().resolve(SchemaConstants.AUTH_KEYSPACE_NAME)
                                    .resolve("role_permissions-" + DseFixtures.ROLE_PERMISSIONS_TABLE_ID.toString().replace("-", "")).toString();
        assertThat(Keyspace.open(SchemaConstants.AUTH_KEYSPACE_NAME).getColumnFamilyStore(AuthKeyspace.ROLE_PERMISSIONS)
                           .importNewSSTables(Collections.singleton(fixture), false, false, false, false, false, false, true)).isEmpty();
        assertThat(authorizer.authorize(new AuthenticatedUser("dseadmin"), DataResource.table("lab", "wide")))
        .isEqualTo(EnumSet.of(ALTER, AUTHORIZE, DROP, SELECT, MODIFY));
        assertThat(authorizer.list(AuthenticatedUser.SYSTEM_USER, Permission.ALL, RoleResource.role("dseadmin"), RoleResource.role("cassandra")))
        .extracting(details -> details.permission)
        .containsExactlyInAnyOrder(ALTER, AUTHORIZE, DESCRIBE, DROP);
    }

    @Test
    public void testDse51Grants() throws Throwable
    {
        useSuperUser();
        executeNet("CREATE ROLE app");
        executeNet("CREATE ROLE ops");
        Path fixture = DseFixtures.nodeKeyspaceDirectory(DseNode.DSE_5_1_51, SchemaConstants.AUTH_KEYSPACE_NAME)
                                  .resolve("role_permissions-" + DseFixtures.ROLE_PERMISSIONS_TABLE_ID.toString().replace("-", ""));
        assertThat(Keyspace.open(SchemaConstants.AUTH_KEYSPACE_NAME).getColumnFamilyStore(AuthKeyspace.ROLE_PERMISSIONS)
                           .importNewSSTables(Collections.singleton(fixture.toString()), false, false, false, false, false, false, true)).isEmpty();

        // without the PROXY.EXECUTE and PROXY.LOGIN DSE 5.1 grants the creator of a role and on roles, and the grant on
        // DSE 5.1's authentication scheme; DESCRIBE is from the CREATE ROLE above
        IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();
        AuthenticatedUser app = new AuthenticatedUser("app");
        assertThat(authorizer.authorize(app, DataResource.table("ks", "t"))).containsExactly(SELECT);
        assertThat(authorizer.authorize(app, DataResource.keyspace("ks_nts"))).containsExactly(MODIFY);
        assertThat(authorizer.authorize(app, RoleResource.role("ops"))).containsExactly(ALTER);
        assertThat(authorizer.list(AuthenticatedUser.SYSTEM_USER, Permission.ALL, RoleResource.role("app"), RoleResource.role("cassandra")))
        .extracting(details -> details.permission)
        .containsExactlyInAnyOrder(ALTER, AUTHORIZE, DROP, DESCRIBE);
        assertThat(authorizer.list(AuthenticatedUser.SYSTEM_USER, Permission.ALL, null, RoleResource.role("app")))
        .containsExactlyInAnyOrder(new PermissionDetails("app", DataResource.table("ks", "t"), SELECT),
                                   new PermissionDetails("app", DataResource.keyspace("ks_nts"), MODIFY),
                                   new PermissionDetails("app", RoleResource.role("ops"), ALTER));
    }

    private void insertGrant(String role, String resource, String permissions) throws Throwable
    {
        execute(String.format("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES ('%s', '%s', {%s})",
                              role, resource, permissions));
    }
}
