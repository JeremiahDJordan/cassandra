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

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node in NONE whose system_auth came from DSE (role_permissions has DSE's grantables column, or the node ran in
 * DSE_5_1) fills resource_role_permissons_index once with the grants of role_permissions and records it: until then
 * the grants on a dropped resource are found by filtering role_permissions, then through the index.
 */
public class CassandraAuthorizerDseIndexTest extends CQLTester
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
    public void testFill() throws Throwable
    {
        useSuperUser();
        executeNet("CREATE ROLE " + ROLE);
        assertThat(CassandraAuthorizer.fillsDseResourceIndex()).isFalse();

        // a node that ran in DSE_5_1, whose role_permissions has no column of DSE's, owes the fill until it makes it
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_5_1);
        CassandraAuthorizer dse51 = new CassandraAuthorizer();
        dse51.setup();
        assertThat(CassandraAuthorizer.fillsDseResourceIndex()).isFalse();
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        assertThat(CassandraAuthorizer.fillsDseResourceIndex()).isTrue();
        dse51.fillDseResourceIndex();
        assertThat(CassandraAuthorizer.fillsDseResourceIndex()).isFalse();
        SystemKeyspace.setIndexRemoved(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);

        DseFixtures.addDseRolePermissionsColumns();
        assertThat(CassandraAuthorizer.fillsDseResourceIndex()).isTrue();
        String droppedBefore = createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        String dropped = createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        insertGrant(droppedBefore);
        insertGrant(dropped);

        executeNet("DROP TABLE " + KEYSPACE + '.' + droppedBefore);
        assertEmpty(grants(droppedBefore));

        CassandraAuthorizer authorizer = (CassandraAuthorizer) DatabaseDescriptor.getAuthorizer();
        authorizer.fillDseResourceIndex();
        assertThat(SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX)).isTrue();
        assertRows(indexEntries(dropped), row(ROLE));

        // a grant without an index entry is no longer found
        String unindexed = createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        insertGrant(unindexed);
        executeNet("DROP TABLE " + KEYSPACE + '.' + dropped);
        executeNet("DROP TABLE " + KEYSPACE + '.' + unindexed);
        assertEmpty(grants(dropped));
        assertRows(grants(unindexed), row(ROLE));

        // at the next start, a recorded fill isn't made again, and a fill not recorded is made
        String later = createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        insertGrant(later);
        CassandraAuthorizer restarted = new CassandraAuthorizer();
        restarted.setup();
        restarted.revokeAllOn(DataResource.table(KEYSPACE, later));
        assertRows(grants(later), row(ROLE));

        SystemKeyspace.setIndexRemoved(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX);
        new CassandraAuthorizer().setup();
        Util.spinAssertEquals(true, () -> SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX), 10);
        assertRows(indexEntries(later), row(ROLE));
    }

    private void insertGrant(String table) throws Throwable
    {
        execute("INSERT INTO system_auth.role_permissions (role, resource, permissions) VALUES (?, ?, {'SELECT'})", ROLE, resource(table));
    }

    private UntypedResultSet grants(String table) throws Throwable
    {
        return execute("SELECT role FROM system_auth.role_permissions WHERE role = ? AND resource = ?", ROLE, resource(table));
    }

    private UntypedResultSet indexEntries(String table) throws Throwable
    {
        return execute("SELECT role FROM system_auth.resource_role_permissons_index WHERE resource = ?", resource(table));
    }

    private static String resource(String table)
    {
        return "data/" + KEYSPACE + '/' + table;
    }
}
