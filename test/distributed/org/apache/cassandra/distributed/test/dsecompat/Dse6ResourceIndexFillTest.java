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

package org.apache.cassandra.distributed.test.dsecompat;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.auth.DataResource;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.auth.RoleResource;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.DseUpgradeMarker;

import static org.apache.cassandra.config.CassandraRelevantProperties.TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.config.DseCompatibilityConfig.DSE_6_TRIE_INDEX_FORMAT_VERSION;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.dsecompat.Dse6GuardsTest.startStoppedInDseMode;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The reverse permissions index of a {@code system_auth} that came from DSE, which has no such table, is filled by each
 * node after its first start without the DSE 6 mode, once the live nodes agree on the schema: a peer still in the mode
 * lacks the table until it pulls the schema. What triggers the fill, and its retry after a failure, are in
 * {@code CassandraAuthorizerDse6Test}.
 */
@Category(SlowDseUpgradeTests.class)
public class Dse6ResourceIndexFillTest extends TestBaseImpl
{
    @Test
    public void indexIsCreatedAndFilledAtTheFirstStartWithoutTheMode() throws Throwable
    {
        // the DSE 6 mode sets the trie version as a system property, which the instances share
        try (WithProperties properties = new WithProperties().clear(TRIE_INDEX_FORMAT_VERSION);
             Cluster cluster = Cluster.build(2)
                                      .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                        .set("authenticator", "PasswordAuthenticator")
                                                        .set("authorizer", "CassandraAuthorizer")
                                                        .set("storage_compatibility_mode", "HCD_1")
                                                        .set("uuid_sstable_identifiers_enabled", false)
                                                        .set("paxos_variant", "v1"))
                                      .createWithoutStarting())
        {
            IMessageFilters.Filter noPulls;
            // the first start stands for DSE
            try (WithProperties bb = new WithProperties().set(TRIE_INDEX_FORMAT_VERSION, DSE_6_TRIE_INDEX_FORMAT_VERSION))
            {
                cluster.startup();
                // the answer to a pull could write rows while they are replaced below
                noPulls = cluster.filters().verbs(Verb.SCHEMA_PULL_REQ.id).drop();
                init(cluster);
                cluster.schemaChange("ALTER KEYSPACE system_auth WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
                for (String table : new String[]{ "t1", "t2" })
                    cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY)"));
            }
            for (IInvokableInstance node : cluster)
            {
                node.runOnInstance(Dse6ResourceIndexFillTest::writeSystemAuthOfDse);
                node.shutdown().get();
            }
            noPulls.off();
            startStoppedInDseMode(cluster, "DSE_6_8");

            // a grant made in the mode through the authorizer, as GRANT makes it, and one written as DSE writes it
            cluster.get(1).runOnInstance(() -> DatabaseDescriptor.getAuthorizer().grant(AuthenticatedUser.SYSTEM_USER, EnumSet.of(Permission.SELECT),
                                                                                        DataResource.table(KEYSPACE, "t1"), RoleResource.role("r")));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO system_auth.role_permissions (role, resource, permissions) " +
                                                        "VALUES ('r', 'data/%s/t2', {'SELECT'})"), ALL);

            // node 2 gets none of the schema node 1 has once it is out of the mode
            IMessageFilters.Filter schema = cluster.filters().verbs(Verb.SCHEMA_PUSH_REQ.id, Verb.SCHEMA_PULL_REQ.id).drop();
            restartOutOfTheMode(cluster.get(1));
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> !cluster.get(1).logs().grep("Filling system_auth.resource_role_permissons_index waits for the live nodes " +
                                                            "to agree on the schema").getResult().isEmpty());
            assertThat(filled(cluster.get(1))).isFalse();
            assertThat(hasIndexTable(cluster.get(2))).isFalse();

            schema.off();
            await().atMost(3, TimeUnit.MINUTES).until(() -> filled(cluster.get(1)));
            assertThat(hasIndexTable(cluster.get(2))).isTrue();
            assertThat(filled(cluster.get(2))).isFalse();
            for (String table : new String[]{ "t1", "t2" })
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT role FROM system_auth.resource_role_permissons_index " +
                                                                       "WHERE resource = 'data/%s/" + table + '\''), ALL), row("r"));

            restartOutOfTheMode(cluster.get(2));
            await().atMost(2, TimeUnit.MINUTES).until(() -> filled(cluster.get(2)));

            // the index finds the roles of a dropped table, granted in the mode or by DSE
            for (String table : new String[]{ "t1", "t2" })
            {
                cluster.schemaChange(withKeyspace("DROP TABLE %s." + table));
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT * FROM system_auth.role_permissions " +
                                                                       "WHERE role = 'r' AND resource = 'data/%s/" + table + '\''), ALL));
            }
        }
    }

    /**
     * Replaces the schema rows of this node with those of the same schema with DSE 6.9.26's tables and columns of
     * {@code system_auth}.
     */
    private static void writeSystemAuthOfDse()
    {
        Keyspaces keyspaces = SchemaKeyspace.fetchNonSystemKeyspaces();
        KeyspaceMetadata auth = keyspaces.getNullable(SchemaConstants.AUTH_KEYSPACE_NAME);
        SetType<String> names = SetType.getInstance(UTF8Type.instance, true);
        TableMetadata permissions = auth.tables.getNullable(AuthKeyspace.ROLE_PERMISSIONS)
                                               .unbuild()
                                               .addRegularColumn("grantables", names)
                                               .addRegularColumn("restricted", names)
                                               .build();
        Tables tables = Tables.of(auth.tables.getNullable(AuthKeyspace.ROLES), auth.tables.getNullable(AuthKeyspace.ROLE_MEMBERS), permissions);
        List<Mutation> rows = new ArrayList<>();
        for (KeyspaceMetadata keyspace : keyspaces.withAddedOrUpdated(auth.withSwapped(tables)))
            rows.addAll(SchemaKeyspace.convertSchemaDiffToMutations(Keyspaces.diff(Keyspaces.none(), Keyspaces.of(keyspace)), 1));
        SchemaKeyspace.truncate();
        SchemaKeyspace.applyChanges(rows);
    }

    /** Restarts the node in {@code UPGRADING} with the upgrade marker deleted, as every node runs this software. */
    private static void restartOutOfTheMode(IInvokableInstance node) throws Exception
    {
        node.runOnInstance(() -> {
            try
            {
                Files.delete(DseUpgradeMarker.path());
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        });
        node.shutdown().get();
        TRIE_INDEX_FORMAT_VERSION.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
        node.config().set("storage_compatibility_mode", "UPGRADING");
        node.startup();
    }

    private static boolean hasIndexTable(IInvokableInstance node)
    {
        return node.callOnInstance(() -> Schema.instance.getTableMetadata(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX) != null);
    }

    private static boolean filled(IInvokableInstance node)
    {
        return node.callOnInstance(() -> SystemKeyspace.isIndexBuilt(SchemaConstants.AUTH_KEYSPACE_NAME, AuthKeyspace.RESOURCE_ROLE_INDEX));
    }
}
