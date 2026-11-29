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
package org.apache.cassandra.tcm.migration;

import java.util.Collections;
import java.util.function.UnaryOperator;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.transformations.ForceSnapshot;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.tcm.migration.UpgradeFeatures.REFUSED_IN_COMPATIBILITY_MODE;
import static org.apache.cassandra.tcm.migration.UpgradeFeatures.REFUSED_WITH_NODES_BEFORE_60;

public class UpgradeFeaturesTest extends CQLTester
{
    private static final InetAddressAndPort PEER = InetAddressAndPort.getByNameUnchecked("127.0.0.99");

    private static StorageCompatibilityMode configuredMode;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
        configuredMode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(configuredMode);
    }

    @Test
    public void testBetween() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c))");
        for (int c = 1; c <= 3; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, ?)", c, c);

        String[] queries = { "SELECT c FROM %s WHERE k = 0 AND c BETWEEN 1 AND 2",
                             "SELECT c FROM %s WHERE k = 0 AND (c) BETWEEN (1) AND (2)",
                             "SELECT c FROM %s WHERE k = 0 AND v BETWEEN 1 AND 2 ALLOW FILTERING",
                             "SELECT c FROM %s WHERE token(k) BETWEEN ? AND ?" };
        Object[][] values = { {}, {}, {}, { Long.MIN_VALUE, Long.MAX_VALUE } };
        for (StorageCompatibilityMode mode : modesBefore60())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            String error = String.format(REFUSED_IN_COMPATIBILITY_MODE, "The BETWEEN operator", mode);
            for (int q = 0; q < queries.length; q++)
                assertInvalidMessageNet(error, queries[q], values[q]);
            assertInvalidMessageNet(error, "DELETE FROM %s WHERE k = 0 AND c BETWEEN 1 AND 2");

            // the same restrictions without BETWEEN, and from internal clients
            assertRowsNet(executeNet("SELECT c FROM %s WHERE k = 0 AND c >= 1 AND c <= 2"), row(1), row(2));
            assertRows(execute(queries[0]), row(1), row(2));
        }

        for (StorageCompatibilityMode mode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.UPGRADING, StorageCompatibilityMode.NONE })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertRowsNet(executeNet(queries[0]), row(1), row(2));
            assertRowsNet(executeNet(queries[1]), row(1), row(2));
            assertRowsNet(executeNet(queries[2]), row(1), row(2));
            assertRowsNet(executeNet(queries[3], values[3]), row(1), row(2), row(3));
        }
        executeNet("DELETE FROM %s WHERE k = 0 AND c BETWEEN 1 AND 2");
        assertRowsNet(executeNet("SELECT c FROM %s WHERE k = 0"), row(3));
    }

    @Test
    public void testFrozenMapEntry() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m frozen<map<int, int>>, n map<int, int>)");
        execute("INSERT INTO %s (k, m, n) VALUES (0, {1: 2}, {1: 2})");
        execute("INSERT INTO %s (k, m, n) VALUES (1, {1: 3}, {1: 3})");

        String query = "SELECT k FROM %s WHERE m[1] = 2 ALLOW FILTERING";
        for (StorageCompatibilityMode mode : modesBefore60())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertInvalidMessageNet(String.format(REFUSED_IN_COMPATIBILITY_MODE, RowFilter.FROZEN_MAP_ENTRY_RESTRICTION, mode), query);
            assertRowsNet(executeNet("SELECT k FROM %s WHERE n[1] = 2 ALLOW FILTERING"), row(0));
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        assertRowsNet(executeNet(query), row(0));
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        assertRowsNet(executeNet(query), row(0));
    }

    @Test
    public void testMapEntryRangeWithOtherRestriction() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<int, int>)");
        execute("INSERT INTO %s (k, m) VALUES (0, {1: 2, 2: 3})");
        execute("INSERT INTO %s (k, m) VALUES (1, {1: 3})");

        String[] queries = { "SELECT k FROM %s WHERE m[1] > 1 AND m CONTAINS KEY 2 ALLOW FILTERING",
                             "SELECT k FROM %s WHERE m[1] > 1 AND m[2] = 3 ALLOW FILTERING",
                             "SELECT k FROM %s WHERE m[1] > 1 AND m[1] != 3 ALLOW FILTERING" };
        String refused = StatementRestrictions.MAP_ENTRY_RANGE_WITH_OTHER_RESTRICTION;
        for (StorageCompatibilityMode mode : modesBefore60())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (String query : queries)
                assertInvalidMessageNet(String.format(REFUSED_IN_COMPATIBILITY_MODE, refused, mode), query);
            assertRowsNet(executeNet("SELECT k FROM %s WHERE m[1] > 1 AND m[2] < 4 ALLOW FILTERING"), row(0));
            assertRowsNet(executeNet("SELECT k FROM %s WHERE m[2] > 3 OR m CONTAINS KEY 2 ALLOW FILTERING"), row(0));
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        for (String query : queries)
            assertRowsNet(executeNet(query), row(0));
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        for (String query : queries)
            assertRowsNet(executeNet(query), row(0));
    }

    @Test
    public void testFunctions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, t text, i int, bytes int, ms int, kind int)");
        execute("INSERT INTO %s (k, t, bytes, ms, kind) VALUES (0, 'abc', 1073741824, 7200001, 0)");

        String[][] selects = { { "length", "SELECT length(t) FROM %s WHERE k = 0" },
                               { "format_bytes", "SELECT format_bytes(bytes) FROM %s WHERE k = 0" },
                               { "format_time", "SELECT format_time(ms) FROM %s WHERE k = 0" },
                               { "transformation_kind", "SELECT transformation_kind(kind) FROM %s WHERE k = 0" } };
        for (StorageCompatibilityMode mode : modesBefore60())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (String[] select : selects)
                assertInvalidMessageNet(String.format(REFUSED_IN_COMPATIBILITY_MODE, "The " + select[0] + " function", mode), select[1]);
            assertInvalidMessageNet(String.format(REFUSED_IN_COMPATIBILITY_MODE, "The octet_length function", mode),
                                    "UPDATE %s SET i = octet_length((text) ?) WHERE k = 0", "abcd");
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        assertRowsNet(executeNet(selects[0][1]), row(3));
        assertRowsNet(executeNet(selects[1][1]), row("1024 MiB"));
        assertRowsNet(executeNet(selects[2][1]), row("2 h"));
        assertRowsNet(executeNet(selects[3][1]), row(Transformation.Kind.fromId(0).name()));
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        executeNet("UPDATE %s SET i = octet_length((text) ?) WHERE k = 0", "abcd");
        assertRowsNet(executeNet("SELECT i FROM %s WHERE k = 0"), row(4));
    }

    @Test
    public void testCreateTableLike() throws Throwable
    {
        String source = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        String[] statements = { "CREATE TABLE " + KEYSPACE + ".copy_%s LIKE " + KEYSPACE + '.' + source,
                                "CREATE TABLE " + KEYSPACE + ".copy_%s LIKE " + KEYSPACE + '.' + source + " WITH INDEXES" };
        for (StorageCompatibilityMode mode : modesBefore60())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            for (String statement : statements)
                assertInvalidMessageNet(String.format(REFUSED_IN_COMPATIBILITY_MODE, "CREATE TABLE ... LIKE", mode),
                                        String.format(statement, "refused"));
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        executeNet(String.format(statements[0], "plain"));
        executeNet(String.format(statements[1], "indexed"));
        assertRowsNet(executeNet("SELECT table_name FROM system_schema.tables WHERE keyspace_name = ? AND table_name IN ('copy_plain', 'copy_indexed')", KEYSPACE),
                      row("copy_indexed"), row("copy_plain"));
        assertRowsNet(executeNet("SELECT index_name FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = 'copy_indexed'", KEYSPACE),
                      row("copy_indexed_v_idx"));
    }

    @Test
    public void testCommentOnTable() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String statement = "COMMENT ON TABLE %s IS 'a table'";
        for (StorageCompatibilityMode mode : modesBefore60())
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
            assertInvalidMessageNet(String.format(REFUSED_IN_COMPATIBILITY_MODE, "COMMENT ON TABLE", mode), statement);
        }

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        executeNet(statement);
        assertRowsNet(executeNet("SELECT comment FROM system_schema.tables WHERE keyspace_name = ? AND table_name = ?", KEYSPACE, currentTable()),
                      row("a table"));
    }

    @Test
    public void testNodesBefore60() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c) VALUES (0, 1)");
        String query = "SELECT c FROM %s WHERE k = 0 AND c BETWEEN 1 AND 2";

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.UPGRADING);
        updateDirectory(directory -> directory.with(new NodeAddresses(PEER), new Location("dc1", "rack1"), NodeVersion.CURRENT));
        try
        {
            MessagingService.instance().versions.set(PEER, MessagingService.VERSION_DS_21);
            assertInvalidMessageNet(String.format(REFUSED_WITH_NODES_BEFORE_60, "The BETWEEN operator", Collections.singleton(PEER)), query);

            MessagingService.instance().versions.set(PEER, MessagingService.VERSION_DS_30);
            assertRowsNet(executeNet(query), row(1));
        }
        finally
        {
            Stage.GOSSIP.submit(() -> MessagingService.instance().versions.reset(PEER)).get();
            updateDirectory(directory -> directory.withNodeState(directory.peerId(PEER), NodeState.LEFT));
        }
    }

    private static StorageCompatibilityMode[] modesBefore60()
    {
        return new StorageCompatibilityMode[]{ StorageCompatibilityMode.CASSANDRA_4, StorageCompatibilityMode.HCD_1,
                                               StorageCompatibilityMode.CASSANDRA_5, StorageCompatibilityMode.HCD_2 };
    }

    private static void updateDirectory(UnaryOperator<Directory> update)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        Directory directory = update.apply(metadata.directory);
        ClusterMetadataService.instance().commit(new ForceSnapshot(metadata.transformer().with(directory).build().metadata));
    }
}
