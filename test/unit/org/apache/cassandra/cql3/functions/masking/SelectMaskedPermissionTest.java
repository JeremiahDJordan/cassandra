/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.cql3.functions.masking;

import java.util.Date;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.awaitility.core.ThrowingRunnable;

import static java.lang.String.format;

/**
 * Tests the {@link org.apache.cassandra.auth.Permission#SELECT_MASKED} permission.
 */
public class SelectMaskedPermissionTest extends CQLTester
{
    private static final Object[] CLEAR_ROW = row(7, 7, 7, 7);

    private static final String USER = "ddm_user"; // user that will have their permissions changed
    private static final String PASSWORD = "ddm_password";

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setRolesValidity(0);
        CQLTester.setUpClass();
        requireAuthentication();
        requireNetwork();
    }

    @Before
    public void before() throws Throwable
    {
        useSuperUser();

        createTable("CREATE TABLE %s (k int, c int, s int static, v int, PRIMARY KEY (k, c))");
        executeNet("INSERT INTO %s(k, c, s, v) VALUES (?, ?, ?, ?)", CLEAR_ROW);

        executeNet(format("CREATE USER IF NOT EXISTS %s WITH PASSWORD '%s'", USER, PASSWORD));
        executeNet(format("GRANT SELECT ON ALL KEYSPACES TO %s", USER));
    }

    @After
    public void after() throws Throwable
    {
        useSuperUser();
        executeNet("DROP USER IF EXISTS " + USER);
        alterTable("ALTER TABLE %s ALTER k DROP MASKED");
        alterTable("ALTER TABLE %s ALTER c DROP MASKED");
        alterTable("ALTER TABLE %s ALTER s DROP MASKED");
        alterTable("ALTER TABLE %s ALTER v DROP MASKED");
    }

    @Test
    public void testPartitionKeyColumn() throws Throwable
    {
        alterTable("ALTER TABLE %s ALTER k MASKED WITH DEFAULT");
        Object[] maskedRow = row(0, 7, 7, 7);

        // test queries with default permissions (no UNMASK nor SELECT_MASKED)
        testPartitionKeyColumnWithDefaultPermissions(maskedRow);

        // test queries with only SELECT_MASKED permission
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        testPartitionKeyColumnWithOnlySelectMasked(maskedRow);

        // test queries with only UNMASK permission (which includes SELECT_MASKED)
        executeNet(format("REVOKE SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
        executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
        testPartitionKeyColumnWithUnmask();

        // test queries with both UNMASK and SELECT_MASKED permissions
        executeNet(format("GRANT UNMASK, SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        testPartitionKeyColumnWithUnmask();

        // test queries again without both UNMASK and SELECT_MASKED permissions
        executeNet(format("REVOKE UNMASK, SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
        testPartitionKeyColumnWithDefaultPermissions(maskedRow);
    }

    private void testPartitionKeyColumnWithDefaultPermissions(Object[] maskedRow) throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", maskedRow);
            assertUnauthorizedQuery("SELECT * FROM %s WHERE k = 7", "[k]");
            assertUnauthorizedQuery("SELECT * FROM %s WHERE k >= 7 ALLOW FILTERING", "[k]");
            assertUnauthorizedQuery("SELECT * FROM %s WHERE k = 7 OR k = 8 ALLOW FILTERING", "[k]");
            assertUnauthorizedQuery("SELECT * FROM %s WHERE k = 8 OR v = 7 ALLOW FILTERING", "[k]");
            assertUnauthorizedQuery("SELECT * FROM %s WHERE v = 8 OR (k = 7 AND v = 7) ALLOW FILTERING", "[k]");
            assertUnauthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", "[k]");
            assertUnauthorizedQuery("SELECT * FROM %s WHERE k = 7 AND v = 7 ALLOW FILTERING", "[k]");
            assertUnauthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", "[k]");
            assertUnauthorizedQuery("SELECT * FROM %s WHERE token(k) >= token(7)", "[k]");
        });
    }

    private void testPartitionKeyColumnWithOnlySelectMasked(Object[] maskedRow) throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k >= 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 OR k = 8 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 8 OR v = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 8 OR (k = 7 AND v = 7) ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND v = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) >= token(7)", maskedRow);
        });
    }

    private void testPartitionKeyColumnWithUnmask() throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k >= 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 OR k = 8 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 8 OR v = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 8 OR (k = 7 AND v = 7) ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND v = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) >= token(7)", CLEAR_ROW);
        });
    }

    @Test
    public void testClusteringKeyColumn() throws Throwable
    {
        alterTable("ALTER TABLE %s ALTER c MASKED WITH DEFAULT");
        Object[] maskedRow = row(7, 0, 7, 7);

        // test queries with default permissions (no UNMASK nor SELECT_MASKED)
        testClusteringKeyColumnWithDefaultPermissions(maskedRow);

        // test queries with only SELECT_MASKED permission
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        testClusteringKeyColumnWithOnlySelectMasked(maskedRow);

        // test queries with only UNMASK permission (which includes SELECT_MASKED)
        executeNet(format("REVOKE SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
        executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
        testClusteringKeyColumnWithUnmask();

        // test queries with both UNMASK and SELECT_MASKED permissions
        executeNet(format("GRANT UNMASK, SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        testClusteringKeyColumnWithUnmask();

        // test queries again without both UNMASK and SELECT_MASKED permissions
        executeNet(format("REVOKE UNMASK, SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
        testClusteringKeyColumnWithDefaultPermissions(maskedRow);
    }

    private void testClusteringKeyColumnWithDefaultPermissions(Object[] maskedRow) throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", maskedRow);
            assertUnauthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", "[c]");
            assertUnauthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", "[c]");
        });
    }

    private void testClusteringKeyColumnWithOnlySelectMasked(Object[] maskedRow) throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", maskedRow);
        });
    }

    private void testClusteringKeyColumnWithUnmask() throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", CLEAR_ROW);
        });
    }

    @Test
    public void testStaticColumn() throws Throwable
    {
        alterTable("ALTER TABLE %s ALTER s MASKED WITH DEFAULT");
        Object[] maskedRow = row(7, 7, 0, 7);

        // test queries with default permissions (no UNMASK nor SELECT_MASKED)
        testStaticColumnWithDefaultPermissions(maskedRow);

        // test queries with only SELECT_MASKED permission
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        testStaticColumnWithOnlySelectMasked(maskedRow);

        // test queries with only UNMASK permission (which includes SELECT_MASKED)
        executeNet(format("REVOKE SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
        executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
        testStaticColumnWithUnmask();

        // test queries with both UNMASK and SELECT_MASKED permissions
        executeNet(format("GRANT UNMASK, SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        testStaticColumnWithUnmask();

        // test queries again without both UNMASK and SELECT_MASKED permissions
        executeNet(format("REVOKE UNMASK, SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
        testStaticColumnWithDefaultPermissions(maskedRow);
    }

    private void testStaticColumnWithDefaultPermissions(Object[] maskedRow) throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", maskedRow);
            assertUnauthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", "[s]");
        });
    }

    private void testStaticColumnWithOnlySelectMasked(Object[] maskedRow) throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", maskedRow);
        });
    }

    private void testStaticColumnWithUnmask() throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", CLEAR_ROW);
        });
    }

    @Test
    public void testCollections() throws Throwable
    {
        alterTable("ALTER TABLE %s ALTER v MASKED WITH DEFAULT");
        Object[] maskedRow = row(7, 7, 7, 0);

        // test queries with default permissions (no UNMASK nor SELECT_MASKED)
        testCollectionsWithDefaultPermissions(maskedRow);

        // test queries with only SELECT_MASKED permission
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        testCollectionsWithOnlySelectMasked(maskedRow);

        // test queries with only UNMASK permission (which includes SELECT_MASKED)
        executeNet(format("REVOKE SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
        executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
        testCollectionsWithUnmask();

        // test queries with both UNMASK and SELECT_MASKED permissions
        executeNet(format("GRANT UNMASK, SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        testCollectionsWithUnmask();

        // test queries again without both UNMASK and SELECT_MASKED permissions
        executeNet(format("REVOKE UNMASK, SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
        testCollectionsWithDefaultPermissions(maskedRow);
    }

    private void testCollectionsWithDefaultPermissions(Object[] maskedRow) throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", maskedRow);
            assertUnauthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", "[v]");
        });
    }

    private void testCollectionsWithOnlySelectMasked(Object[] maskedRow) throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", maskedRow);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", maskedRow);
        });
    }

    private void testCollectionsWithUnmask() throws Throwable
    {
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT * FROM %s", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE token(k) = token(7)", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE k = 7 AND c = 7", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE c = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE s = 7 ALLOW FILTERING", CLEAR_ROW);
            assertAuthorizedQuery("SELECT * FROM %s WHERE v = 7 ALLOW FILTERING", CLEAR_ROW);
        });
    }

    @Test
    public void testGroupByFunctionOfClusteringColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c timestamp MASKED WITH DEFAULT, s int static, v int, PRIMARY KEY (k, c))");
        for (int minute = 60; minute < 90; minute++)
            executeNet("INSERT INTO %s (k, c) VALUES (0, " + minute * 60000 + ')');

        // test queries with default permissions (no UNMASK nor SELECT_MASKED)
        assertWithUser(() -> {
            assertUnauthorizedQuery("SELECT k, c, count(*) FROM %s GROUP BY k, floor(c, 10m)", "[c]");
            assertAuthorizedQuery("SELECT k, floor(c, 10m), count(*) FROM %s GROUP BY k", row(0, new Date(0), 30L));
            assertAuthorizedQuery("SELECT k, count(*) FROM %s GROUP BY k, c LIMIT 2", row(0, 1L), row(0, 1L));
        });

        // test queries with only SELECT_MASKED permission
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        assertWithUser(() -> assertGroupsOfTenMinutes(new Date(0), new Date(0), new Date(0)));

        // test queries with only UNMASK permission
        executeNet(format("REVOKE SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
        executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
        assertWithUser(this::assertClearGroupsOfTenMinutes);

        // test queries without permissions if masking is disabled
        executeNet(format("REVOKE UNMASK ON ALL KEYSPACES FROM %s", USER));
        DatabaseDescriptor.setDynamicDataMaskingEnabled(false);
        try
        {
            assertWithUser(this::assertClearGroupsOfTenMinutes);
        }
        finally
        {
            DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        }
    }

    private void assertClearGroupsOfTenMinutes() throws Throwable
    {
        assertGroupsOfTenMinutes(new Date(3600000), new Date(4200000), new Date(4800000));
    }

    private void assertGroupsOfTenMinutes(Date first, Date second, Date third) throws Throwable
    {
        assertAuthorizedQuery("SELECT k, c, count(*) FROM %s GROUP BY k, floor(c, 10m)", row(0, first, 10L), row(0, second, 10L), row(0, third, 10L));
        assertAuthorizedQuery("SELECT k, count(*) FROM %s GROUP BY k, floor(c, 10m) LIMIT 2", row(0, 10L), row(0, 10L));
    }

    /**
     * The order of the rows tells the order of the clear values of every ordering column, not only of the first one.
     */
    @Test
    public void testMultiColumnOrdering() throws Throwable
    {
        createIndex("CREATE INDEX ON %s (v) USING 'sai'");
        executeNet("INSERT INTO %s(k, c, s, v) VALUES (7, 8, 7, 7)");
        String select = "SELECT k, c, s FROM %s ORDER BY v, ";
        for (String column : new String[]{ "k", "c", "s", "b" })
        {
            if (column.equals("b"))
            {
                alterTable("ALTER TABLE %s ADD b int");
                executeNet("INSERT INTO %s(k, c, b) VALUES (7, 7, 1)");
            }
            alterTable("ALTER TABLE %s ALTER " + column + " MASKED WITH DEFAULT");
            String query = select + (column.equals("c") ? "c DESC" : column + ", c DESC") + " LIMIT 5";
            boolean tied = !column.equals("b"); // only one of the rows has a value for b
            int first = tied ? 8 : 7;
            int second = tied ? 7 : 8;
            Object[][] clear = { row(7, first, 7), row(7, second, 7) };
            Object[][] masked = { maskedRow(column, first), maskedRow(column, second) };

            // the masked column isn't selected
            String unselected = query.replace("k, c, s FROM", "v FROM");

            assertWithUser(() -> {
                assertUnauthorizedQuery(query, '[' + column + ']');
                assertUnauthorizedQuery(unselected, '[' + column + ']');
                assertAuthorizedQuery("SELECT v FROM %s ORDER BY v LIMIT 5", row(7), row(7));
            });

            executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
            assertWithUser(() -> {
                assertAuthorizedQuery(query, masked);
                assertAuthorizedQuery(unselected, row(7), row(7));
            });

            executeNet(format("REVOKE SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
            executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
            assertWithUser(() -> assertAuthorizedQuery(query, clear));

            executeNet(format("REVOKE UNMASK ON ALL KEYSPACES FROM %s", USER));
            alterTable("ALTER TABLE %s ALTER " + column + " DROP MASKED");
        }
    }

    private static Object[] maskedRow(String column, int c)
    {
        return row(column.equals("k") ? 0 : 7, column.equals("c") ? 0 : c, column.equals("s") ? 0 : 7);
    }

    /**
     * The buckets of a facet have the clear values, so SELECT_MASKED isn't enough.
     */
    @Test
    public void testFacets() throws Throwable
    {
        alterTable("ALTER TABLE %s ALTER v MASKED WITH DEFAULT");
        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT FACET(c) FROM %s", row("c", "7", 1L));
            for (String facet : new String[]{ "v", "v RANGES (> 1)", "QUERIES (v = 7)" })
                assertInvalidMessageNet(format("User %s has no UNMASK permission on table %s.%s, cannot count masked column v in a facet",
                                               USER, KEYSPACE, currentTable()), "SELECT FACET(" + facet + ") FROM %s");
            // the selected columns aren't masked
            assertInvalidMessageNet(format("User %s has no UNMASK permission on table %s.%s, cannot count masked column v in a facet",
                                           USER, KEYSPACE, currentTable()), "SELECT k, c FROM %s FACET BY v");
        });

        executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
        assertWithUser(() -> assertAuthorizedQuery("SELECT FACET(v) FROM %s", row("v", "7", 1L)));
    }

    /**
     * The scores of a value for a few queries give the value, so selecting them needs UNMASK.
     */
    @Test
    public void testScoreOfMaskedColumn() throws Throwable
    {
        testScoreOfMaskedColumn("vector<float, 2>", "{'similarity_function': 'euclidean'}", "[1, 1]", "ANN OF [1, 0]");
        testScoreOfMaskedColumn("text", "{'index_analyzer': 'standard'}", "'red'", "BM25 OF 'red'");
    }

    @Test
    public void testScoreOfMaskedSecondaryColumnInMultiColumnBM25() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.ED);
        try
        {
            createTable("CREATE TABLE %s (k int, c int, s int static, v text, body text, PRIMARY KEY (k, c)) WITH allow_multi_column_bm25 = true");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            executeNet("INSERT INTO %s(k, c, v, body) VALUES (7, 7, 'plain', 'red')");
            alterTable("ALTER TABLE %s ALTER body MASKED WITH DEFAULT");
            String select = " FROM %s ORDER BY (v ^ 2.0, body) BM25 OF 'red' LIMIT 1";

            executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
            assertWithUser(() -> {
                assertAuthorizedQuery("SELECT k" + select, row(7));
                assertInvalidMessageNet(format("User %s has no UNMASK permission on table %s.%s, cannot select the score of masked column body",
                                               USER, KEYSPACE, currentTable()), "SELECT k, score()" + select);
            });

            executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
            assertWithUser(() -> assertRowCountNet(executeNet("SELECT k, score()" + select), 1));
            executeNet(format("REVOKE UNMASK, SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
        }
        finally
        {
            SAIUtil.resetCurrentVersion();
        }
    }

    private void testScoreOfMaskedColumn(String type, String indexOptions, String value, String order) throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, v " + type + ", PRIMARY KEY (k, c))");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = " + indexOptions);
        executeNet("INSERT INTO %s(k, c, v) VALUES (7, 7, " + value + ')');
        alterTable("ALTER TABLE %s ALTER v MASKED WITH DEFAULT");
        String select = " FROM %s ORDER BY v " + order + " LIMIT 1";

        executeNet(format("GRANT SELECT_MASKED ON ALL KEYSPACES TO %s", USER));
        assertWithUser(() -> {
            assertAuthorizedQuery("SELECT k" + select, row(7));
            assertInvalidMessageNet(format("User %s has no UNMASK permission on table %s.%s, cannot select the score of masked column v",
                                           USER, KEYSPACE, currentTable()), "SELECT k, score()" + select);
        });

        executeNet(format("GRANT UNMASK ON ALL KEYSPACES TO %s", USER));
        assertWithUser(() -> assertRowCountNet(executeNet("SELECT k, score()" + select), 1));
        executeNet(format("REVOKE UNMASK, SELECT_MASKED ON ALL KEYSPACES FROM %s", USER));
    }

    private void assertAuthorizedQuery(String query, Object[]... rows) throws Throwable
    {
        assertRowsNet(executeNet(query), rows);
    }

    private void assertUnauthorizedQuery(String query, String unauthorizedColumns) throws Throwable
    {
        assertInvalidMessageNet(format("User %s has no UNMASK nor SELECT_MASKED permission on table %s.%s, " +
                                       "cannot query masked columns %s",
                                       USER, KEYSPACE, currentTable(), unauthorizedColumns), query);
    }

    private void assertWithUser(ThrowingRunnable assertion) throws Throwable
    {
        useUser(USER, PASSWORD);
        assertion.run();
        useSuperUser();
    }
}
