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

package org.apache.cassandra.index.sai.cql;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

public class PartitionKeyQueriesTest extends SAITester
{
    private StorageCompatibilityMode savedMode;

    @Before
    public void setupVersion()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.GA);
    }

    @After
    public void restoreVersion()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    @Test
    public void testSingleColumnPartitionKey() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, status text)");
        assertInvalidMessage("Cannot create secondary index on the only partition key column pk",
                             "CREATE INDEX ON %s(pk) USING 'legacy_local_table'");
        assertInvalidMessage("Cannot create secondary index on the only partition key column pk",
                             "CREATE CUSTOM INDEX ON %s(pk) USING 'org.apache.cassandra.index.sasi.SASIIndex'");
        createIndex("CREATE INDEX ON %s(pk) USING 'sai'");
        createSAIIndex("status", null);
        disableCompaction();
        execute("INSERT INTO %s (pk, status) VALUES (1, 'closed')");
        execute("INSERT INTO %s (pk, status) VALUES (2, 'open')");
        execute("INSERT INTO %s (pk, status) VALUES (3, 'open')");

        ReadCommand point = parseReadCommand("SELECT * FROM %s WHERE pk = 1");
        assertThat(point).isInstanceOf(SinglePartitionReadCommand.class);
        assertThat(point.indexQueryPlan()).isNull();
        assertRangeRead("pk > 1");
        assertRangeRead("pk != 2");
        assertRangeRead("pk = 1 OR status = 'open'");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT status FROM %s WHERE pk = 1"), row("closed"));
            assertRows(execute("SELECT pk FROM %s WHERE pk IN (3, 1, 1)"), row(1), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE pk < 2"), row(1));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk <= 2"), row(1), row(2));
            assertRows(execute("SELECT pk FROM %s WHERE pk > 2"), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk >= 2"), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk != 2"), row(1), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk > 2 OR pk < 2"), row(1), row(3));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk = 1 OR pk = 2"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk IN (1, 5) OR status = 'open'"), row(1), row(2), row(3));
            assertRows(execute("SELECT pk FROM %s WHERE pk < 3 AND status = 'open'"), row(2));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk = 2 OR status = 'open'"), row(2), row(3));
        });

        SAIUtil.setCurrentVersion(Version.JA);
        execute("UPDATE %s SET status = 'closed' WHERE pk = 2");
        execute("DELETE FROM %s WHERE pk = 3");
        execute("INSERT INTO %s (pk, status) VALUES (4, 'open')");
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk >= 2"), row(2), row(4));
            assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE pk = 1 OR status = 'open'"), row(1), row(4));
            assertRows(execute("SELECT pk FROM %s WHERE pk IN (2, 3, 4) AND status = 'open'"), row(4));
        });
        assertInvalidMessage(String.format(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_INDEX_MESSAGE, "pk"),
                             "SELECT pk FROM %s ORDER BY pk ASC LIMIT 1");
        assertInvalidMessage(String.format(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_INDEX_MESSAGE, "pk"),
                             "SELECT pk FROM %s ORDER BY pk DESC LIMIT 1");
    }

    private void assertRangeRead(String where)
    {
        ReadCommand command = parseReadCommand("SELECT * FROM %s WHERE " + where);
        assertThat(command).isInstanceOf(PartitionRangeReadCommand.class);
        assertThat(command.indexQueryPlan()).isInstanceOf(StorageAttachedIndexQueryPlan.class);
    }

    @Test
    public void testTextPartitionKey() throws Throwable
    {
        createTable("CREATE TABLE %s (pk text PRIMARY KEY)");
        createIndex("CREATE INDEX ON %s(pk) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk) VALUES ('foo bar')");
        execute("INSERT INTO %s (pk) VALUES ('bar foo')");
        assertRangeRead("pk LIKE 'foo%%'");
        beforeAndAfterFlush(() -> assertRows(execute("SELECT pk FROM %s WHERE pk LIKE 'foo%%'"), row("foo bar")));

        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk text, ck int, PRIMARY KEY (pk, ck))");
        createSAIIndex("pk", "{'index_analyzer': 'standard'}");
        execute("INSERT INTO %s (pk, ck) VALUES ('foo bar', 1)");
        execute("INSERT INTO %s (pk, ck) VALUES ('foo bar', 2)");
        execute("INSERT INTO %s (pk, ck) VALUES ('bar', 3)");
        assertRangeRead("pk : 'foo'");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT ck FROM %s WHERE pk : 'foo'"), row(1), row(2));
            assertRows(execute("SELECT ck FROM %s WHERE pk = 'bar'"), row(3));
            assertEmpty(execute("SELECT ck FROM %s WHERE pk = 'foo'"));
            // under OR, = matches the analyzed terms of the key and IN compares the whole key
            assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE pk = 'foo' OR ck = 3 ALLOW FILTERING"), row(1), row(2), row(3));
            assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE pk IN ('foo', 'baz') OR ck = 3 ALLOW FILTERING"), row(3));
            assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE pk IN ('foo bar', 'baz') OR ck = 3 ALLOW FILTERING"),
                                    row(1), row(2), row(3));
            testAnalyzedKeyInUnderOrWithImpossibleBranch();
        });
    }

    @Test
    public void testAnalyzedPartitionKeyInUnderOrWithIndexedBranch() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk text, ck int, PRIMARY KEY (pk, ck))");
        createSAIIndex("pk", "{'index_analyzer': 'standard'}");
        createSAIIndex("ck", null);
        execute("INSERT INTO %s (pk, ck) VALUES ('foo bar', 1)");
        execute("INSERT INTO %s (pk, ck) VALUES ('foo bar', 2)");
        execute("INSERT INTO %s (pk, ck) VALUES ('bar', 3)");
        testAnalyzedKeyInUnderOr();

        createTable("CREATE TABLE %s (pk text, b int, ck int, PRIMARY KEY ((pk, b), ck))");
        createSAIIndex("pk", "{'index_analyzer': 'standard'}");
        createSAIIndex("ck", null);
        execute("INSERT INTO %s (pk, b, ck) VALUES ('foo bar', 1, 1)");
        execute("INSERT INTO %s (pk, b, ck) VALUES ('foo bar', 1, 2)");
        execute("INSERT INTO %s (pk, b, ck) VALUES ('bar', 1, 3)");
        testAnalyzedKeyInUnderOr();

        // an index without an analyzer serves the IN
        createTable("CREATE TABLE %s (pk text, ck int, PRIMARY KEY (pk, ck))");
        createSAIIndex("pk", null);
        createSAIIndex("ck", null);
        execute("INSERT INTO %s (pk, ck) VALUES ('foo bar', 1)");
        execute("INSERT INTO %s (pk, ck) VALUES ('foo', 2)");
        execute("INSERT INTO %s (pk, ck) VALUES ('bar', 3)");
        assertRangeRead("pk IN ('foo', 'baz') OR ck = 3");
        beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE pk IN ('foo', 'baz') OR ck = 3"), row(2), row(3)));
    }

    private void testAnalyzedKeyInUnderOrWithImpossibleBranch()
    {
        String impossible = " OR (ck > 2 AND ck < 1)";
        assertEmpty(execute("SELECT ck FROM %s WHERE (pk IN ('foo', 'baz') AND ck > 0)" + impossible + " ALLOW FILTERING"));
        assertRowsIgnoringOrder(execute("SELECT ck FROM %s WHERE (pk IN ('foo bar', 'baz') AND ck > 0)" + impossible + " ALLOW FILTERING"),
                                row(1), row(2));
        assertEmpty(execute("SELECT ck FROM %s WHERE ck < 3 AND ((pk IN ('foo', 'baz') AND ck > 0)" + impossible + ") ALLOW FILTERING"));
    }

    private void testAnalyzedKeyInUnderOr() throws Throwable
    {
        String select = "SELECT ck FROM %s WHERE ";
        String tokens = "pk IN ('foo', 'baz')";
        String values = "pk IN ('foo bar', 'baz')";
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute(select + "pk = 'foo' OR ck = 3"), row(1), row(2), row(3));
            assertRowsIgnoringOrder(execute(select + tokens + " OR ck = 3 ALLOW FILTERING"), row(3));
            assertRowsIgnoringOrder(execute(select + values + " OR ck = 3 ALLOW FILTERING"), row(1), row(2), row(3));
            assertRowsIgnoringOrder(execute(select + "(" + tokens + " AND ck > 0) OR ck = 3 ALLOW FILTERING"), row(3));
            assertRowsIgnoringOrder(execute(select + "(" + values + " AND ck > 1) OR ck = 3 ALLOW FILTERING"), row(2), row(3));
            assertRowsIgnoringOrder(execute(select + "ck > 1 AND (" + tokens + " OR ck = 3) ALLOW FILTERING"), row(3));
            assertRowsIgnoringOrder(execute(select + "ck > 1 AND (" + values + " OR ck = 3) ALLOW FILTERING"), row(2), row(3));
            testAnalyzedKeyInUnderOrWithImpossibleBranch();
        });
        assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE, select + tokens + " OR ck = 3");
    }

    @Test
    public void testCompletePartitionKeyIsReadWithoutItsIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck))");
        createSAIIndex("pk", null);
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 5)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 2, 5)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 3, 6)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 1, 5)");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT ck FROM %s WHERE pk = 1 AND v = 5 ORDER BY ck DESC ALLOW FILTERING"), row(2), row(1));
            assertRows(execute("SELECT pk, ck FROM %s WHERE pk IN (1, 2) AND v = 5 ALLOW FILTERING"), row(1, 1), row(1, 2), row(2, 1));
        });
        assertInvalidMessage(StatementRestrictions.REQUIRES_ALLOW_FILTERING_MESSAGE, "SELECT ck FROM %s WHERE pk = 1 AND v = 5");
    }

    @Test
    public void testDisjunctionWithStaticRowsAndTombstones() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int, ck int, s text static, status text, PRIMARY KEY (pk, ck))");
        createSAIIndex("pk", null);
        createSAIIndex("ck", null);
        createSAIIndex("status", null);
        execute("INSERT INTO %s (pk, ck, s, status) VALUES (1, 1, 'a', 'open')");
        execute("INSERT INTO %s (pk, ck, status) VALUES (1, 2, 'closed')");
        execute("INSERT INTO %s (pk, ck, status) VALUES (2, 3, 'open')");
        execute("INSERT INTO %s (pk, ck, status) VALUES (2, 4, 'closed')");
        execute("UPDATE %s SET s = 'b' WHERE pk = 3");

        String query = "SELECT pk, ck, s FROM %s WHERE pk = 1 OR status = 'open'";
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute(query), row(1, 1, "a"), row(1, 2, "a"), row(2, 3, null));
            assertRowCount(execute(query + " LIMIT 2"), 2);
            assertThat(executeNetWithPaging(query, 1).all()).extracting(r -> r.getInt("ck")).containsExactlyInAnyOrder(1, 2, 3);
            assertRowsIgnoringOrder(execute("SELECT pk, ck FROM %s WHERE (pk = 1 AND ck = 2) OR status = 'open'"),
                                    row(1, 1), row(1, 2), row(2, 3));
            assertRowsIgnoringOrder(execute("SELECT pk, ck, s FROM %s WHERE pk = 3 OR status = 'open'"),
                                    row(1, 1, "a"), row(2, 3, null), row(3, null, "b"));
            assertRows(execute("SELECT ck FROM %s WHERE pk > 1 AND pk <= 2"), row(3), row(4));
            assertRows(execute("SELECT ck FROM %s WHERE pk != 1 AND status = 'open'"), row(3));
        });

        execute("DELETE FROM %s WHERE pk = 1 AND ck >= 2");
        execute("UPDATE %s SET status = 'closed' WHERE pk = 2 AND ck = 3");
        execute("DELETE FROM %s WHERE pk = 3");
        execute("INSERT INTO %s (pk, ck, status) VALUES (4, 5, 'open') USING TTL 1");
        waitForAssert(() -> assertEmpty(execute("SELECT * FROM %s WHERE pk = 4")));
        beforeAndAfterFlush(() -> {
            assertRows(execute(query), row(1, 1, "a"));
            assertEmpty(execute("SELECT pk FROM %s WHERE pk >= 3"));
            assertRows(execute("SELECT pk FROM %s WHERE pk IN (1, 2, 3, 4) AND status = 'open'"), row(1));
        });
    }

    @Test
    public void testPartitionKeyInWithFilters() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, status text, n int, PRIMARY KEY (pk, ck))");
        createSAIIndex("status", null);
        createSAIIndex("n", null);
        createSAIIndex("s", null);
        execute("INSERT INTO %s (pk, ck, s, status, n) VALUES (1, 1, 1, 'closed', 1)");
        execute("INSERT INTO %s (pk, ck, status, n) VALUES (1, 6, 'open', 2)");
        execute("INSERT INTO %s (pk, ck, status, n) VALUES (1, 7, 'open', 3)");
        execute("INSERT INTO %s (pk, ck, s, status, n) VALUES (2, 8, 1, 'open', 2)");
        execute("INSERT INTO %s (pk, ck, s, status, n) VALUES (3, 9, 2, 'closed', 3)");
        execute("INSERT INTO %s (pk, ck, s, status, n) VALUES (4, 9, 1, 'open', 2)");

        String select = "SELECT pk, ck FROM %s WHERE ";
        String where = "pk IN (3, 2, 1, 2) AND status = 'open'";
        assertThat(parseReadCommandGroup(select + where).queries).hasSize(3);
        beforeAndAfterFlush(() -> {
            assertRows(execute(select + where), row(1, 6), row(1, 7), row(2, 8));
            assertRows(execute(select + where + " AND ck > 6"), row(1, 7), row(2, 8));
            assertRows(execute(select + where + " AND n = 2"), row(1, 6), row(2, 8));
            assertRows(execute(select + where + " LIMIT 2"), row(1, 6), row(1, 7));
            assertRows(execute(select + where + " PER PARTITION LIMIT 1"), row(1, 6), row(2, 8));
            assertRowsNet(executeNetWithPaging(select + where, 1), row(1, 6), row(1, 7), row(2, 8));
            assertRowsNet(executeNetWithPaging(select + where + " PER PARTITION LIMIT 1", 1), row(1, 6), row(2, 8));
            assertRows(execute("SELECT count(*) FROM %s WHERE " + where), row(3L));
            assertRows(execute("SELECT DISTINCT pk, s FROM %s WHERE pk IN (1, 2, 3) AND s = 1"), row(1, 1), row(2, 1));
            assertRowsIgnoringOrder(execute("SELECT DISTINCT pk FROM %s WHERE pk = 1 OR pk = 2 ALLOW FILTERING"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT DISTINCT pk FROM %s WHERE pk = 1 OR s = 2 ALLOW FILTERING"), row(1), row(3));
            assertRowsIgnoringOrder(execute("SELECT DISTINCT pk FROM %s WHERE s = 1 OR s = 2"), row(1), row(2), row(3), row(4));
            assertRows(execute(select + "pk IN (1, 2) AND (status = 'open' OR n = 1)"),
                       row(1, 1), row(1, 6), row(1, 7), row(2, 8));
            assertEmpty(execute(select + "pk IN () AND status = 'open'"));
            assertRows(execute(select + where + " ALLOW FILTERING"), row(1, 6), row(1, 7), row(2, 8));
        });
        assertInvalidMessage(SelectStatement.ORDER_BY_WITH_INDEX_MESSAGE, select + where + " ORDER BY ck DESC");
        assertInvalidMessage(StatementRestrictions.INDEX_WITH_IN_ON_PK_MESSAGE, select + where + " ORDER BY n ASC LIMIT 1");
        for (String restrictions : new String[]{ where,
                                                 "pk IN (1, 2) AND (status = 'open' OR n = 1)",
                                                 "pk = 1 OR status = 'open'",
                                                 "pk = 1 OR ck = 2",
                                                 "pk = 1 OR (pk = 2 AND ck = 8)" })
            assertInvalidMessage("SELECT DISTINCT with WHERE clause",
                                 "SELECT DISTINCT pk FROM %s WHERE " + restrictions + " ALLOW FILTERING");
    }

    @Test
    public void testCompositeKey() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (a int, b int, status text, PRIMARY KEY ((a, b)))");
        createSAIIndex("a", null);
        createSAIIndex("status", null);
        execute("INSERT INTO %s (a, b, status) VALUES (1, 2, 'open')");
        execute("INSERT INTO %s (a, b, status) VALUES (1, 4, 'open')");
        execute("INSERT INTO %s (a, b, status) VALUES (3, 2, 'closed')");
        execute("INSERT INTO %s (a, b, status) VALUES (3, 4, 'open')");
        String select = "SELECT a, b FROM %s WHERE ";
        String query = select + "(a, b) IN ((1, 2), (3, 4), (1, 2)) AND status = 'open'";
        assertThat(parseReadCommandGroup(query).queries).hasSize(2);
        beforeAndAfterFlush(() -> {
            assertRowsNet(executeNetWithPaging(query, 1), row(1, 2), row(3, 4));
            assertEmpty(execute(select + "(a, b) IN () AND status = 'open'"));
            assertRows(execute(select + "(a, b) IN ? AND status = 'open'", list(tuple(1, 4), tuple(3, 2))), row(1, 4));
            assertRows(execute(select + "(a, b) IN ((?, ?), (?, ?)) AND status = 'open'", 1, 2, 3, 2), row(1, 2));
            assertRows(execute(select + "(a, b) IN ((?, ?)) AND status = 'open'", 1, 4), row(1, 4));
            assertRows(execute(select + "a IN (1, 3) AND b = 2 AND status = 'open'"), row(1, 2));
            assertRowsIgnoringOrder(execute(select + "a = 1 OR status = 'closed'"), row(1, 2), row(1, 4), row(3, 2));
            assertRowsIgnoringOrder(execute(select + "b = 4 OR status = 'closed' ALLOW FILTERING"), row(1, 4), row(3, 4), row(3, 2));
        });
        assertInvalidMessage("An IN on the whole partition key", select + "(a, b) IN ((1, 2), (3, 4)) AND a IN (1, 3)");
        assertInvalidMessage("An IN on the whole partition key", select + "b = 2 AND (a, b) IN ((1, 2))");
        assertInvalidMessage("can only be applied to clustering columns but was applied to: b",
                             select + "(b, a) IN ((1, 2), (3, 4))");
        assertInvalidMessage("can only be applied to clustering columns but was applied to: a",
                             select + "(a, b) IN ((1, 2), (3, 4)) OR status = 'open' ALLOW FILTERING");

        createTable("CREATE TABLE %s (a int, b int, c int, ck int, PRIMARY KEY ((a, b, c), ck))");
        assertInvalidMessage("can only be applied to clustering columns but was applied to: a",
                             "SELECT * FROM %s WHERE (a, b) IN ((1, 2)) AND c = 3");
        assertInvalidMessage("can only be applied to clustering columns but was applied to: a",
                             "SELECT * FROM %s WHERE (a, b, c, ck) IN ((1, 2, 3, 4))");
    }
}
