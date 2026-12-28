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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runners.Parameterized;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests ORDER BY on partition key and clustering columns that an SAI index serves.
 */
public class PrimaryKeyOrderByTest extends SAITester.Versioned
{
    private static final String ONLY_EQ_OR_IN = "ORDER BY is only supported when the partition key is restricted by an EQ or an IN.";
    private static final String DECLARED_ORDER = "Ordering by clustered columns must follow the declared order in the PRIMARY KEY";
    private static final Predicate<UntypedResultSet.Row> ALL = row -> true;

    private StorageCompatibilityMode savedMode;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> data()
    {
        return List.of(new Object[]{ Version.GA }, new Object[]{ Version.JA });
    }

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void setMode()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
    }

    @After
    public void restoreMode()
    {
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    @Test
    public void testPartitionKeyTypes() throws Throwable
    {
        testPartitionKeyType("int", "-100", "-1", "0", "5", "70000");
        testPartitionKeyType("bigint", "-5000000000", "-1", "0", "5", "5000000000");
        testPartitionKeyType("text", "'B'", "'a'", "'ab'", "'b'", "'é'");
        testPartitionKeyType("timestamp", "'1969-12-31'", "'1970-01-01'", "'2026-01-01'", "'2026-01-02'", "'2026-01-03'");
        testPartitionKeyType("uuid", "00000000-0000-4000-8080-808080808080", "a4a70900-24e1-41df-8924-001ff3591711",
                             "a4a70900-24e1-41df-8924-001ff3591712", "f4a70900-24e1-41df-8924-001ff3591712",
                             "a4a70900-24e1-11df-8924-001ff3591711");
    }

    private void testPartitionKeyType(String type, String... values) throws Throwable
    {
        createTable("CREATE TABLE %s (id " + type + " PRIMARY KEY, category int)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(id) USING 'sai'");
        createIndex("CREATE INDEX ON %s(category) USING 'sai'");
        for (int i = 0; i < values.length; i++)
        {
            execute(String.format("INSERT INTO %%s (id, category) VALUES (%s, %d)", values[i], i % 2));
            if (i == 2)
                flush();
        }

        // three of the five tokens, so also one of the three rows of category 0
        long bound = execute("SELECT id FROM %s").stream().mapToLong(row -> token(row, "id")).sorted().toArray()[2];
        beforeAndAfterFlush(() -> {
            checkOrder("id", "", ALL);
            checkOrder("id", "WHERE category = 0", row -> row.getInt("category") == 0);
            checkOrder("id", "WHERE id != " + values[1], row -> !row.getBlob("id").equals(value("id", values[1])));
            checkOrder("id", "WHERE token(id) > " + bound, row -> token(row, "id") > bound);
            checkOrder("id", "WHERE token(id) <= " + bound + " AND category = 0", row -> token(row, "id") <= bound && row.getInt("category") == 0);
        });
    }

    private ByteBuffer value(String column, String literal)
    {
        return execute("SELECT " + column + " FROM %s WHERE " + column + " = " + literal).iterator().next().getBlob(column);
    }

    private long token(UntypedResultSet.Row row, String column)
    {
        return (long) getCurrentColumnFamilyStore().getPartitioner().getToken(row.getBlob(column)).getTokenValue();
    }

    @Test
    public void testCompositeKey() throws Throwable
    {
        createTable("CREATE TABLE %s (p1 int, p2 int, c1 int, c2 int, dept text, price int, PRIMARY KEY ((p1, p2), c1, c2))");
        disableCompaction();
        for (String column : List.of("p1", "p2", "c1", "c2", "dept"))
            createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");
        for (int i = 0; i < 120; i++)
        {
            execute("INSERT INTO %s (p1, p2, c1, c2, dept, price) VALUES (?, ?, ?, ?, ?, ?)",
                    i % 3, i % 4 - 1, i % 5, i * 37 % 120, i % 4 == 1 ? "y" : "x", i % 7);
            if (i == 60)
                flush();
        }
        execute("DELETE FROM %s WHERE p1 = 0 AND p2 = 0 AND c1 = 1");
        execute("DELETE FROM %s WHERE p1 = 1 AND p2 = 2");
        execute("DELETE FROM %s WHERE p1 = 2 AND p2 = 1 AND c1 = 2 AND c2 > 40");

        beforeAndAfterFlush(() -> {
            for (String column : List.of("p1", "p2", "c1", "c2"))
            {
                checkOrder(column, "", ALL);
                checkOrder(column, "WHERE dept = 'x'", row -> row.getString("dept").equals("x"));
                checkOrder(column, "WHERE c2 > 30 AND c2 <= 90", row -> row.getInt("c2") > 30 && row.getInt("c2") <= 90);
            }
            checkOrder("p2", "WHERE p1 = 1", row -> row.getInt("p1") == 1);
            checkOrder("p1", "WHERE p2 >= 1", row -> row.getInt("p2") >= 1);
            checkOrder("c2", "WHERE p1 = 1 AND p2 = 1", row -> row.getInt("p1") == 1 && row.getInt("p2") == 1);
            checkOrder("c2", "WHERE p1 = 1 AND p2 = 1 AND c1 >= 2",
                       row -> row.getInt("p1") == 1 && row.getInt("p2") == 1 && row.getInt("c1") >= 2);
            checkOrder("c1", "WHERE p1 = 1 AND p2 = 1 AND dept = 'x'",
                       row -> row.getInt("p1") == 1 && row.getInt("p2") == 1 && row.getString("dept").equals("x"));
        });
    }

    @Test
    public void testClusteringTypes() throws Throwable
    {
        for (String order : List.of("ASC", "DESC"))
        {
            testClusteringType(order, "int", "-70000", "-1", "0", "5", "70000");
            testClusteringType(order, "bigint", "-5000000000", "-1", "0", "5", "5000000000");
            testClusteringType(order, "smallint", "-300", "-1", "0", "5", "300");
            testClusteringType(order, "double", "-1.5", "0.0", "0.5", "2.0", "2.5e10");
            testClusteringType(order, "date", "'1969-12-31'", "'1970-01-01'", "'2026-01-01'", "'2026-01-02'", "'2026-01-03'");
            testClusteringType(order, "timeuuid", "00000000-0000-1000-8080-808080808080", "a4a70900-24e1-11df-8924-001ff3591711",
                               "a4a70900-24e1-11df-8924-001ff3591712", "a4a70901-24e1-11df-8924-001ff3591711",
                               "b4a70900-24e1-11df-8924-001ff3591711");
            testClusteringType(order, "text", "''", "'B'", "'a'", "'ab'", "'é'");
            testClusteringType(order, "boolean", "false", "true");
        }
    }

    private void testClusteringType(String order, String type, String... values) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck " + type + ", category int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck " + order + ")");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(ck) USING 'sai'");
        createIndex("CREATE INDEX ON %s(category) USING 'sai'");
        for (int i = 0; i < 40; i++)
        {
            execute(String.format("INSERT INTO %%s (pk, ck, category) VALUES (%d, %s, %d)", i % 9, values[i % values.length], i % 3));
            if (i == 20)
                flush();
        }

        AbstractType<?> valueType = type("ck");
        ByteBuffer bound = value("ck", values[1]);
        beforeAndAfterFlush(() -> {
            checkOrder("ck", "", ALL);
            checkOrder("ck", "WHERE category = 1", row -> row.getInt("category") == 1);
            checkOrder("ck", "WHERE ck >= " + values[1], row -> valueType.compare(row.getBlob("ck"), bound) >= 0);
            checkOrder("ck", "WHERE ck < " + values[1] + " AND category = 1",
                       row -> valueType.compare(row.getBlob("ck"), bound) < 0 && row.getInt("category") == 1);
        });
    }

    /**
     * Reads the rows ordered by a column in both directions, unpaged and paged, with the plans that sort the matches of
     * the WHERE clause and that filter the rows of the ordering index.
     */
    private void checkOrder(String column, String where, Predicate<UntypedResultSet.Row> filter)
    {
        AbstractType<?> type = type(column);
        Comparator<UntypedResultSet.Row> byValue = (a, b) -> type.compare(a.getBlob(column), b.getBlob(column));
        // a table scan gives the primary key order, which a stable sort preserves for ties
        List<UntypedResultSet.Row> rows = execute("SELECT * FROM %s").stream().filter(filter).collect(Collectors.toList());
        assertThat(rows).isNotEmpty();

        for (boolean asc : new boolean[]{ true, false })
        {
            List<UntypedResultSet.Row> sorted = rows.stream().sorted(asc ? byValue : byValue.reversed()).collect(Collectors.toList());
            for (String plan : List.of("", FILTER_THEN_SORT, SORT_THEN_FILTER))
            {
                String query = "SELECT * FROM %s " + where + " ORDER BY " + column + (asc ? " ASC" : " DESC");
                for (int limit : new int[]{ 1, 4, 1000 })
                    checkUnpaged(query + " LIMIT " + limit + plan, column, rows, sorted.subList(0, Math.min(limit, sorted.size())));
                for (int fetchSize : new int[]{ 2, 7 })
                    checkPaged(query + plan, fetchSize, sorted);
                checkPaged(query + " LIMIT 8" + plan, 3, sorted.subList(0, Math.min(8, sorted.size())));
            }
        }
    }

    private AbstractType<?> type(String column)
    {
        return getCurrentColumnFamilyStore().metadata().getColumn(ColumnIdentifier.getInterned(column, true)).type.unwrap();
    }

    private List<ByteBuffer> primaryKey(UntypedResultSet.Row row)
    {
        List<ByteBuffer> key = new ArrayList<>();
        getCurrentColumnFamilyStore().metadata().primaryKeyColumns().forEach(c -> key.add(row.getBlob(c.name.toString())));
        return key;
    }

    /**
     * Rows with equal values can come in any order.
     */
    private void checkUnpaged(String query, String column, List<UntypedResultSet.Row> rows, List<UntypedResultSet.Row> expected)
    {
        List<UntypedResultSet.Row> actual = execute(query).stream().collect(Collectors.toList());
        assertThat(actual).as(query).extracting(row -> row.getBlob(column))
                          .isEqualTo(expected.stream().map(row -> row.getBlob(column)).collect(Collectors.toList()));
        assertThat(actual).as(query).extracting(this::primaryKey).doesNotHaveDuplicates()
                          .isSubsetOf(rows.stream().map(this::primaryKey).collect(Collectors.toList()));
    }

    private void checkPaged(String query, int fetchSize, List<UntypedResultSet.Row> expected)
    {
        try (WithProperties properties = new WithProperties().set(SAI_ENABLE_DEEP_PAGING, true))
        {
            ResultSet result = executeNetWithPaging(query, fetchSize);
            assertThat(result.getAvailableWithoutFetching()).as(query).isEqualTo(Math.min(fetchSize, expected.size()));
            List<List<ByteBuffer>> actual = new ArrayList<>();
            for (Row row : result)
            {
                List<ByteBuffer> key = new ArrayList<>();
                getCurrentColumnFamilyStore().metadata().primaryKeyColumns().forEach(c -> key.add(row.getBytesUnsafe(c.name.toString())));
                actual.add(key);
                assertThat(actual.size()).as(query).isLessThanOrEqualTo(expected.size());
            }
            assertThat(actual).as(query).isEqualTo(expected.stream().map(this::primaryKey).collect(Collectors.toList()));
        }
    }

    /**
     * The pages end within the partitions.
     */
    @Test
    public void testPartitionKeyOfWidePartitions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk text, ck int, category int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        disableCompaction();
        for (String column : List.of("pk", "ck", "category"))
            createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");
        for (int i = 0; i < 90; i++)
        {
            execute("INSERT INTO %s (pk, ck, category) VALUES (?, ?, ?)", "p" + i % 4, i, i % 3);
            if (i == 50)
                flush();
        }
        execute("DELETE FROM %s WHERE pk = 'p1' AND ck > 20 AND ck < 40");
        execute("DELETE FROM %s WHERE pk = 'p2'");

        beforeAndAfterFlush(() -> {
            checkOrder("pk", "", ALL);
            checkOrder("pk", "WHERE category = 1", row -> row.getInt("category") == 1);
            checkOrder("pk", "WHERE pk > 'p0' AND ck < 60", row -> !row.getString("pk").equals("p0") && row.getInt("ck") < 60);
        });
    }

    @Test
    public void testDeletedAndExpiredRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(pk) USING 'sai'");
        createIndex("CREATE INDEX ON %s(ck) USING 'sai'");
        for (int i = 0; i < 6; i++)
            execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, 0)", i, 10 - i);
        flush();
        execute("DELETE FROM %s WHERE pk = 0");
        execute("DELETE FROM %s WHERE pk = 5 AND ck = 5");
        execute("DELETE FROM %s WHERE pk = 9 AND ck = 9");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 7, 1)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (8, 8, 1) USING TTL 1");
        Thread.sleep(2100);

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY pk LIMIT 9"), row(0, 7), row(1, 9), row(2, 8), row(3, 7), row(4, 6));
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY pk DESC LIMIT 1"), row(4, 6));
            assertRows(execute("SELECT ck FROM %s ORDER BY ck DESC LIMIT 9"), row(9), row(8), row(7), row(7), row(6));
            assertRows(execute("SELECT pk FROM %s ORDER BY ck LIMIT 1"), row(4));
        });
    }

    @Test
    public void testPartitionsWithOnlyStaticContent() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(pk) USING 'sai'");
        createIndex("CREATE INDEX ON %s(ck) USING 'sai'");
        createIndex("CREATE INDEX ON %s(s) USING 'sai'");
        execute("INSERT INTO %s (pk, s) VALUES (1, 10)");
        execute("INSERT INTO %s (pk, ck, s, v) VALUES (2, 1, 20, 5)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (2, 2, 9)");
        execute("INSERT INTO %s (pk, s) VALUES (3, 30)");
        execute("INSERT INTO %s (pk, ck, v) VALUES (4, 3, 7)");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT pk, ck, s, v FROM %s ORDER BY pk LIMIT 10"),
                       row(1, null, 10, null), row(2, 1, 20, 5), row(2, 2, 20, 9), row(3, null, 30, null), row(4, 3, null, 7));
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY pk DESC LIMIT 2"), row(4, 3), row(3, null));
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY pk, v DESC LIMIT 4"), row(1, null), row(2, 2), row(2, 1), row(3, null));
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY pk DESC, ck DESC LIMIT 4"), row(4, 3), row(3, null), row(2, 2), row(2, 1));
            assertRows(execute("SELECT DISTINCT pk, s FROM %s ORDER BY pk DESC LIMIT 3"), row(4, null), row(3, 30), row(2, 20));
            for (String plan : List.of("", FILTER_THEN_SORT, SORT_THEN_FILTER))
            {
                assertRows(execute("SELECT pk, ck FROM %s WHERE s >= 20 ORDER BY pk LIMIT 10" + plan), row(2, 1), row(2, 2), row(3, null));
                assertRows(execute("SELECT pk, ck FROM %s WHERE s >= 10 ORDER BY ck DESC LIMIT 10" + plan), row(2, 2), row(2, 1));
            }
            assertRows(execute("SELECT pk, ck FROM %s ORDER BY ck LIMIT 10"), row(2, 1), row(2, 2), row(4, 3));
        });

        try (WithProperties properties = new WithProperties().set(SAI_ENABLE_DEEP_PAGING, true))
        {
            // a query within the top-K limit is read in one page
            assertRowsNet(executeNetWithPaging("SELECT ck FROM %s ORDER BY pk DESC LIMIT 2", 1), row(3), row((Object) null));
            assertThatThrownBy(() -> executeNetWithPaging("SELECT ck FROM %s ORDER BY pk", 1))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("Sorted paging by a partition key column doesn't support tables with clustering columns that have or had static columns");
            assertRowsNet(executeNetWithPaging("SELECT ck FROM %s ORDER BY ck", 1), row(1), row(2), row(3));
        }
    }

    @Test
    public void testSeveralColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, price int, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(pk) USING 'sai'");
        createIndex("CREATE INDEX ON %s(ck) USING 'sai'");
        int[][] rows = { { 1, 1, 5 }, { 1, 2, 9 }, { 1, 3, 7 }, { 2, 1, 6 }, { 2, 2, 8 }, { 3, 3, 1 } };
        for (int[] row : rows)
            execute("INSERT INTO %s (pk, ck, price) VALUES (?, ?, ?)", row[0], row[1], row[2]);
        execute("INSERT INTO %s (pk, ck) VALUES (2, 3)");

        beforeAndAfterFlush(() -> {
            assertPrices("ORDER BY pk ASC, price DESC", 9, 7, 5, 8, 6, null, 1);
            assertPrices("ORDER BY pk DESC, price ASC", 1, 6, 8, null, 5, 7, 9);
            assertPrices("ORDER BY pk, ck", 5, 9, 7, 6, 8, null, 1);
            assertPrices("ORDER BY pk, price DESC PER PARTITION LIMIT 1", 9, 8, 1);
            assertPrices("ORDER BY pk, price DESC PER PARTITION LIMIT 2", 9, 7, 8, 6, 1);
            assertPrices("ORDER BY ck ASC, price DESC", 6, 5, 9, 8, 7, 1, null);
            assertPrices("ORDER BY ck DESC, price ASC", 1, 7, null, 8, 9, 5, 6);
            assertPrices("ORDER BY ck DESC, price ASC PER PARTITION LIMIT 1", 1, 7, null);
            assertPrices("WHERE pk = 1 ORDER BY ck, price", 5, 9, 7);
        });
    }

    private void assertPrices(String query, Integer... expected) throws Throwable
    {
        Object[][] rows = new Object[expected.length][];
        for (int i = 0; i < rows.length; i++)
            rows[i] = row(expected[i]);
        for (int limit = 1; limit <= rows.length + 1; limit++)
            assertRows(execute("SELECT price FROM %s " + query + " LIMIT " + limit), Arrays.copyOf(rows, Math.min(limit, rows.length)));
    }

    /**
     * An ORDER BY that an index serves needs a LIMIT, so these queries are read in clustering order.
     */
    @Test
    public void testClusteringOrderWithIndexes() throws Throwable
    {
        createClusteringOrderTable();
        for (String column : List.of("c1", "c2", "a"))
            createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = 1 ORDER BY c1 DESC"), row(2, 1), row(2, 2), row(1, 1), row(1, 2));
            assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = 1 ORDER BY c1 ASC, c2 DESC"), row(1, 2), row(1, 1), row(2, 2), row(2, 1));
            assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = 1 AND c1 >= 2 ORDER BY c1 DESC, c2 ASC"), row(2, 1), row(2, 2));
            assertRows(execute("SELECT c2 FROM %s WHERE pk = 1 AND c1 = 1 ORDER BY c2 DESC"), row(2), row(1));
            assertRows(execute("SELECT c2 FROM %s WHERE pk = 1 AND c1 = 1 ORDER BY c2 ASC"), row(1), row(2));
            assertRows(execute("SELECT pk, c1, c2 FROM %s WHERE pk IN (1, 2) ORDER BY c1 ASC, c2 DESC"),
                       row(1, 1, 2), row(1, 1, 1), row(2, 1, 1), row(1, 2, 2), row(1, 2, 1));
            assertRowsNet(executeNetWithPaging("SELECT c1, c2 FROM %s WHERE pk = 1 ORDER BY c1 DESC", 1), row(2, 1), row(2, 2), row(1, 1), row(1, 2));

            // b has no index, so none serves the disjunction
            assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = 1 AND (a = 1 OR b = 0) ORDER BY c1 DESC ALLOW FILTERING"), row(2, 1), row(1, 1), row(1, 2));
            assertRows(execute("SELECT pk, c1, c2 FROM %s WHERE pk IN (1, 2) AND (a = 1 OR b = 0) ORDER BY c1 DESC ALLOW FILTERING"),
                       row(1, 2, 1), row(1, 1, 1), row(1, 1, 2), row(2, 1, 1));
        });
    }

    /**
     * A legacy index doesn't serve disjunctions, so the read filters the rows in clustering order.
     */
    @Test
    public void testClusteringOrderWithLegacyIndexUnderOr() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, a int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(a) USING 'legacy_local_table'");
        createIndex("CREATE INDEX ON %s(ck) USING 'sai'");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (pk, ck, a) VALUES (1, ?, ?)", i, i);

        beforeAndAfterFlush(() -> assertRows(execute("SELECT ck FROM %s WHERE pk = 1 AND (a = 1 OR a = 2) ORDER BY ck DESC ALLOW FILTERING"),
                                             row(2), row(1)));
    }

    /**
     * Queries that the clustering order can't serve are refused until an index can order the rows.
     */
    @Test
    public void testOrderFromIndex() throws Throwable
    {
        createClusteringOrderTable();
        createIndex("CREATE INDEX ON %s(a) USING 'sai'");

        assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = 1 ORDER BY c1 DESC"), row(2, 1), row(2, 2), row(1, 1), row(1, 2));
        assertInvalidMessage(ONLY_EQ_OR_IN, "SELECT * FROM %s ORDER BY c1 LIMIT 5");
        assertInvalidMessage(SelectStatement.ORDER_BY_WITH_INDEX_MESSAGE, "SELECT * FROM %s WHERE a = 1 ORDER BY c1 DESC LIMIT 1");
        assertInvalidMessage(SelectStatement.ORDER_BY_WITH_INDEX_MESSAGE, "SELECT * FROM %s WHERE pk = 1 AND a = 2 ORDER BY c1 LIMIT 5");
        assertInvalidMessage(SelectStatement.ORDER_BY_WITH_INDEX_MESSAGE, "SELECT * FROM %s WHERE pk IN (1, 2) AND a = 1 ORDER BY c1 LIMIT 1");
        assertInvalidMessage(DECLARED_ORDER, "SELECT * FROM %s WHERE pk = 1 ORDER BY c2, c1 DESC LIMIT 5");
        assertInvalidMessage("Unsupported order by relation", "SELECT * FROM %s WHERE pk = 1 ORDER BY c1, c2 LIMIT 5");
        assertInvalidMessage(String.format(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_INDEX_MESSAGE, "pk"), "SELECT * FROM %s ORDER BY pk DESC LIMIT 1");
        assertInvalidMessage(String.format(StatementRestrictions.MULTI_COLUMN_ORDERING_REQUIRES_INDEX_MESSAGE, "c1"), "SELECT * FROM %s ORDER BY c1, a LIMIT 1");

        for (String column : List.of("pk", "c1", "c2", "b"))
            createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");

        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = 1 ORDER BY c1 DESC"), row(2, 1), row(2, 2), row(1, 1), row(1, 2));
            assertRows(execute("SELECT c1 FROM %s ORDER BY c1 LIMIT 5"), row(1), row(1), row(1), row(2), row(2));
            assertRows(execute("SELECT c1, c2 FROM %s WHERE a = 1 ORDER BY c1 DESC LIMIT 1"), row(2, 1));
            assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = 1 AND a = 2 ORDER BY c1 LIMIT 5"), row(1, 2), row(2, 2));
            assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = 1 ORDER BY c2, c1 DESC LIMIT 5"), row(2, 1), row(1, 1), row(2, 2), row(1, 2));
            assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = 1 ORDER BY c1, c2 LIMIT 5"), row(1, 1), row(1, 2), row(2, 1), row(2, 2));
            assertRows(execute("SELECT pk FROM %s ORDER BY pk DESC LIMIT 1"), row(2));
            // the markers keep their positions
            assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = ? AND (a = ? OR b = ?) ORDER BY c1 DESC LIMIT ?", 1, 1, 7, 1), row(2, 1));
            assertRows(execute("SELECT c1, c2 FROM %s WHERE pk = ? AND a = ? AND b >= ? ORDER BY c1 LIMIT ?", 1, 2, 0, 5), row(1, 2), row(2, 2));
        });

        for (String query : List.of("WHERE pk = 1 ORDER BY c2", "ORDER BY c1"))
            assertInvalidMessage("SAI based ORDER BY clause requires a LIMIT", "SELECT * FROM %s " + query);
        for (String query : List.of("ORDER BY c2", "AND a = 1 ORDER BY c1", "ORDER BY pk"))
            assertInvalidMessage(StatementRestrictions.INDEX_WITH_IN_ON_PK_MESSAGE, "SELECT * FROM %s WHERE pk IN (1, 2) " + query + " LIMIT 1");
        assertInvalidMessage("Column c2 cannot appear more than once in ORDER BY", "SELECT * FROM %s WHERE pk = 1 ORDER BY c2, c2 LIMIT 1");
    }

    /**
     * The slices of the query apply the restriction on the column without an index.
     */
    @Test
    public void testRestrictedClusteringColumnWithoutIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (p1 int, p2 int, c1 int, c2 int, PRIMARY KEY ((p1, p2), c1, c2))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(c2) USING 'sai'");
        for (int i = 0; i < 60; i++)
        {
            execute("INSERT INTO %s (p1, p2, c1, c2) VALUES (1, ?, ?, ?)", i % 2, i % 5, i * 37 % 60);
            if (i == 30)
                flush();
        }

        beforeAndAfterFlush(() -> {
            checkOrder("c2", "WHERE p1 = 1 AND p2 = 1 AND c1 >= 2", row -> row.getInt("p2") == 1 && row.getInt("c1") >= 2);
            checkOrder("c2", "WHERE p1 = 1 AND p2 = 1 AND c1 IN (0, 3)", row -> row.getInt("p2") == 1 && row.getInt("c1") % 3 == 0);
        });
    }

    /**
     * The first sstable has the key of the static row of the partition, and the second one that of its row.
     */
    @Test
    public void testDroppedStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (p1 int, p2 int, ck int, s int static, PRIMARY KEY ((p1, p2), ck))");
        disableCompaction();
        for (String column : List.of("p1", "p2", "ck"))
            createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");
        execute("INSERT INTO %s (p1, p2, s) VALUES (1, 1, 1)");
        execute("INSERT INTO %s (p1, p2, s) VALUES (1, 3, 1)");
        flush();
        execute("INSERT INTO %s (p1, p2, ck) VALUES (1, 1, 5)");
        execute("INSERT INTO %s (p1, p2, ck) VALUES (1, 2, 4)");
        flush();
        alterTable("ALTER TABLE %s DROP s");

        for (String plan : List.of("", FILTER_THEN_SORT, SORT_THEN_FILTER))
        {
            assertRows(execute("SELECT ck FROM %s WHERE p1 = 1 ORDER BY ck LIMIT 5" + plan), row(4), row(5));
            assertRows(execute("SELECT p2, ck FROM %s WHERE p1 = 1 ORDER BY p2 LIMIT 5" + plan), row(1, 5), row(2, 4));
        }

        try (WithProperties properties = new WithProperties().set(SAI_ENABLE_DEEP_PAGING, true))
        {
            assertRowsNet(executeNetWithPaging("SELECT ck FROM %s WHERE p1 = 1 ORDER BY ck DESC", 1), row(5), row(4));
            assertThatThrownBy(() -> executeNetWithPaging("SELECT ck FROM %s ORDER BY p2", 1))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("have or had static columns");
        }
    }

    private void createClusteringOrderTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, c1 int, c2 int, a int, b int, PRIMARY KEY (pk, c1, c2)) WITH CLUSTERING ORDER BY (c1 ASC, c2 DESC)");
        disableCompaction();
        int[][] rows = { { 1, 1, 1, 1, 1 }, { 1, 1, 2, 2, 0 }, { 1, 2, 1, 1, 1 }, { 1, 2, 2, 2, 1 }, { 2, 1, 1, 1, 1 } };
        for (int[] row : rows)
            execute("INSERT INTO %s (pk, c1, c2, a, b) VALUES (?, ?, ?, ?, ?)", row[0], row[1], row[2], row[3], row[4]);
    }

    @Test
    public void testInvalidQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (p1 int, p2 decimal, c1 varint, c2 int, c3 inet, s int static, v int, body text, PRIMARY KEY ((p1, p2), c1, c2, c3))");
        for (String column : List.of("p1", "p2", "c1", "c2", "c3", "s"))
            createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");
        createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");

        for (String column : List.of("p1", "c2"))
            for (String nulls : List.of("FIRST", "LAST"))
                assertInvalidMessage("NULLS FIRST and NULLS LAST are not supported on PRIMARY KEY column " + column,
                                     "SELECT * FROM %s ORDER BY " + column + " NULLS " + nulls + " LIMIT 1");
        assertInvalidMessage(String.format(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_INDEX_MESSAGE, "s"), "SELECT * FROM %s ORDER BY s LIMIT 1");
        assertInvalidMessage(String.format(StatementRestrictions.MULTI_COLUMN_ORDERING_REQUIRES_INDEX_MESSAGE, "s"), "SELECT * FROM %s ORDER BY s, v LIMIT 1");
        assertInvalidMessage(String.format(StatementRestrictions.UNSUPPORTED_ORDERING_TYPE_MESSAGE, "p2", "decimal"), "SELECT * FROM %s ORDER BY p2 LIMIT 1");
        assertInvalidMessage(String.format(StatementRestrictions.UNSUPPORTED_ORDERING_TYPE_MESSAGE, "p2", "decimal"), "SELECT * FROM %s ORDER BY p1, p2 LIMIT 1");
        assertInvalidMessage(String.format(StatementRestrictions.MULTI_COLUMN_ORDERING_REQUIRES_INDEX_MESSAGE, "c1"), "SELECT * FROM %s ORDER BY c1, v LIMIT 1");
        for (String orderBy : List.of("c1", "c3", "c2, c1"))
            assertInvalidMessage(ONLY_EQ_OR_IN, "SELECT * FROM %s ORDER BY " + orderBy + " LIMIT 1");
        assertInvalidMessage(StatementRestrictions.INDEX_WITH_IN_ON_PK_MESSAGE, "SELECT * FROM %s WHERE p1 = 1 AND p2 IN (1, 2) ORDER BY p1 LIMIT 1");
        // v has no index
        assertInvalidMessage(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_ALL_RESTRICTED_NON_PARTITION_KEY_COLUMNS_INDEXED_MESSAGE,
                             "SELECT * FROM %s WHERE v = 1 ORDER BY c2 LIMIT 1 ALLOW FILTERING");
    }

    @Test
    public void testAnalyzedIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (pk text, ck text, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(pk) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE INDEX ON %s(ck) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}");
        assertInvalidMessage(String.format(StatementRestrictions.NON_CLUSTER_ORDERING_REQUIRES_INDEX_MESSAGE, "pk"), "SELECT * FROM %s ORDER BY pk LIMIT 1");
        assertInvalidMessage(ONLY_EQ_OR_IN, "SELECT * FROM %s ORDER BY ck LIMIT 1");
    }

    /**
     * The last row of a page, and those after it, can be deleted before the next page is read.
     */
    @Test
    public void testResumeWithinPartitionAfterDeletingCursor() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(pk) USING 'sai'");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", i / 8, i);

        try (WithProperties properties = new WithProperties().set(SAI_ENABLE_DEEP_PAGING, true))
        {
            ResultSet result = executeNetWithPaging("SELECT ck FROM %s ORDER BY pk", 3);
            for (int i = 0; i < 3; i++)
                assertThat(result.one().getInt(0)).isEqualTo(i);
            assertThat(result.getAvailableWithoutFetching()).isZero();
            execute("DELETE FROM %s WHERE pk = 0 AND ck >= 2 AND ck < 5");
            flush();
            assertThat(result.all()).extracting(row -> row.getInt(0)).containsExactly(5, 6, 7, 8, 9);
        }
    }
}
