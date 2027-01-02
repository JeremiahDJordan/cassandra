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
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.QueryInfoTrackerTest;
import org.apache.cassandra.service.StorageProxy;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class OrderByDeepPagingTest extends SAITester
{
    private final WithProperties properties = new WithProperties();
    private StorageCompatibilityMode savedMode;

    @BeforeClass
    public static void startNetwork()
    {
        requireNetwork();
    }

    @Before
    public void enablePaging()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void restoreSettings()
    {
        properties.close();
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    @Test
    public void testMixedIndexesAndMemtables() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.GA);
        createTable("CREATE TABLE %s (pk int, ck int, price int, label text, category int, PRIMARY KEY (pk, ck)) " +
                    "WITH CLUSTERING ORDER BY (ck DESC)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        createIndex("CREATE INDEX ON %s(label) USING 'sai'");
        createIndex("CREATE INDEX ON %s(category) USING 'sai'");

        for (int i = 0; i < 2203; i++)
        {
            if (i == 1400 || i == 2100)
            {
                flush();
                SAIUtil.setCurrentVersion(Version.JA);
            }
            int price = i % 5 == 0 ? i - 1100 : 10;
            execute("INSERT INTO %s (pk, ck, price, label, category) VALUES (?, ?, ?, ?, ?)",
                    i % 37, i, price, i % 3 == 0 ? "a" + i : "same", i % 43);
        }
        for (int i = 0; i < 2203; i += 101)
            execute("UPDATE %s SET price = ?, label = 'updated' WHERE pk = ? AND ck = ?", -i, i % 37, i);
        for (int i = 0; i < 2203; i += 157)
            execute("DELETE FROM %s WHERE pk = ? AND ck = ?", i % 37, i);
        execute("DELETE FROM %s WHERE pk = 3 AND ck > 1600");

        // A table scan gives token, partition and clustering order, which a stable sort preserves for ties.
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        execute("SELECT pk, ck, price, label, category FROM %s").forEach(rows::add);
        for (boolean asc : new boolean[]{ true, false })
        {
            checkPages(rows, "price", asc, 50, 0, "", "");
            checkPages(rows, "price", asc, 100, 1500, "WHERE price >= 10 ", "");
            checkPages(rows, "label", asc, 100, 1500, "", "");
            checkPages(rows, "label", asc, 50, 0, "WHERE price >= 10 ", SORT_THEN_FILTER);
            checkPages(rows, "price", asc, 7, 1500, "WHERE category = 1 ", FILTER_THEN_SORT);
            checkPages(rows, "label", asc, 32, 0, "WHERE category = 1 ", FILTER_THEN_SORT);
        }
    }

    private void checkPages(List<UntypedResultSet.Row> rows, String column, boolean asc, int fetchSize, int limit,
                            String where, String plan)
    {
        Comparator<UntypedResultSet.Row> byValue = column.equals("price")
                                                  ? Comparator.comparingInt(r -> r.getInt("price"))
                                                  : Comparator.comparing(r -> r.getString("label"));
        List<Integer> expected = new ArrayList<>();
        rows.stream().filter(r -> where.isEmpty() || (where.contains("price") ? r.getInt("price") >= 10 : r.getInt("category") == 1))
            .sorted(asc ? byValue : byValue.reversed())
            .limit(limit == 0 ? rows.size() : limit)
            .forEach(r -> expected.add(r.getInt("ck")));

        String query = "SELECT ck FROM %s " + where + "ORDER BY " + column + (asc ? " ASC" : " DESC")
                       + (limit == 0 ? "" : " LIMIT " + limit)
                       + plan;
        assertPages(query, fetchSize, expected);
    }

    @Test
    public void testPatterns() throws Throwable
    {
        String unindexed = createTable("CREATE TABLE %s (pk int, ck int, label text, category int, PRIMARY KEY (pk, ck))");
        String indexed = createTable("CREATE TABLE %s (pk int, ck int, label text, category int, PRIMARY KEY (pk, ck))");
        disableCompaction();
        Random random = new Random(3);
        for (int i = 0; i < 4000; i++)
        {
            // the strings share long starts, and the same ones are in all segments
            String label = "shared/start/" + Integer.toString(random.nextInt(2000) + 4000, 5) + (i % 3 == 0 ? "/shared" : "/end");
            for (String table : new String[]{ unindexed, indexed })
                execute("INSERT INTO " + KEYSPACE + '.' + table + " (pk, ck, label, category) VALUES (?, ?, ?, ?)", i % 37, i, label, i % 3);
            if (i == 1999)
                flush();
        }
        flush();
        SegmentBuilder.updateLastValidSegmentRowId(900);
        createIndex("CREATE INDEX ON %s(label) USING 'sai'");
        createIndex("CREATE INDEX ON %s(category) USING 'sai'");
        SegmentBuilder.updateLastValidSegmentRowId(-1);

        for (String pattern : new String[]{ "label LIKE '%%12%%'", "label LIKE 'shared/%%4/end'", "label LIKE 'shared/start/1_2%%'",
                                            "label FUZZY 'shared/start/112200/end'~1", "label FUZZY 'shared/start/112200/end'~2", "label REGEX '.*(11|33)2+/.*'" })
        {
            checkPatternPages(unindexed, pattern, "");
            checkPatternPages(unindexed, pattern + " AND category = 1", SORT_THEN_FILTER);
        }
    }

    private void checkPatternPages(String unindexed, String where, String plan) throws Throwable
    {
        List<UntypedResultSet.Row> rows = new ArrayList<>();
        execute("SELECT ck, label FROM " + KEYSPACE + '.' + unindexed + " WHERE " + where + " ALLOW FILTERING").forEach(rows::add);
        assertThat(rows).as(where).isNotEmpty();
        Comparator<UntypedResultSet.Row> byLabel = Comparator.comparing(row -> row.getString("label"));
        for (boolean asc : new boolean[]{ true, false })
        {
            // a stable sort keeps the order of the keys for the same label
            List<Integer> expected = rows.stream().sorted(asc ? byLabel : byLabel.reversed()).map(row -> row.getInt("ck")).collect(Collectors.toList());
            for (int fetchSize : new int[]{ 3, 100 })
                assertPages("SELECT ck FROM %s WHERE " + where + " ORDER BY label " + (asc ? "ASC" : "DESC") + " LIMIT 300" + plan,
                            fetchSize, expected.subList(0, Math.min(expected.size(), 300)));
        }
    }

    private TableQueryMetrics.PerTable perTableMetrics()
    {
        return StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                        .queryMetrics()
                                        .perTableMetrics.get(TableQueryMetrics.QueryKind.ALL);
    }

    private void assertPages(String query, int fetchSize, List<Integer> expected)
    {
        TableQueryMetrics.PerTable.QueryPlanMetrics plans = perTableMetrics().queryPlanMetrics;
        long filterThenSort = plans.filterThenSortQueriesCompleted.getCount();
        long sortThenFilter = plans.sortThenFilterQueriesCompleted.getCount();

        assertPages(query, executeNetWithPaging(query, fetchSize), fetchSize, expected);

        if (query.contains(FILTER_THEN_SORT))
        {
            assertThat(plans.filterThenSortQueriesCompleted.getCount() - filterThenSort).as(query).isPositive();
            assertThat(plans.sortThenFilterQueriesCompleted.getCount()).as(query).isEqualTo(sortThenFilter);
        }
    }

    private static void assertPages(String query, ResultSet result, int fetchSize, List<Integer> expected)
    {
        assertThat(result.getAvailableWithoutFetching()).as(query).isEqualTo(Math.min(fetchSize, expected.size()));
        List<Integer> actual = new ArrayList<>();
        for (Row row : result)
        {
            actual.add(row.getInt("ck"));
            assertThat(actual.size()).as(query).isLessThanOrEqualTo(expected.size());
        }
        assertThat(actual).as(query).isEqualTo(expected);
    }

    @Test
    public void testResumeAfterDeletingCursorAndChangingFetchSize() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, price int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        for (int i = 0; i < 2107; i++)
            execute("INSERT INTO %s (pk, ck, price) VALUES (1, ?, 10)", i);

        String query = "SELECT ck FROM %s ORDER BY price";
        // it is read in parts of 1,000 rows
        ResultSet large = executeNetWithPaging(query + " DESC LIMIT 1500", 4096);
        assertThat(large.getAvailableWithoutFetching()).isEqualTo(1500);
        for (int i = 0; i < 1500; i++)
            assertThat(large.one().getInt(0)).isEqualTo(i);
        assertThat(large.isExhausted()).isTrue();

        ResultSet first = executeNetWithPaging(query, 7);
        assertThat(first.getAvailableWithoutFetching()).isEqualTo(7);
        com.datastax.driver.core.PagingState state = first.getExecutionInfo().getPagingState();
        assertThat(state).isNotNull();
        for (int i = 0; i < 7; i++)
            assertThat(first.one().getInt(0)).isEqualTo(i);
        flush();
        execute("DELETE FROM %s WHERE pk = 1 AND ck = 6");
        execute("DELETE FROM %s WHERE pk = 1 AND ck = 9");
        execute("UPDATE %s SET price = 5 WHERE pk = 1 AND ck = 7");
        execute("UPDATE %s SET price = 15 WHERE pk = 1 AND ck = 8");

        ResultSet rest = sessionNet().execute(new SimpleStatement(formatQuery(query)).setFetchSize(100).setPagingState(state));
        for (int i = 10; i < 2107; i++)
            assertThat(rest.one().getInt(0)).isEqualTo(i);
        assertThat(rest.one().getInt(0)).isEqualTo(8);
        assertThat(rest.isExhausted()).isTrue();
    }

    @Test
    public void testPagingStateRoundTrip() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c))");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        for (int i = 0; i < 17; i++)
            execute("INSERT INTO %s (k, c, v) VALUES (0, ?, 'same')", i);

        String query = "SELECT c FROM %s WHERE k = 0 ORDER BY v DESC LIMIT 13";
        ResultSet first = executeNetWithPaging(query, 7);
        byte[] bytes = first.getExecutionInfo().getPagingStateUnsafe();
        assertThat(bytes).isNotNull();
        PagingState state = PagingState.deserialize(ByteBuffer.wrap(bytes), ProtocolVersion.V4);
        assertThat(state.remaining).isEqualTo(6);
        for (ProtocolVersion version : new ProtocolVersion[]{ ProtocolVersion.V4, ProtocolVersion.V5 })
        {
            byte[] encoded = ByteBufferUtil.getArray(state.serialize(version));
            ResultSet rest = sessionNet().execute(new SimpleStatement(formatQuery(query)).setFetchSize(50).setPagingStateUnsafe(encoded));
            assertThat(rest.all()).extracting(r -> r.getInt(0)).containsExactly(7, 8, 9, 10, 11, 12);
        }
        String asc = formatQuery(query.replace("DESC", "ASC"));
        assertThatThrownBy(() -> sessionNet().execute(new SimpleStatement(asc).setFetchSize(7).setPagingStateUnsafe(bytes)))
        .hasMessageContaining("Invalid paging state for this ORDER BY query");
    }

    @Test
    public void testInvalidPagingStates() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, price int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (pk, ck, price) VALUES (0, ?, ?)", i, i);

        String query = "SELECT ck FROM %s ORDER BY price";
        ResultSet first = executeNetWithPaging(query, 7);
        PagingState state = PagingState.deserialize(ByteBuffer.wrap(first.getExecutionInfo().getPagingStateUnsafe()), ProtocolVersion.V4);

        // one byte of the place has changed
        ByteBuffer changed = ByteBufferUtil.clone(state.partitionKey);
        changed.put(changed.limit() - 1, (byte) (changed.get(changed.limit() - 1) + 1));

        for (ByteBuffer invalid : new ByteBuffer[]{ changed, ByteBufferUtil.EMPTY_BYTE_BUFFER, ByteBufferUtil.bytes(1) })
        {
            byte[] bytes = ByteBufferUtil.getArray(new PagingState(invalid, null, state.remaining, 0).serialize(ProtocolVersion.V4));
            assertThatThrownBy(() -> executeNet(new SimpleStatement(formatQuery(query)).setFetchSize(7).setPagingStateUnsafe(bytes)))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("Invalid paging state for this ORDER BY query");
        }

        // from another order, filter or limit for each partition
        byte[] bytes = first.getExecutionInfo().getPagingStateUnsafe();
        for (String other : new String[]{ query + " DESC", "SELECT ck FROM %s WHERE price > 1 ORDER BY price", "SELECT ck FROM %s WHERE pk = 0 ORDER BY price" })
            assertThatThrownBy(() -> executeNet(new SimpleStatement(formatQuery(other)).setFetchSize(7).setPagingStateUnsafe(bytes)))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("Invalid paging state for this ORDER BY query");
        assertThatThrownBy(() -> executeNet(new SimpleStatement(formatQuery(query + " PER PARTITION LIMIT 2 LIMIT 20")).setFetchSize(7).setPagingStateUnsafe(bytes)))
        .hasMessageContaining("can't be paged");
    }

    @Test
    public void testConditionsWithOtherValuesForEachPage() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, price int, changed timestamp, id timeuuid)");
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        createIndex("CREATE INDEX ON %s(changed) USING 'sai'");
        createIndex("CREATE INDEX ON %s(id) USING 'sai'");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, price, changed, id) VALUES (?, ?, '2020-01-01', minTimeuuid('2020-01-01'))", i, i);
        for (String condition : new String[]{ "changed < currentTimestamp()", "id < now()" })
        {
            ResultSet rows = executeNetWithPaging("SELECT pk FROM %s WHERE " + condition + " ORDER BY price", 3);
            assertThat(rows.all()).as(condition).extracting(row -> row.getInt("pk")).containsExactly(0, 1, 2, 3, 4, 5, 6, 7, 8, 9);
        }
    }

    @Test
    public void testQueryTracker() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, price int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, ck, price) VALUES (?, ?, ?)", i % 2, i, i);
        QueryInfoTrackerTest.TestQueryInfoTracker tracker = new QueryInfoTrackerTest.TestQueryInfoTracker(KEYSPACE);
        StorageProxy.instance.registerQueryTracker(tracker);
        try
        {
            assertThat(executeNet("SELECT ck FROM %s ORDER BY price LIMIT 5").all()).hasSize(5);
            assertThat(tracker.rangeReads.get()).isEqualTo(1);
            assertThat(tracker.replicaPlans.get()).isEqualTo(1);
            assertThat(executeNet("SELECT ck FROM %s WHERE pk = 1 ORDER BY price LIMIT 5").all()).hasSize(5);
            assertThat(tracker.reads.get()).isEqualTo(1);
            assertThat(tracker.replicaPlans.get()).isEqualTo(2);
        }
        finally
        {
            StorageProxy.instance.registerQueryTracker(QueryInfoTracker.NOOP);
        }
    }

    /**
     * A partition and its static cells count once, although its rows aren't next to each other.
     */
    @Test
    public void testMetricsOfReturnedRows() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, price int, name text static, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, ck, price, name) VALUES (?, ?, ?, 'a')", i % 2, i, i);
        TableQueryMetrics.PerTable metrics = StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).queryMetrics().perTableMetrics.get(TableQueryMetrics.QueryKind.ALL);
        assertThat(executeNet("SELECT * FROM %s ORDER BY price LIMIT 10").all()).hasSize(10);
        waitForAssert(() -> assertThat(metrics.totalRowsReturned.getCount()).isEqualTo(10));
        assertThat(metrics.totalPartitionsReturned.getCount()).isEqualTo(2);
        // ten prices and two names
        assertThat(metrics.totalCellsReturned.getCount()).isEqualTo(12);
    }

    @Test
    public void testLongValueAtTheEndOfAPage() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, name text)");
        createIndex("CREATE INDEX ON %s(name) USING 'sai'");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (pk, name) VALUES (?, ?)", i, i + "a".repeat(i == 1 ? 33_000 : 10));
        String query = "SELECT pk FROM %s ORDER BY name";
        assertThat(executeNetWithPaging(query, 3).all()).hasSize(4);
        assertThatThrownBy(() -> executeNetWithPaging(query, 2).all()).isInstanceOf(InvalidQueryException.class).hasMessageContaining("32767");
    }

    @Test
    public void testConsistencyLevels() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, price int)");
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        for (int i = 0; i < 20; i++)
            execute("INSERT INTO %s (pk, price) VALUES (?, ?)", i, i);
        for (ConsistencyLevel level : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.ALL })
        {
            ResultSet rows = executeNet(new SimpleStatement(formatQuery("SELECT pk FROM %s ORDER BY price LIMIT 10")).setConsistencyLevel(com.datastax.driver.core.ConsistencyLevel.valueOf(level.name())));
            assertThat(rows.getExecutionInfo().getWarnings()).isEmpty();
            assertThat(rows.all()).hasSize(10);
        }
    }

    @Test
    public void testPerPartitionLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, price int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        // the first 200 rows of the order are in one partition
        for (int i = 0; i < 300; i++)
            execute("INSERT INTO %s (pk, ck, price) VALUES (?, ?, ?)", i < 200 ? 0 : i % 5, i, i);

        for (int limit : new int[]{ 1, 2, 3, 1000 })
        {
            List<Integer> expected = new ArrayList<>();
            int[] rows = new int[5];
            for (int i = 0; i < 300; i++)
            {
                if (rows[i < 200 ? 0 : i % 5]++ < limit)
                    expected.add(i);
            }
            for (int rowLimit : new int[]{ 4, 7, 1000 })
            {
                ResultSet result = executeNetWithPaging("SELECT ck FROM %s ORDER BY price PER PARTITION LIMIT " + limit + " LIMIT " + rowLimit, 3);
                // all in one page
                assertThat(result.getAvailableWithoutFetching()).isEqualTo(Math.min(rowLimit, expected.size()));
                assertThat(result.all()).extracting(r -> r.getInt(0)).isEqualTo(expected.subList(0, Math.min(rowLimit, expected.size())));
            }
        }
        assertThatThrownBy(() -> executeNetWithPaging("SELECT ck FROM %s ORDER BY price PER PARTITION LIMIT 2", 3)).hasMessageContaining("can't be paged");
    }

    @Test
    public void testNumericTypes() throws Throwable
    {
        testType("smallint", "-300", "0", "5", "300");
        testType("tinyint", "-5", "0", "7", "100");
        testType("date", "'1969-12-31'", "'2026-01-01'", "'2026-01-02'");
        testType("time", "'00:00:00'", "'08:12:54.123'", "'23:59:59'");
        testType("bigint", "-5000000000", "0", "5000000000");
        testType("double", "-1.5", "0.0", "2.5e10");
        testType("timestamp", "'1969-12-31'", "'2026-01-01'", "'2026-01-02'");
        testType("timeuuid", "00000000-0000-1000-8080-808080808080", "a4a70900-24e1-11df-8924-001ff3591711", "a4a70900-24e1-11df-8924-001ff3591712");
    }

    @Test
    public void testLiteralTypes() throws Throwable
    {
        testType("text", "''", "'a'", "'ab'", "'é'");
        testType("blob", "0x", "0x00", "0x0001", "0xff");
        testType("boolean", "false", "true");
    }

    /**
     * Pages rows with equal values within a memtable, within an sstable and spread over them.
     */
    private void testType(String type, String... values) throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (pk int, ck int, v " + type + ", category int, PRIMARY KEY (pk, ck))");
            disableCompaction();
            createIndex("CREATE INDEX ON %s(v) USING 'sai'");
            createIndex("CREATE INDEX ON %s(category) USING 'sai'");
            List<Object[]> writes = new ArrayList<>();
            for (int i = 0; i < 90; i++)
                writes.add(row(i % 4, i, values[i % 7 % values.length], i % 3 == 0 ? 0 : 1));

            for (Object[] write : writes.subList(0, 60))
            {
                insert(write);
                if ((int) write[1] == 29)
                    flush();
            }
            checkType(values);
            flush();
            checkType(values);
            for (Object[] write : writes.subList(60, 90))
                insert(write);
            checkType(values);
        }
    }

    private void insert(Object[] write)
    {
        execute(String.format("INSERT INTO %%s (pk, ck, v, category) VALUES (%s, %s, %s, %s)", write));
    }

    private void checkType(String... values)
    {
        checkRestriction(null, r -> true);
        for (String value : values)
            checkRestriction("v = " + value, r -> values[r.getInt("ck") % 7 % values.length].equals(value));
    }

    private void checkRestriction(String restriction, Predicate<UntypedResultSet.Row> matches)
    {
        AbstractType<?> column = getCurrentColumnFamilyStore().metadata().getColumn(ColumnIdentifier.getInterned("v", true)).type;
        Comparator<UntypedResultSet.Row> byValue = (a, b) -> column.compare(a.getBlob("v"), b.getBlob("v"));
        for (boolean asc : new boolean[]{ true, false })
        {
            for (String filter : new String[]{ null, "category = 1" })
            {
                List<Integer> expected = new ArrayList<>();
                execute("SELECT ck, v, category FROM %s").stream()
                                                         .filter(r -> matches.test(r) && (filter == null || r.getInt("category") == 1))
                                                         .sorted(asc ? byValue : byValue.reversed())
                                                         .forEach(r -> expected.add(r.getInt("ck")));
                String where = Stream.of(restriction, filter).filter(Objects::nonNull).collect(Collectors.joining(" AND "));
                String query = "SELECT ck FROM %s " + (where.isEmpty() ? "" : "WHERE " + where + ' ') + "ORDER BY v " + (asc ? "ASC" : "DESC");
                assertPages(query + (where.isEmpty() ? "" : SORT_THEN_FILTER), 4, expected);
                if (!where.isEmpty())
                    assertPages(query + FILTER_THEN_SORT, 4, expected);
            }
        }
    }

    @Test
    public void testEqualityOnSortColumn() throws Throwable
    {
        for (Version version : new Version[]{ Version.GA, Version.JA })
        {
            SAIUtil.setCurrentVersion(version);
            createTableWithCompositeKey();
            for (int i = 0; i < 80; i++)
                insertWithCompositeKey(i, i % 4, "l" + i % 4, i % 3 == 0 ? "x" : "y");
            checkEqualityOnSortColumn();
            flush();
            checkEqualityOnSortColumn();

            for (int i = 80; i < 120; i++)
                insertWithCompositeKey(i, i % 4, "l" + i % 4, i % 3 == 0 ? "x" : "y");
            // rows that leave, enter and keep the value
            for (int i = 0; i < 80; i += 5)
                insertWithCompositeKey(i, i % 3, "l" + i % 3, "x");
            execute("DELETE FROM %s WHERE a = 1 AND b = 'b1' AND c = 1");
            checkEqualityOnSortColumn();
        }
    }

    private void createTableWithCompositeKey()
    {
        createTable("CREATE TABLE %s (a int, b text, c int, ck int, price int, label text, dept text, PRIMARY KEY ((a, b), c, ck)) " +
                    "WITH CLUSTERING ORDER BY (c DESC, ck ASC)");
        disableCompaction();
        for (String column : new String[]{ "price", "label", "dept" })
            createIndex("CREATE INDEX ON %s(" + column + ") USING 'sai'");
    }

    private void insertWithCompositeKey(int i, Integer price, String label, String dept)
    {
        execute("INSERT INTO %s (a, b, c, ck, price, label, dept) VALUES (?, ?, ?, ?, ?, ?, ?)", i % 3, "b" + i % 2, i % 5, i, price, label, dept);
    }

    private void checkEqualityOnSortColumn()
    {
        Map<String, Predicate<UntypedResultSet.Row>> filters = new LinkedHashMap<>();
        filters.put("", r -> true);
        filters.put(" AND dept = 'x'", r -> r.getString("dept").equals("x"));
        filters.put(" AND a = 2 AND b = 'b0'", r -> r.getInt("a") == 2 && r.getString("b").equals("b0"));

        for (Map.Entry<String, Predicate<UntypedResultSet.Row>> filter : filters.entrySet())
        {
            List<Integer> expected = new ArrayList<>();
            execute("SELECT * FROM %s").stream()
                                       .filter(r -> r.getInt("price") == 2 && filter.getValue().test(r))
                                       .forEach(r -> expected.add(r.getInt("ck")));
            for (String equality : new String[]{ "price = 2%s ORDER BY price", "label = 'l2'%s ORDER BY label" })
            {
                for (String direction : new String[]{ " ASC", " DESC" })
                {
                    String query = "SELECT ck FROM %s WHERE " + equality.replace("%s", filter.getKey()) + direction;
                    assertPages(query, 2, expected);
                    assertPages(query + SORT_THEN_FILTER, 3, expected);
                    assertPages(query + FILTER_THEN_SORT, 3, expected);
                    assertPages(query + " LIMIT 5", 2, expected.subList(0, Math.min(5, expected.size())));
                }
            }
        }
    }

    /**
     * The ordered scan that replaces filter-then-sort only reads the rows with the value.
     */
    @Test
    public void testSwitchToSortThenFilterKeepsEquality() throws Throwable
    {
        properties.set(SAI_MAX_FILTER_THEN_SORT_KEYS, 2);
        createTableWithCompositeKey();
        for (int i = 0; i < 300; i++)
            insertWithCompositeKey(i, i / 10, "l" + i / 10, i % 2 == 0 ? "x" : "y");

        beforeAndAfterFlush(() -> {
            List<Integer> expected = new ArrayList<>();
            execute("SELECT ck, price, dept FROM %s").stream()
                                                     .filter(r -> r.getInt("price") == 20 && r.getString("dept").equals("x"))
                                                     .forEach(r -> expected.add(r.getInt("ck")));
            for (String restriction : new String[]{ "price = 20 AND dept = 'x' ORDER BY price", "label = 'l20' AND dept = 'x' ORDER BY label" })
            {
                String query = "SELECT ck FROM %s WHERE " + restriction + " DESC" + FILTER_THEN_SORT;
                long keysFetched = perTableMetrics().totalKeysFetched.getCount();
                assertNodeLocalPages(query, 2, expected);
                // 5 matching rows of the 10 with the value, in 3 pages
                assertThat(perTableMetrics().totalKeysFetched.getCount() - keysFetched).as(query).isLessThan(30);
            }
        });
    }

    @Test
    public void testRandomQueries() throws Throwable
    {
        Random random = new Random(20325);
        SAIUtil.setCurrentVersion(Version.GA);
        createTableWithCompositeKey();
        for (int i = 0; i < 400; i++)
        {
            if (i == 150 || i == 300)
            {
                flush();
                SAIUtil.setCurrentVersion(Version.JA);
            }
            // some of them overwrite a row
            int row = random.nextInt(300);
            insertWithCompositeKey(row, random.nextInt(20) == 0 ? null : random.nextInt(8),
                                   random.nextInt(20) == 0 ? null : "l" + random.nextInt(8), "x");
        }

        List<UntypedResultSet.Row> rows = new ArrayList<>();
        execute("SELECT ck, price, label FROM %s").forEach(rows::add);
        String[] plans = { "", FILTER_THEN_SORT, SORT_THEN_FILTER };
        for (int i = 0; i < 100; i++)
        {
            String column = random.nextBoolean() ? "price" : "label";
            Function<UntypedResultSet.Row, String> value = r -> column.equals("price") ? String.valueOf(r.getInt("price"))
                                                                                       : '\'' + r.getString("label") + '\'';
            String low = column.equals("price") ? String.valueOf(random.nextInt(8)) : "'l" + random.nextInt(8) + '\'';
            String high = column.equals("price") ? "6" : "'l6'";
            String restriction;
            Predicate<String> matches;
            switch (random.nextInt(5))
            {
                case 0:
                    restriction = " >= " + low;
                    matches = v -> v.compareTo(low) >= 0;
                    break;
                case 1:
                    restriction = " <= " + low;
                    matches = v -> v.compareTo(low) <= 0;
                    break;
                case 2:
                    restriction = " BETWEEN " + low + " AND " + high;
                    matches = v -> v.compareTo(low) >= 0 && v.compareTo(high) <= 0;
                    break;
                default:
                    restriction = " = " + low;
                    matches = low::equals;
            }
            boolean asc = random.nextBoolean();
            int fetchSize = 1 + random.nextInt(20);
            int limit = random.nextBoolean() ? Integer.MAX_VALUE : fetchSize + 1 + random.nextInt(50);

            // the values have one digit, so they sort as strings
            Comparator<UntypedResultSet.Row> byValue = Comparator.comparing(value);
            List<Integer> expected = new ArrayList<>();
            rows.stream().filter(r -> r.has(column) && matches.test(value.apply(r)))
                         .sorted(asc ? byValue : byValue.reversed())
                         .limit(limit)
                         .forEach(r -> expected.add(r.getInt("ck")));
            String query = "SELECT ck FROM %s WHERE " + column + restriction + " ORDER BY " + column + (asc ? " ASC" : " DESC")
                           + (limit == Integer.MAX_VALUE ? "" : " LIMIT " + limit) + plans[random.nextInt(plans.length)];
            assertPages(query, executeNetWithPaging(query, fetchSize), fetchSize, expected);
        }
    }

    @Test
    public void testFilterThenSortWithoutSortValue() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, price int, category int, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        createIndex("CREATE INDEX ON %s(category) USING 'sai'");
        for (int i = 0; i < 60; i++)
        {
            execute("INSERT INTO %s (pk, ck, price, category) VALUES (?, ?, ?, 1)", i % 3, i, i % 4);
            if (i == 30)
                flush();
        }
        for (int i = 0; i < 60; i += 5)
            execute("DELETE price FROM %s WHERE pk = ? AND ck = ?", i % 3, i);
        for (int i = 1; i < 60; i += 15)
            execute("INSERT INTO %s (pk, ck, price) VALUES (?, ?, blobAsInt(0x))", i % 3, i);

        beforeAndAfterFlush(() -> {
            Comparator<UntypedResultSet.Row> byPrice = Comparator.comparingInt(r -> r.getInt("price"));
            for (boolean asc : new boolean[]{ true, false })
            {
                List<Integer> expected = new ArrayList<>();
                execute("SELECT ck, price FROM %s").stream()
                                                   .filter(r -> r.has("price") && r.getBlob("price").hasRemaining())
                                                   .sorted(asc ? byPrice : byPrice.reversed())
                                                   .forEach(r -> expected.add(r.getInt("ck")));
                assertThat(expected).hasSize(44);
                for (String plan : new String[]{ FILTER_THEN_SORT, SORT_THEN_FILTER })
                    assertPages("SELECT ck FROM %s WHERE category = 1 ORDER BY price " + (asc ? "ASC" : "DESC") + plan, 7, expected);
            }
        });
    }

    @Test
    public void testRestrictedSortColumn() throws Throwable
    {
        Map<String, Predicate<String>> restrictions = new LinkedHashMap<>();
        restrictions.put("label LIKE 'abc%%'", label -> label.startsWith("abc"));
        restrictions.put("label LIKE '%%xyz'", label -> label.endsWith("xyz"));
        restrictions.put("label = 'abc'", label -> label.equals("abc"));
        restrictions.put("label LIKE 'abc'", label -> label.equals("abc"));
        restrictions.put("label > 'abc' AND label < 'xyz'", label -> label.compareTo("abc") > 0 && label.compareTo("xyz") < 0);

        int optimizationLevel = CassandraRelevantProperties.SAI_QUERY_OPT_LEVEL.getInt();
        try
        {
            // keeps the restriction on the ordered scan
            disableQueryOptimization();
            for (Version version : new Version[]{ Version.GA, Version.JA })
            {
                SAIUtil.setCurrentVersion(version);
                createTable("CREATE TABLE %s (pk int, ck int, label text, PRIMARY KEY (pk, ck))");
                disableCompaction();
                createIndex("CREATE INDEX ON %s(label) USING 'sai'");
                String[] labels = { "ab", "abc", "abcxyz", "abd", "abcd", "xyz", "zxyz", "ab%xyz" };
                for (int i = 0; i < 720; i++)
                {
                    // most labels are below or above those that the restrictions select
                    String label = i % 3 == 0 ? labels[i / 3 % labels.length] : (i % 3 == 1 ? "a0" : "zz") + i;
                    execute("INSERT INTO %s (pk, ck, label) VALUES (?, ?, ?)", i % 5, i, label);
                    if (i == 240 || i == 480)
                        flush();
                }

                Comparator<UntypedResultSet.Row> byLabel = Comparator.comparing(r -> r.getString("label"));
                for (Map.Entry<String, Predicate<String>> restriction : restrictions.entrySet())
                {
                    for (boolean asc : new boolean[]{ true, false })
                    {
                        List<Integer> expected = new ArrayList<>();
                        execute("SELECT ck, label FROM %s").stream()
                                                           .filter(r -> restriction.getValue().test(r.getString("label")))
                                                           .sorted(asc ? byLabel : byLabel.reversed())
                                                           .forEach(r -> expected.add(r.getInt("ck")));
                        String query = "SELECT ck FROM %s WHERE " + restriction.getKey() + " ORDER BY label " + (asc ? "ASC" : "DESC");
                        long keysFetched = perTableMetrics().totalKeysFetched.getCount();
                        assertPages(query, 20, expected);
                        assertThat(perTableMetrics().totalKeysFetched.getCount() - keysFetched).as(query).isLessThan(expected.size() + 100);
                    }
                }
            }
        }
        finally
        {
            CassandraRelevantProperties.SAI_QUERY_OPT_LEVEL.setInt(optimizationLevel);
        }
    }

    @Test
    public void testPartitionRestrictions() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, price int, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        for (int i = 0; i < 2300; i++)
        {
            execute("INSERT INTO %s (pk, ck, price) VALUES (?, ?, ?)", i % 2, i, i % 3);
            if (i == 1200)
                flush();
        }

        List<Integer> clusterings = new ArrayList<>();
        for (int ck = 1; ck < 2300; ck += 6)
            clusterings.add(ck);
        Comparator<UntypedResultSet.Row> byPrice = Comparator.comparingInt(r -> r.getInt("price"));
        for (boolean in : new boolean[]{ false, true })
        {
            for (boolean asc : new boolean[]{ true, false })
            {
                List<Integer> expected = new ArrayList<>();
                execute("SELECT ck, pk, price FROM %s").stream()
                                                       .filter(r -> r.getInt("pk") == 1 && (!in || clusterings.contains(r.getInt("ck"))))
                                                       .sorted(asc ? byPrice : byPrice.reversed())
                                                       .forEach(r -> expected.add(r.getInt("ck")));
                String restriction = in ? " AND ck IN " + clusterings.toString().replace('[', '(').replace(']', ')') : "";
                String query = "SELECT ck FROM %s WHERE pk = 1" + restriction + " ORDER BY price " + (asc ? "ASC" : "DESC");
                assertPages(query, 100, expected);
                assertNodeLocalPages(query, 100, expected);
            }
        }
    }

    private void assertNodeLocalPages(String query, int fetchSize, List<Integer> expected)
    {
        List<Integer> actual = new ArrayList<>();
        PagingState state = null;
        do
        {
            QueryOptions options = QueryOptions.create(ConsistencyLevel.NODE_LOCAL, Collections.emptyList(), false,
                                                       PageSize.inRows(fetchSize), state, null, ProtocolVersion.CURRENT, KEYSPACE);
            ResultMessage.Rows page = (ResultMessage.Rows) parseStatement(query).executeLocally(QueryState.forInternalCalls(), options);
            assertThat(page.result.size()).as(query).isLessThanOrEqualTo(fetchSize);
            UntypedResultSet.create(page.result).forEach(r -> actual.add(r.getInt("ck")));
            state = page.result.metadata.getPagingState();
        }
        while (state != null && actual.size() <= expected.size());
        assertThat(actual).as(query).isEqualTo(expected);
    }

    @Test
    public void testTableWithoutClusteringColumns() throws Throwable
    {
        createTable("CREATE TABLE %s (ck int PRIMARY KEY, price int)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        for (int i = 0; i < 100; i++)
        {
            execute("INSERT INTO %s (ck, price) VALUES (?, ?)", i, i % 3);
            if (i == 60)
                flush();
        }

        Comparator<UntypedResultSet.Row> byPrice = Comparator.comparingInt(r -> r.getInt("price"));
        for (boolean asc : new boolean[]{ true, false })
        {
            List<Integer> expected = new ArrayList<>();
            execute("SELECT ck, price FROM %s").stream()
                                               .sorted(asc ? byPrice : byPrice.reversed())
                                               .forEach(r -> expected.add(r.getInt("ck")));
            assertPages("SELECT ck FROM %s ORDER BY price " + (asc ? "ASC" : "DESC"), 7, expected);
        }
    }

    @Test
    public void testLimitGuards() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, price int, body text, v vector<float, 2>)");
        createIndex("CREATE INDEX ON %s(price) USING 'sai'");
        createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
        createIndex("CREATE INDEX ON %s(v) USING 'sai'");
        String query = "SELECT pk FROM %s ORDER BY price LIMIT 1500";
        assertThatThrownBy(() -> executeNetWithPaging(query + " OFFSET 2", 50)).hasMessageContaining("Top-K queries cannot be run with an offset. Offset was set to 2.");
        for (String ordering : new String[]{ "body BM25 OF 'term'", "v ANN OF [1, 0]" })
            assertThatThrownBy(() -> executeNetWithPaging("SELECT pk FROM %s ORDER BY " + ordering + " LIMIT 1500", 50))
            .hasMessageContaining("requires a LIMIT");
    }
}
