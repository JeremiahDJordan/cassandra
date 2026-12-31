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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.Date;
import java.util.List;
import java.util.Set;
import java.util.function.DoubleSupplier;
import java.util.function.Function;
import java.util.function.Predicate;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.V10LiteralIndexSearcher;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.index.sai.plan.Plan;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_QUERY_PLAN_METRICS_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Behavioral tests for filtered scalar and numeric ORDER BY queries on SAI format JA.
 */
public class FormatJAFilteredOrderByTest extends SAITester
{
    private final WithProperties properties = new WithProperties();
    protected StorageCompatibilityMode savedMode;

    @BeforeClass
    public static void startNetwork()
    {
        requireNetwork();
    }

    @Before
    public void setUpJA()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
    }

    @After
    public void restoreDefaults()
    {
        properties.close();
        SegmentBuilder.updateLastValidSegmentRowId(-1L);
        SAIUtil.resetCurrentVersion();
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
    }

    private TableQueryMetrics.PerTable perTableMetrics()
    {
        return StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore())
                                        .queryMetrics()
                                        .perTableMetrics.get(TableQueryMetrics.QueryKind.ALL);
    }

    @Test
    public void testFilteredNumericAndLiteralOrderByParity() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, tag text, tags set<text>, votes int, views bigint, " +
                    "created timestamp, title text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(tags) USING 'sai'");
        createIndex("CREATE INDEX ON %s(votes) USING 'sai'");
        createIndex("CREATE INDEX ON %s(views) USING 'sai'");
        createIndex("CREATE INDEX ON %s(created) USING 'sai'");
        createIndex("CREATE INDEX ON %s(title) USING 'sai'");

        long baseTs = 1_700_000_000_000L;
        int totalRows = 2400;
        for (int i = 0; i < totalRows; i++)
        {
            // Cover singletons, inline lists (10..50 duplicates), and external multi-block postings (>256 duplicates).
            String tag = i % 500 == 0 ? "rare" : (i % 25 == 0 ? "hot" : "t" + (i % 40));
            String setTagA = i % 30 == 0 ? "java" : "other" + (i % 20);
            String setTagB = i % 40 == 0 ? "cassandra" : "misc" + (i % 20);
            // Anti-correlate votes with created so high-vote rows sit in older timestamps.
            int votes = i % 5 == 0 ? 0 : (totalRows - i) / (i % 7 == 0 ? 20 : 1);
            long views = (i % 6 == 0) ? 100L : (long) (i * 17 % 997) * 1000L;
            Date created = new Date(baseTs + (long) i * 1000L);
            String title = i % 6 == 0 ? "common_title" : String.format("title_%04d", (i * 37) % 1200);

            execute("INSERT INTO %s (pk, ck, tag, tags, votes, views, created, title) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    i % 60, i, tag, Set.of(setTagA, setTagB), votes, views, created, title);
            if (i == 900 || i == 1800)
                flush();
        }

        // Overlapping SSTables + live memtable
        verifyFilteredOrderByParity();

        // Flushed overlapping SSTables
        flush();
        verifyFilteredOrderByParity();

        // Single merged SSTable
        enableCompaction();
        FormatJAParityTest.compactWithMode(this, savedMode);
        verifyFilteredOrderByParity();
    }

    private void verifyFilteredOrderByParity() throws Throwable
    {
        List<UntypedResultSet.Row> allRows = new ArrayList<>();
        execute("SELECT pk, ck, tag, tags, votes, views, created, title FROM %s").forEach(allRows::add);

        for (boolean asc : new boolean[]{ true, false })
        {
            String dir = asc ? "ASC" : "DESC";
            checkFilteredOrder(allRows, "WHERE tag = 'hot'", r -> "hot".equals(r.getString("tag")),
                               "votes", r -> r.getInt("votes"), dir, 15);
            checkFilteredOrder(allRows, "WHERE tag = 'rare'", r -> "rare".equals(r.getString("tag")),
                               "votes", r -> r.getInt("votes"), dir, 10);
            checkFilteredOrder(allRows, "WHERE tags CONTAINS 'java'", r -> r.getSet("tags", UTF8Type.instance).contains("java"),
                               "views", r -> r.getLong("views"), dir, 15);
            checkFilteredOrder(allRows, "WHERE tags CONTAINS 'java' OR tags CONTAINS 'cassandra'",
                               r -> {
                                   Set<String> t = r.getSet("tags", UTF8Type.instance);
                                   return t.contains("java") || t.contains("cassandra");
                               },
                               "created", r -> r.getTimestamp("created"), dir, 20);
            checkFilteredOrder(allRows, "WHERE votes >= 1800", r -> r.getInt("votes") >= 1800,
                               "created", r -> r.getTimestamp("created"), dir, 15);
            checkFilteredOrder(allRows, "WHERE tag = 'hot'", r -> "hot".equals(r.getString("tag")),
                               "title", r -> r.getString("title"), dir, 15);
        }
    }

    private <T extends Comparable<? super T>> void checkFilteredOrder(List<UntypedResultSet.Row> allRows,
                                                                      String where,
                                                                      Predicate<UntypedResultSet.Row> predicate,
                                                                      String orderCol,
                                                                      Function<UntypedResultSet.Row, T> valueExtractor,
                                                                      String dir,
                                                                      int limit)
    {
        checkFilteredOrder(allRows, "pk, ck, tag, tags, votes, views, created, title", where, predicate, orderCol, valueExtractor, dir, limit);
    }

    private <T extends Comparable<? super T>> void checkFilteredOrder(List<UntypedResultSet.Row> allRows,
                                                                      String selectColumns,
                                                                      String where,
                                                                      Predicate<UntypedResultSet.Row> predicate,
                                                                      String orderCol,
                                                                      Function<UntypedResultSet.Row, T> valueExtractor,
                                                                      String dir,
                                                                      int limit)
    {
        Comparator<T> effectiveCmp = "ASC".equals(dir) ? Comparator.naturalOrder() : Comparator.reverseOrder();
        List<T> expectedValues = new ArrayList<>();
        allRows.stream()
               .filter(predicate)
               .map(valueExtractor)
               .sorted(effectiveCmp)
               .limit(limit)
               .forEach(expectedValues::add);
        assertThat(expectedValues).as("Expected non-empty matches for %s", where).isNotEmpty();

        for (String plan : new String[]{ "", FILTER_THEN_SORT, SORT_THEN_FILTER })
        {
            String query = "SELECT " + selectColumns + " FROM %s "
                           + where + " ORDER BY " + orderCol + ' ' + dir + " LIMIT " + limit + plan;
            UntypedResultSet rs = execute(query);
            List<T> actualValues = new ArrayList<>();
            for (UntypedResultSet.Row row : rs)
            {
                assertThat(predicate.test(row)).as(query).isTrue();
                actualValues.add(valueExtractor.apply(row));
            }
            assertThat(actualValues).as(query).isEqualTo(expectedValues);
        }
    }

    @Test
    public void testCrossSSTableUpdatesAndDeletes() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, votes int, title text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(votes) USING 'sai'");
        createIndex("CREATE INDEX ON %s(title) USING 'sai'");

        // SSTable 1 writes the filter column and initial sort values.
        for (int pk = 0; pk < 600; pk++)
        {
            String tag = pk % 4 == 0 ? "hot" : "cold";
            execute("INSERT INTO %s (pk, tag, votes, title) VALUES (?, ?, ?, ?)",
                    pk, tag, pk % 50, String.format("s_%04d", pk));
        }
        // Also write rows with only the sort column in SSTable 1; the filter tag arrives in SSTable 2.
        for (int pk = 600; pk < 700; pk++)
            execute("INSERT INTO %s (pk, votes, title) VALUES (?, ?, ?)", pk, 1000 + pk, String.format("a_%04d", pk));
        flush();

        // SSTable 2 updates sort columns in both directions, removes sort cells, deletes rows, and adds tags.
        for (int pk = 0; pk < 600; pk += 12)
            execute("UPDATE %s SET votes = ?, title = ? WHERE pk = ?", 2000 - pk, String.format("z_%04d", pk), pk);
        for (int pk = 4; pk < 600; pk += 20)
            execute("UPDATE %s SET votes = ?, title = ? WHERE pk = ?", -pk, String.format("0_%04d", pk), pk);
        for (int pk = 8; pk < 600; pk += 24)
            execute("DELETE votes, title FROM %s WHERE pk = ?", pk);
        for (int pk = 16; pk < 600; pk += 40)
            execute("DELETE FROM %s WHERE pk = ?", pk);
        for (int pk = 600; pk < 700; pk += 2)
            execute("UPDATE %s SET tag = 'hot' WHERE pk = ?", pk);
        flush();

        // Live memtable overwrites and deletes.
        for (int pk = 0; pk < 200; pk += 28)
            execute("UPDATE %s SET votes = 5000, title = 'zzz_live' WHERE pk = ?", pk);
        for (int pk = 200; pk < 400; pk += 28)
            execute("UPDATE %s SET tag = 'cold' WHERE pk = ?", pk);

        beforeAndAfterFlush(this::verifyCrossSSTableParity);
    }

    private void verifyCrossSSTableParity()
    {
        List<UntypedResultSet.Row> allRows = new ArrayList<>();
        execute("SELECT pk, tag, votes, title FROM %s").forEach(allRows::add);

        for (boolean asc : new boolean[]{ true, false })
        {
            String dir = asc ? "ASC" : "DESC";
            Comparator<Integer> intCmp = asc ? Comparator.naturalOrder() : Comparator.reverseOrder();
            Comparator<String> strCmp = asc ? Comparator.naturalOrder() : Comparator.reverseOrder();

            List<Integer> expectedVotes = new ArrayList<>();
            allRows.stream()
                   .filter(r -> r.has("tag") && "hot".equals(r.getString("tag")) && r.has("votes"))
                   .map(r -> r.getInt("votes"))
                   .sorted(intCmp)
                   .limit(30)
                   .forEach(expectedVotes::add);

            List<String> expectedTitles = new ArrayList<>();
            allRows.stream()
                   .filter(r -> r.has("tag") && "hot".equals(r.getString("tag")) && r.has("title"))
                   .map(r -> r.getString("title"))
                   .sorted(strCmp)
                   .limit(30)
                   .forEach(expectedTitles::add);

            for (String plan : new String[]{ "", FILTER_THEN_SORT, SORT_THEN_FILTER })
            {
                String qVotes = "SELECT pk, tag, votes FROM %s WHERE tag = 'hot' ORDER BY votes " + dir + " LIMIT 30" + plan;
                List<Integer> actualVotes = new ArrayList<>();
                for (UntypedResultSet.Row r : execute(qVotes))
                {
                    assertThat(r.getString("tag")).as(qVotes).isEqualTo("hot");
                    actualVotes.add(r.getInt("votes"));
                }
                assertThat(actualVotes).as(qVotes).isEqualTo(expectedVotes);

                String qTitle = "SELECT pk, tag, title FROM %s WHERE tag = 'hot' ORDER BY title " + dir + " LIMIT 30" + plan;
                List<String> actualTitles = new ArrayList<>();
                for (UntypedResultSet.Row r : execute(qTitle))
                {
                    assertThat(r.getString("tag")).as(qTitle).isEqualTo("hot");
                    actualTitles.add(r.getString("title"));
                }
                assertThat(actualTitles).as(qTitle).isEqualTo(expectedTitles);
            }
        }
    }

    @Test
    public void testFilteredOrderByNullsPlacement() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, tag text, votes int, title text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(votes) USING 'sai'");
        createIndex("CREATE INDEX ON %s(title) USING 'sai'");

        for (int i = 0; i < 600; i++)
        {
            String tag = i % 3 == 0 ? "hot" : "cold";
            Integer votes = (i % 9 == 0) ? null : (i % 40);
            String title = (i % 12 == 0) ? null : String.format("val_%03d", i % 50);
            execute("INSERT INTO %s (pk, ck, tag, votes, title) VALUES (?, ?, ?, ?, ?)", i % 30, i, tag, votes, title);
        }
        flush();

        // Cross-SSTable transitions between null and non-null
        for (int i = 0; i < 600; i += 30)
            execute("DELETE votes, title FROM %s WHERE pk = ? AND ck = ?", i % 30, i);
        for (int i = 9; i < 600; i += 36)
            execute("UPDATE %s SET votes = 999, title = 'zzz' WHERE pk = ? AND ck = ?", i % 30, i);

        beforeAndAfterFlush(this::verifyNullsParity);
    }

    private void verifyNullsParity()
    {
        List<UntypedResultSet.Row> allRows = new ArrayList<>();
        execute("SELECT pk, ck, tag, votes, title FROM %s").forEach(allRows::add);

        for (boolean asc : new boolean[]{ true, false })
        {
            String dir = asc ? "ASC" : "DESC";
            for (String placement : new String[]{ "", " NULLS FIRST", " NULLS LAST" })
            {
                verifyNullsForColumn(allRows, "votes", r -> r.has("votes") ? r.getInt("votes") : null,
                                     Comparator.<Integer>naturalOrder(), dir, placement);
                verifyNullsForColumn(allRows, "title", r -> r.has("title") ? r.getString("title") : null,
                                     Comparator.<String>naturalOrder(), dir, placement);
            }
        }
    }

    private <T> void verifyNullsForColumn(List<UntypedResultSet.Row> allRows,
                                          String col,
                                          Function<UntypedResultSet.Row, T> extractor,
                                          Comparator<T> cmp,
                                          String dir,
                                          String placement)
    {
        Comparator<T> nonNullCmp = "ASC".equals(dir) ? cmp : cmp.reversed();
        Comparator<T> fullCmp = placement.contains("FIRST") ? Comparator.nullsFirst(nonNullCmp)
                                                            : Comparator.nullsLast(nonNullCmp);
        List<T> expected = new ArrayList<>();
        allRows.stream()
               .filter(r -> "hot".equals(r.getString("tag")))
               .map(extractor)
               .filter(v -> !placement.isEmpty() || v != null)
               .sorted(fullCmp)
               .limit(40)
               .forEach(expected::add);

        for (String plan : new String[]{ "", FILTER_THEN_SORT, SORT_THEN_FILTER })
        {
            String query = "SELECT tag, " + col + " FROM %s WHERE tag = 'hot' ORDER BY " + col + ' ' + dir + placement + " LIMIT 40" + plan;
            List<T> actual = new ArrayList<>();
            for (UntypedResultSet.Row r : execute(query))
            {
                assertThat(r.getString("tag")).as(query).isEqualTo("hot");
                actual.add(extractor.apply(r));
            }
            assertThat(actual).as(query).isEqualTo(expected);
        }
    }

    @Test
    public void testFilteredOrderByDeepPagingWithTies() throws Throwable
    {
        properties.set(SAI_ENABLE_DEEP_PAGING, true);
        createTable("CREATE TABLE %s (pk int, ck int, tag text, votes int, title text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(votes) USING 'sai'");
        createIndex("CREATE INDEX ON %s(title) USING 'sai'");

        // First flush holds > MAX_INLINE_ROWS tied values so the tied terms use external multi-block postings.
        int externalTies = V10PostingsWriter.MAX_INLINE_ROWS + 80;
        int firstFlushRows = externalTies * 3;
        int totalRows = firstFlushRows + 500;
        for (int i = 0; i < totalRows; i++)
        {
            String tag = i % 5 == 0 ? "hot" : "cold";
            int votes = i % 3 == 0 ? 10 : (i % 17);
            String title = i % 3 == 0 ? "tied_title" : String.format("grp_%02d", i % 19);
            execute("INSERT INTO %s (pk, ck, tag, votes, title) VALUES (?, ?, ?, ?, ?)", i % 40, i, tag, votes, title);
            if (i == firstFlushRows - 1 || i == firstFlushRows + 250)
                flush();
        }
        // Overwrite a subset so stale index entries also appear across page boundaries.
        for (int i = 0; i < totalRows; i += 45)
            execute("UPDATE %s SET votes = ?, title = 'updated' WHERE pk = ? AND ck = ?", 25, i % 40, i);

        // Full scan preserves primary key order, which a stable sort preserves for ties.
        List<UntypedResultSet.Row> allRows = new ArrayList<>();
        execute("SELECT pk, ck, tag, votes, title FROM %s").forEach(allRows::add);

        for (boolean asc : new boolean[]{ true, false })
        {
            String dir = asc ? "ASC" : "DESC";
            Comparator<UntypedResultSet.Row> votesCmp = Comparator.comparingInt(r -> r.getInt("votes"));
            Comparator<UntypedResultSet.Row> titleCmp = Comparator.comparing(r -> r.getString("title"));

            List<Integer> expectedVotes = new ArrayList<>();
            allRows.stream()
                   .filter(r -> "hot".equals(r.getString("tag")))
                   .sorted(asc ? votesCmp : votesCmp.reversed())
                   .forEach(r -> expectedVotes.add(r.getInt("ck")));

            List<Integer> expectedTitles = new ArrayList<>();
            allRows.stream()
                   .filter(r -> "hot".equals(r.getString("tag")))
                   .sorted(asc ? titleCmp : titleCmp.reversed())
                   .forEach(r -> expectedTitles.add(r.getInt("ck")));

            for (String plan : new String[]{ "", FILTER_THEN_SORT })
            {
                assertPagedCks("SELECT ck FROM %s WHERE tag = 'hot' ORDER BY votes " + dir + plan, 11, expectedVotes);
                assertPagedCks("SELECT ck FROM %s WHERE tag = 'hot' ORDER BY title " + dir + plan, 13, expectedTitles);
            }
        }
    }

    private void assertPagedCks(String query, int fetchSize, List<Integer> expected)
    {
        ResultSet rs = executeNetWithPaging(query, fetchSize);
        List<Integer> actual = new ArrayList<>();
        for (Row row : rs)
            actual.add(row.getInt("ck"));
        assertThat(actual).as(query).isEqualTo(expected);
    }

    @Test
    public void testFilteredOrderByReadsFarFewerRowsThanFilterMatches() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, votes int, created bigint, title text)");
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(votes) USING 'sai'");
        createIndex("CREATE INDEX ON %s(created) USING 'sai'");
        createIndex("CREATE INDEX ON %s(title) USING 'sai'");

        // 5,000 rows where votes >= 4900 matches 100 rows (2%) that are anti-correlated with created DESC
        // (they have the oldest timestamps, while the 4,900 newest rows have votes < 4900).
        int total = 5000;
        for (int i = 0; i < total; i++)
        {
            String tag = "t" + (i % 50);
            int votes = total - 1 - i;
            long created = i;
            String title = String.format("title_%05d", i);
            execute("INSERT INTO %s (pk, tag, votes, created, title) VALUES (?, ?, ?, ?, ?)", i, tag, votes, created, title);
        }
        flush();
        FormatJAParityTest.compactWithMode(this, savedMode);

        // Anti-correlated numeric range + ORDER BY created DESC LIMIT 10 (100 filter matches, 4,900 newer non-matches)
        TableQueryMetrics.PerTable metrics = perTableMetrics();
        long beforeRows = metrics.totalRowsFetched.getCount();
        long beforeKeys = metrics.totalKeysFetched.getCount();
        long beforeFts = metrics.queryPlanMetrics.filterThenSortQueriesCompleted.getCount();

        UntypedResultSet numericRs = execute("SELECT pk FROM %s WHERE votes >= 4900 ORDER BY created DESC LIMIT 10");
        assertRows(numericRs, row(99), row(98), row(97), row(96), row(95), row(94), row(93), row(92), row(91), row(90));
        assertThat(metrics.queryPlanMetrics.filterThenSortQueriesCompleted.getCount() - beforeFts).isEqualTo(1L);
        assertThat(metrics.totalRowsFetched.getCount() - beforeRows).isLessThanOrEqualTo(20L);
        assertThat(metrics.totalKeysFetched.getCount() - beforeKeys).isLessThanOrEqualTo(20L);

        // Literal ORDER BY title DESC LIMIT 10 with 100 filter matches
        beforeRows = metrics.totalRowsFetched.getCount();
        beforeKeys = metrics.totalKeysFetched.getCount();
        beforeFts = metrics.queryPlanMetrics.filterThenSortQueriesCompleted.getCount();

        UntypedResultSet literalRs = execute("SELECT pk FROM %s WHERE tag = 't0' ORDER BY title DESC LIMIT 10");
        assertRows(literalRs, row(4950), row(4900), row(4850), row(4800), row(4750), row(4700), row(4650), row(4600), row(4550), row(4500));
        assertThat(metrics.queryPlanMetrics.filterThenSortQueriesCompleted.getCount() - beforeFts).isEqualTo(1L);
        assertThat(metrics.totalRowsFetched.getCount() - beforeRows).isLessThanOrEqualTo(20L);
        assertThat(metrics.totalKeysFetched.getCount() - beforeKeys).isLessThanOrEqualTo(20L);
    }

    @Test
    public void testOversizedLiteralFallsBackToCellReads() throws Throwable
    {
        // Case 1: index built over an already-flushed SSTable containing an oversized literal value.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, title text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");

        String oversized = "a" + "x".repeat((int) IndexContext.MAX_STRING_TERM_SIZE + 64);
        for (int pk = 0; pk < 100; pk++)
        {
            String title = pk == 50 ? oversized : String.format("b_%04d", pk);
            execute("INSERT INTO %s (pk, tag, title) VALUES (?, 't', ?)", pk, title);
        }
        flush();

        createIndex("CREATE INDEX ON %s(title) USING 'sai'");
        IndexContext titleContext = findIndexContext("title");
        for (SSTableIndex idx : titleContext.getView())
            for (Segment seg : idx.getSegments())
                assertThat(V10LiteralIndexSearcher.hasCompletePostings(titleContext, seg.metadata)).isFalse();
        assertRows(execute("SELECT pk FROM %s WHERE tag = 't' ORDER BY title ASC LIMIT 1" + FILTER_THEN_SORT), row(50));

        // Case 2: oversized literal flushed directly from the memtable while the index already exists.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, title text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(title) USING 'sai'");
        for (int pk = 0; pk < 100; pk++)
        {
            String title = pk == 50 ? oversized : String.format("b_%04d", pk);
            execute("INSERT INTO %s (pk, tag, title) VALUES (?, 't', ?)", pk, title);
        }
        flush();

        titleContext = findIndexContext("title");
        for (SSTableIndex idx : titleContext.getView())
            for (Segment seg : idx.getSegments())
                assertThat(V10LiteralIndexSearcher.hasCompletePostings(titleContext, seg.metadata)).isFalse();
        assertRows(execute("SELECT pk FROM %s WHERE tag = 't' ORDER BY title ASC LIMIT 1" + FILTER_THEN_SORT), row(50));

        // Case 3: normal SSTable with default count-pushdown config still reports complete postings.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, title text)");
        createIndex("CREATE INDEX ON %s(title) USING 'sai'");
        for (int pk = 0; pk < 50; pk++)
            execute("INSERT INTO %s (pk, tag, title) VALUES (?, 't', ?)", pk, String.format("b_%04d", pk));
        flush();

        titleContext = findIndexContext("title");
        for (SSTableIndex idx : titleContext.getView())
            for (Segment seg : idx.getSegments())
                assertThat(V10LiteralIndexSearcher.hasCompletePostings(titleContext, seg.metadata)).isTrue();
    }

    @Test
    public void testCompositePartitionKeyFilteredOrderBy() throws Throwable
    {
        createTable("CREATE TABLE %s (k1 int, k2 int, ck int, tag text, votes int, title text, PRIMARY KEY ((k1, k2), ck))");
        createIndex("CREATE INDEX ON %s(k1) USING 'sai'");
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(votes) USING 'sai'");
        createIndex("CREATE INDEX ON %s(title) USING 'sai'");

        for (int i = 0; i < 200; i++)
        {
            int k1 = i % 25;
            int k2 = i;
            int ck = (i * 13) % 97;
            String tag = i % 40 == 0 ? "rare" : (i % 4 == 0 ? "hot" : "cold");
            execute("INSERT INTO %s (k1, k2, ck, tag, votes, title) VALUES (?, ?, ?, ?, ?, ?)",
                    k1, k2, ck, tag, (i * 37) % 500, String.format("t_%04d", (i * 29) % 500));
        }

        // CQL filtered ORDER BY on regular columns with composite PK filter (small and large match sets).
        beforeAndAfterFlush(() -> {
            List<UntypedResultSet.Row> allRows = new ArrayList<>();
            execute("SELECT k1, k2, ck, tag, votes, title FROM %s").forEach(allRows::add);
            for (boolean asc : new boolean[]{ true, false })
            {
                String dir = asc ? "ASC" : "DESC";
                checkFilteredOrder(allRows, "k1, k2, ck, tag, votes, title", "WHERE k1 = 3",
                                   r -> r.getInt("k1") == 3, "votes", r -> r.getInt("votes"), dir, 10);
                checkFilteredOrder(allRows, "k1, k2, ck, tag, votes, title", "WHERE tag = 'rare'",
                                   r -> "rare".equals(r.getString("tag")), "title", r -> r.getString("title"), dir, 10);
                checkFilteredOrder(allRows, "k1, k2, ck, tag, votes, title", "WHERE tag = 'hot'",
                                   r -> "hot".equals(r.getString("tag")), "votes", r -> r.getInt("votes"), dir, 15);
                checkFilteredOrder(allRows, "k1, k2, ck, tag, votes, title", "WHERE tag = 'hot'",
                                   r -> "hot".equals(r.getString("tag")), "title", r -> r.getString("title"), dir, 15);
            }
        });
    }

    private IndexContext findIndexContext(String columnName)
    {
        for (StorageAttachedIndex index : StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).getIndexes())
            if (columnName.equals(index.getIndexContext().getColumnName()))
                return index.getIndexContext();
        throw new AssertionError("Missing SAI index on column " + columnName);
    }

    @Test
    public void testMultiSegmentFilteredOrderBy() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, tag text, votes int, title text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(votes) USING 'sai'");
        createIndex("CREATE INDEX ON %s(title) USING 'sai'");

        for (int i = 0; i < 1200; i++)
        {
            String tag = i % 10 == 0 ? "hot" : "cold";
            execute("INSERT INTO %s (pk, ck, tag, votes, title) VALUES (?, ?, ?, ?, ?)",
                    i % 100, i, tag, (i * 53) % 700, String.format("t_%04d", (i * 71) % 600));
            if (i % 400 == 399)
                flush();
        }
        flush();

        SegmentBuilder.updateLastValidSegmentRowId(250L);
        try
        {
            enableCompaction();
            FormatJAParityTest.compactWithMode(this, savedMode);
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(-1L);
        }

        for (StorageAttachedIndex index : StorageAttachedIndexGroup.getIndexGroup(getCurrentColumnFamilyStore()).getIndexes())
        {
            for (SSTableIndex sstableIndex : index.getIndexContext().getView())
                assertThat(sstableIndex.getSegments().size()).isGreaterThan(2);
        }

        List<UntypedResultSet.Row> allRows = new ArrayList<>();
        execute("SELECT pk, ck, tag, votes, title FROM %s").forEach(allRows::add);
        for (boolean asc : new boolean[]{ true, false })
        {
            String dir = asc ? "ASC" : "DESC";
            checkFilteredOrder(allRows, "pk, ck, tag, votes, title", "WHERE tag = 'hot'",
                               r -> "hot".equals(r.getString("tag")), "votes", r -> r.getInt("votes"), dir, 20);
            checkFilteredOrder(allRows, "pk, ck, tag, votes, title", "WHERE tag = 'hot'",
                               r -> "hot".equals(r.getString("tag")), "title", r -> r.getString("title"), dir, 20);
        }
    }

    @Test
    public void testNumericEmptyValueAndZeroPostingsParity() throws Throwable
    {
        // Case 1: segment where every row has an empty int value (blobAsInt(0x)), yielding 0 indexed postings.
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, votes int)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(votes) USING 'sai'");

        for (int pk = 0; pk < 60; pk++)
            execute("INSERT INTO %s (pk, tag, votes) VALUES (?, ?, blobAsInt(0x))", pk, pk < 5 ? "rare" : "hot");
        flush();

        for (String tag : new String[]{ "rare", "hot" })
        {
            for (String dir : new String[]{ "ASC", "DESC" })
            {
                for (String nulls : new String[]{ "", " NULLS FIRST", " NULLS LAST" })
                {
                    String base = "SELECT pk FROM %s WHERE tag = '" + tag + "' ORDER BY votes " + dir + nulls + " LIMIT 20";
                    List<Integer> stf = extractPks(execute(base + SORT_THEN_FILTER));
                    List<Integer> fts = extractPks(execute(base + FILTER_THEN_SORT));
                    List<Integer> def = extractPks(execute(base));
                    assertThat(fts).as(base + FILTER_THEN_SORT).isEqualTo(stf);
                    assertThat(def).as(base).isEqualTo(stf);
                }
            }
        }

        // Case 2: mixed SSTable containing normal ints, empty ints (blobAsInt(0x)), and NULLs, plus the all-empty SSTable.
        for (int pk = 100; pk < 300; pk++)
        {
            String tag = pk < 108 ? "rare" : (pk % 2 == 0 ? "hot" : "cold");
            if (pk % 7 == 0)
                execute("INSERT INTO %s (pk, tag, votes) VALUES (?, ?, blobAsInt(0x))", pk, tag);
            else if (pk % 11 == 0)
                execute("INSERT INTO %s (pk, tag) VALUES (?, ?)", pk, tag);
            else
                execute("INSERT INTO %s (pk, tag, votes) VALUES (?, ?, ?)", pk, tag, pk * 3);
        }
        flush();

        for (String tag : new String[]{ "rare", "hot" })
        {
            for (String dir : new String[]{ "ASC", "DESC" })
            {
                for (String nulls : new String[]{ "", " NULLS FIRST", " NULLS LAST" })
                {
                    String base = "SELECT pk FROM %s WHERE tag = '" + tag + "' ORDER BY votes " + dir + nulls + " LIMIT 25";
                    List<Integer> stf = extractPks(execute(base + SORT_THEN_FILTER));
                    List<Integer> fts = extractPks(execute(base + FILTER_THEN_SORT));
                    List<Integer> def = extractPks(execute(base));
                    assertThat(fts).as(base + FILTER_THEN_SORT).isEqualTo(stf);
                    assertThat(def).as(base).isEqualTo(stf);
                }
            }
        }
    }

    @Test
    public void testWalkBudgetFallbackSingleAndMultiPageParity() throws Throwable
    {
        DoubleSupplier savedHitRate = Plan.hitRateSupplier;
        Plan.hitRateSupplier = () -> 1.0;
        try
        {
            runWalkBudgetFallbackSingleAndMultiPageParity();
        }
        finally
        {
            Plan.hitRateSupplier = savedHitRate;
        }
    }

    private void runWalkBudgetFallbackSingleAndMultiPageParity() throws Throwable
    {
        properties.set(SAI_ENABLE_DEEP_PAGING, true);
        createTable("CREATE TABLE %s (pk int, ck int, tag text, votes int, title text, PRIMARY KEY (pk, ck))");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
        createIndex("CREATE INDEX ON %s(votes) USING 'sai'");
        createIndex("CREATE INDEX ON %s(title) USING 'sai'");

        // 12,000 rows in SSTable 1 with 40 candidates per tag. At hitRate=1.0, orderedReadCost(40) = 4,000 exceeds
        // v10OrderedWalkCost(40, 5..10, 12000, 1) = 2,330..3,080 so every query starts the dictionary walk, while
        // maxWalkedPostings(40) = 7,840 < 11,960 guarantees tail walks exceed the budget.
        int total = 12_000;
        int extListSize = V10PostingsWriter.MAX_INLINE_ROWS + 45; // 300 > 255 -> external posting list
        int extFillerBefore = 7704; // 126 higher-value non-filler rows + 7,704 filler = 7,830 walked before entering external list
        String table = KEYSPACE + "." + currentTable();
        StringBuilder batch = new StringBuilder();
        int inBatch = 0;
        int fillerIdx = 0;
        for (int i = 0; i < total; i++)
        {
            String tag;
            Integer votes;
            String title;
            if (i < 40)
            {
                // All 40 rows sit at the far tail of DESC (with ties) -> fallback before emitting any row.
                tag = "desc_tail";
                votes = i / 4;
                title = String.format("a_%02d", i / 4);
            }
            else if (i < 80)
            {
                // All 40 rows sit at the far tail of ASC (with ties) -> fallback before emitting any row.
                int off = i - 40;
                tag = "asc_tail";
                votes = 500_000 + off / 4;
                title = String.format("z_%02d", off / 4);
            }
            else if (i < 86)
            {
                // 6 head rows of DESC paired with 34 tail rows below -> emits 6 rows then falls back for 34.
                int off = i - 80;
                tag = "split_desc";
                votes = 490_000 + off / 2;
                title = String.format("y_%02d", off / 2);
            }
            else if (i < 120)
            {
                int off = i - 86;
                tag = "split_desc";
                votes = 20 + off / 4;
                title = String.format("b_%02d", off / 4);
            }
            else if (i < 160)
            {
                // All 40 rows sit near the head of DESC -> completes without fallback.
                int off = i - 120;
                tag = "head_only";
                votes = 480_000 + off;
                title = String.format("x_%03d", off);
            }
            else if (i < 200)
            {
                // 10 null ordered cells + 30 tail rows for NULLS FIRST / NULLS LAST parity under fallback.
                int off = i - 160;
                tag = "null_tail";
                if (off < 10)
                {
                    votes = null;
                    title = null;
                }
                else
                {
                    votes = 40 + (off - 10);
                    title = String.format("c_%02d", off - 10);
                }
            }
            else if (i < 240)
            {
                // 40 head rows in SSTable 1 paired with 40 tail rows in SSTable 2 for multi-segment cursor resume.
                int off = i - 200;
                tag = "multi_seg_tail";
                votes = 470_000 + off / 2;
                title = String.format("w_%02d", off / 2);
            }
            else if (i < 240 + extListSize)
            {
                // 300-row external posting list containing 40 interleaved ext_tie_desc rows sharing one sort value.
                int off = i - 240;
                tag = (off % 7 == 0 && off / 7 < 40) ? "ext_tie_desc" : "filler";
                votes = 100_000;
                title = "k_ext_tie";
            }
            else
            {
                tag = "filler";
                int f = fillerIdx++;
                if (f < extFillerBefore)
                {
                    // Strictly above ext_tie_desc (100_000 / k_ext_tie) and below head tags.
                    votes = 200_000 + f;
                    title = String.format("m_%05d", f);
                }
                else
                {
                    // Strictly below ext_tie_desc and above tail tags.
                    votes = 1_000 + (f - extFillerBefore);
                    title = String.format("e_%05d", f - extFillerBefore);
                }
            }
            if (inBatch == 0)
                batch.append("BEGIN UNLOGGED BATCH ");
            if (votes == null)
                batch.append("INSERT INTO ").append(table).append(" (pk, ck, tag) VALUES (").append(i % 100).append(',').append(i).append(",'").append(tag).append("'); ");
            else
                batch.append("INSERT INTO ").append(table).append(" (pk, ck, tag, votes, title) VALUES (").append(i % 100).append(',').append(i)
                     .append(",'").append(tag).append("',").append(votes).append(",'").append(title).append("'); ");
            if (++inBatch == 50 || i == total - 1)
            {
                batch.append("APPLY BATCH");
                execute(batch.toString());
                batch.setLength(0);
                inBatch = 0;
            }
        }
        flush();

        // Observable fallback checks: tail-only falls back with all 40 keys, split falls back with 34 remaining keys,
        // mid-term external list falls back after emitting >= 1 row (< 40 remaining), head-only never falls back.
        assertThat(getSingleTraceStatement(sessionNet(),
                                           "SELECT ck FROM %s WHERE tag = 'desc_tail' ORDER BY votes DESC LIMIT 5" + FILTER_THEN_SORT,
                                           "falling back to cell reads for 40 remaining keys")).isNotNull();
        assertThat(getSingleTraceStatement(sessionNet(),
                                           "SELECT ck FROM %s WHERE tag = 'split_desc' ORDER BY votes DESC LIMIT 10" + FILTER_THEN_SORT,
                                           "falling back to cell reads for 34 remaining keys")).isNotNull();
        assertThat(getSingleTraceStatement(sessionNet(),
                                           "SELECT ck FROM %s WHERE tag = 'split_desc' ORDER BY title DESC LIMIT 10" + FILTER_THEN_SORT,
                                           "falling back to cell reads for 34 remaining keys")).isNotNull();
        String extTrace = getSingleTraceStatement(sessionNet(),
                                                  "SELECT ck FROM %s WHERE tag = 'ext_tie_desc' ORDER BY votes DESC LIMIT 10" + FILTER_THEN_SORT,
                                                  "falling back to cell reads for ");
        assertThat(extTrace).isNotNull();
        assertThat(extTrace).doesNotContain("for 40 remaining keys");
        assertThat(getSingleTraceStatement(sessionNet(),
                                           "SELECT ck FROM %s WHERE tag = 'head_only' ORDER BY votes DESC LIMIT 5" + FILTER_THEN_SORT,
                                           "falling back to cell reads")).isNull();

        List<UntypedResultSet.Row> allRows = new ArrayList<>();
        execute("SELECT pk, ck, tag, votes, title FROM %s").forEach(allRows::add);

        String[][] cases = new String[][]{
            { "desc_tail",    "DESC" },
            { "asc_tail",     "ASC"  },
            { "split_desc",   "DESC" },
            { "split_desc",   "ASC"  },
            { "ext_tie_desc", "DESC" }
        };

        for (String[] tc : cases)
        {
            String tag = tc[0];
            String dir = tc[1];
            boolean asc = "ASC".equals(dir);
            Comparator<UntypedResultSet.Row> votesCmp = Comparator.comparingInt(r -> r.getInt("votes"));
            Comparator<UntypedResultSet.Row> titleCmp = Comparator.comparing(r -> r.getString("title"));

            List<Integer> expectedVotes = new ArrayList<>();
            allRows.stream()
                   .filter(r -> tag.equals(r.getString("tag")))
                   .sorted(asc ? votesCmp : votesCmp.reversed())
                   .forEach(r -> expectedVotes.add(r.getInt("ck")));

            List<Integer> expectedTitles = new ArrayList<>();
            allRows.stream()
                   .filter(r -> tag.equals(r.getString("tag")))
                   .sorted(asc ? titleCmp : titleCmp.reversed())
                   .forEach(r -> expectedTitles.add(r.getInt("ck")));

            // Single-page LIMIT 10 (checkFilteredOrder compares default, FILTER_THEN_SORT, and SORT_THEN_FILTER)
            checkFilteredOrder(allRows, "pk, ck, tag, votes, title", "WHERE tag = '" + tag + "'",
                               r -> tag.equals(r.getString("tag")), "votes", r -> r.getInt("votes"), dir, 10);
            checkFilteredOrder(allRows, "pk, ck, tag, votes, title", "WHERE tag = '" + tag + "'",
                               r -> tag.equals(r.getString("tag")), "title", r -> r.getString("title"), dir, 10);

            for (String plan : new String[]{ "", FILTER_THEN_SORT })
            {
                // Multi-page traversal with small fetch sizes (4, 7) crossing both head and tail boundaries
                assertPagedCks("SELECT ck FROM %s WHERE tag = '" + tag + "' ORDER BY votes " + dir + " LIMIT 100" + plan, 4, expectedVotes);
                assertPagedCks("SELECT ck FROM %s WHERE tag = '" + tag + "' ORDER BY title " + dir + " LIMIT 100" + plan, 4, expectedTitles);
                assertPagedCks("SELECT ck FROM %s WHERE tag = '" + tag + "' ORDER BY votes " + dir + " LIMIT 100" + plan, 7, expectedVotes);
                assertPagedCks("SELECT ck FROM %s WHERE tag = '" + tag + "' ORDER BY title " + dir + " LIMIT 100" + plan, 7, expectedTitles);
            }
        }

        // Null ordered cells under fallback across default, NULLS FIRST, and NULLS LAST.
        for (String col : new String[]{ "votes", "title" })
        {
            for (String dir : new String[]{ "ASC", "DESC" })
            {
                for (String nulls : new String[]{ "", " NULLS FIRST", " NULLS LAST" })
                {
                    for (int lim : new int[]{ 10, 50 })
                    {
                        String base = "SELECT ck FROM %s WHERE tag = 'null_tail' ORDER BY " + col + " " + dir + nulls + " LIMIT " + lim;
                        List<Integer> stf = extractCks(execute(base + SORT_THEN_FILTER));
                        List<Integer> fts = extractCks(execute(base + FILTER_THEN_SORT));
                        List<Integer> def = extractCks(execute(base));
                        assertThat(fts).as(base).isEqualTo(stf);
                        assertThat(def).as(base).isEqualTo(stf);
                    }
                }
            }
        }

        // Flush SSTable 2 containing 40 multi_seg_tail rows at the far tail of DESC + 11,960 filler rows, so on
        // page 2+ SSTable 2 resumes with resumeTerm != null and lastEmitted == null and falls back cleanly.
        for (int i = 0; i < total; i++)
        {
            int ck = total + i;
            String tag;
            int votes;
            String title;
            if (i < 40)
            {
                tag = "multi_seg_tail";
                votes = 5 + i / 4;
                title = String.format("a_%02d", i / 4);
            }
            else
            {
                tag = "filler2";
                votes = 10_000 + i;
                title = String.format("f_%05d", i);
            }
            if (inBatch == 0)
                batch.append("BEGIN UNLOGGED BATCH ");
            batch.append("INSERT INTO ").append(table).append(" (pk, ck, tag, votes, title) VALUES (").append(ck % 100).append(',').append(ck)
                 .append(",'").append(tag).append("',").append(votes).append(",'").append(title).append("'); ");
            if (++inBatch == 50 || i == total - 1)
            {
                batch.append("APPLY BATCH");
                execute(batch.toString());
                batch.setLength(0);
                inBatch = 0;
            }
        }
        flush();

        List<UntypedResultSet.Row> multiRows = new ArrayList<>();
        execute("SELECT pk, ck, tag, votes, title FROM %s WHERE tag = 'multi_seg_tail'").forEach(multiRows::add);
        Comparator<UntypedResultSet.Row> votesDesc = Comparator.<UntypedResultSet.Row>comparingInt(r -> r.getInt("votes")).reversed();
        Comparator<UntypedResultSet.Row> titleDesc = Comparator.<UntypedResultSet.Row, String>comparing(r -> r.getString("title")).reversed();
        List<Integer> expectedMultiVotes = new ArrayList<>();
        multiRows.stream().filter(r -> "multi_seg_tail".equals(r.getString("tag"))).sorted(votesDesc).forEach(r -> expectedMultiVotes.add(r.getInt("ck")));
        List<Integer> expectedMultiTitles = new ArrayList<>();
        multiRows.stream().filter(r -> "multi_seg_tail".equals(r.getString("tag"))).sorted(titleDesc).forEach(r -> expectedMultiTitles.add(r.getInt("ck")));

        for (String plan : new String[]{ "", FILTER_THEN_SORT })
        {
            assertPagedCks("SELECT ck FROM %s WHERE tag = 'multi_seg_tail' ORDER BY votes DESC LIMIT 100" + plan, 5, expectedMultiVotes);
            assertPagedCks("SELECT ck FROM %s WHERE tag = 'multi_seg_tail' ORDER BY title DESC LIMIT 100" + plan, 5, expectedMultiTitles);
        }
    }

    @Test
    public void testFilteredBm25PlanningAndContainsParity() throws Throwable
    {
        properties.set(SAI_QUERY_PLAN_METRICS_ENABLED, true);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, tags set<text>, cat text, body text)");
        disableCompaction();
        createIndex("CREATE INDEX ON %s(tags) USING 'sai'");
        createIndex("CREATE INDEX ON %s(cat) USING 'sai'");
        createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");

        String table = KEYSPACE + "." + currentTable();
        StringBuilder batch = new StringBuilder();
        int inBatch = 0;
        int totalRows = 2400;
        for (int pk = 0; pk < totalRows; pk++)
        {
            String tag1 = pk % 100 == 0 ? "rare_tag" : (pk % 2 == 0 ? "broad_tag" : "other_tag");
            String tag2 = pk % 10 == 0 ? "mid_tag" : "common_tag";
            String cat = pk % 100 == 0 ? "rare_cat" : "broad_cat";
            int alphaReps = 1 + (pk % 5);
            int betaReps = (pk % 3 == 0) ? (1 + (pk % 4)) : 0;
            int fillerReps = 2 + (pk % 17);
            StringBuilder body = new StringBuilder();
            for (int r = 0; r < alphaReps; r++)
                body.append("alpha ");
            for (int r = 0; r < betaReps; r++)
                body.append("beta ");
            if (pk % 50 == 0)
                body.append("rareword ");
            for (int r = 0; r < fillerReps; r++)
                body.append("filler").append(r % 7).append(' ');

            if (inBatch == 0)
                batch.append("BEGIN UNLOGGED BATCH ");
            batch.append("INSERT INTO ").append(table).append(" (pk, tags, cat, body) VALUES (")
                 .append(pk).append(", {'").append(tag1).append("', '").append(tag2).append("'}, '")
                 .append(cat).append("', '").append(body.toString().trim()).append("'); ");
            if (++inBatch == 50 || pk == totalRows - 1)
            {
                batch.append("APPLY BATCH");
                execute(batch.toString());
                batch.setLength(0);
                inBatch = 0;
            }
        }
        flush();

        String orOpt = " WITH bm25_options = {'operator': 'OR'}";
        String andOrOpt = " AND bm25_options = {'operator': 'OR'}";

        // Selective CONTAINS + BM25 (OR and AND) chooses filter-then-sort and matches exact results and scores.
        assertBm25PlanAndParity("SELECT pk, score() FROM %s WHERE tags CONTAINS 'rare_tag' ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
                                orOpt, andOrOpt, true);
        assertBm25PlanAndParity("SELECT pk, score() FROM %s WHERE tags CONTAINS 'rare_tag' ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
                                "", "", true);
        assertBm25PlanAndParity("SELECT pk, score() FROM %s WHERE cat = 'rare_cat' ORDER BY body BM25 OF 'alpha rareword' LIMIT 10",
                                orOpt, andOrOpt, true);

        // Broad CONTAINS and NOT CONTAINS + BM25 choose sort-then-filter (Bm25IndexScan) and match parity.
        assertBm25PlanAndParity("SELECT pk, score() FROM %s WHERE tags CONTAINS 'broad_tag' ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
                                orOpt, andOrOpt, false);
        assertBm25PlanAndParity("SELECT pk, score() FROM %s WHERE tags CONTAINS 'broad_tag' ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
                                "", "", false);
        assertBm25PlanAndParity("SELECT pk, score() FROM %s WHERE tags NOT CONTAINS 'broad_tag' ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
                                orOpt, andOrOpt, false);

        // Over-cap filter (240 rows > cap 50) picks sort-then-filter in default planning and switches forced FILTER_THEN_SORT
        // at execution time without losing result or score parity.
        properties.set(SAI_MAX_FILTER_THEN_SORT_KEYS, 50);
        String overCapQuery = "SELECT pk, score() FROM %s WHERE tags CONTAINS 'mid_tag' ORDER BY body BM25 OF 'alpha beta' LIMIT 10";
        assertBm25PlanAndParity(overCapQuery, orOpt, andOrOpt, false);
        TableQueryMetrics.PerTable.QueryPlanMetrics metrics = perTableMetrics().queryPlanMetrics;
        long ftsBefore = metrics.filterThenSortQueriesCompleted.getCount();
        long stfBefore = metrics.sortThenFilterQueriesCompleted.getCount();
        Object[][] forcedOverCap = getRows(execute(overCapQuery + FILTER_THEN_SORT + andOrOpt));
        assertThat(metrics.filterThenSortQueriesCompleted.getCount() - ftsBefore).isEqualTo(0L);
        assertThat(metrics.sortThenFilterQueriesCompleted.getCount() - stfBefore).isEqualTo(1L);
        assertThat(forcedOverCap).isEqualTo(getRows(execute(overCapQuery + SORT_THEN_FILTER + andOrOpt)));

        // Token-range (non-full-ring) CONTAINS + BM25 enforces cap on broad range and keeps exact result and score parity.
        String tokenRange = "token(pk) > " + (Long.MIN_VALUE / 2) + " AND token(pk) <= " + (Long.MAX_VALUE / 2);
        assertBm25PlanAndParity("SELECT pk, score() FROM %s WHERE " + tokenRange + " AND tags CONTAINS 'broad_tag' ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
                                orOpt, andOrOpt, false);
        assertBm25PlanAndParity("SELECT pk, score() FROM %s WHERE " + tokenRange + " AND tags CONTAINS 'rare_tag' ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
                                orOpt, andOrOpt, true);
        assertBm25PlanAndParity("SELECT pk, score() FROM %s WHERE " + tokenRange + " AND tags CONTAINS 'rare_tag' ORDER BY body BM25 OF 'alpha beta' LIMIT 10",
                                "", "", true);
    }

    private void assertBm25PlanAndParity(String baseQuery, String defaultSuffix, String overrideSuffix, boolean expectFilterThenSort)
    {
        TableQueryMetrics.PerTable.QueryPlanMetrics metrics = perTableMetrics().queryPlanMetrics;
        long ftsBefore = metrics.filterThenSortQueriesCompleted.getCount();
        long stfBefore = metrics.sortThenFilterQueriesCompleted.getCount();

        Object[][] def = getRows(execute(baseQuery + defaultSuffix));
        long ftsDelta = metrics.filterThenSortQueriesCompleted.getCount() - ftsBefore;
        long stfDelta = metrics.sortThenFilterQueriesCompleted.getCount() - stfBefore;
        assertThat(ftsDelta).as("filterThenSort count for %s", baseQuery + defaultSuffix).isEqualTo(expectFilterThenSort ? 1L : 0L);
        assertThat(stfDelta).as("sortThenFilter count for %s", baseQuery + defaultSuffix).isEqualTo(expectFilterThenSort ? 0L : 1L);

        Object[][] fts = getRows(execute(baseQuery + FILTER_THEN_SORT + overrideSuffix));
        Object[][] stf = getRows(execute(baseQuery + SORT_THEN_FILTER + overrideSuffix));
        assertThat(def.length).as("Non-empty results for %s", baseQuery).isGreaterThan(0);
        assertThat(def).as("Default vs SORT_THEN_FILTER parity for %s", baseQuery).isEqualTo(stf);
        assertThat(fts).as("FILTER_THEN_SORT vs SORT_THEN_FILTER parity for %s", baseQuery).isEqualTo(stf);
    }

    private static List<Integer> extractCks(UntypedResultSet rs)
    {
        List<Integer> cks = new ArrayList<>();
        for (UntypedResultSet.Row row : rs)
            cks.add(row.getInt("ck"));
        return cks;
    }

    private static List<Integer> extractPks(UntypedResultSet rs)
    {
        List<Integer> pks = new ArrayList<>();
        for (UntypedResultSet.Row row : rs)
            pks.add(row.getInt("pk"));
        return pks;
    }
}
