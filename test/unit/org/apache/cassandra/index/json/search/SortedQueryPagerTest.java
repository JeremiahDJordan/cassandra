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

package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.Test;

import com.codahale.metrics.Meter;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.google.common.primitives.Bytes;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.QueryInfoTrackerTest;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.fail;

/**
 * What the native protocol has of a sorted query: the pages, and the clauses that work on the sorted rows.
 */
public class SortedQueryPagerTest extends JsonCQLTester
{
    private static final String BY_PRICE = "{\"sort\": {\"price\": 1}}";
    private static final String DESCENDING = "{\"sort\": {\"price\": -1}}";

    private String index;

    private void createRows()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + '\'');
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"price\": " + i + '}');
    }

    private String select(String selection, String expression, String rest)
    {
        return formatQuery("SELECT " + selection + " FROM %s WHERE expr(" + index + ", '" + expression + "')" + rest);
    }

    private static List<String> ids(ResultSet result)
    {
        List<String> ids = new ArrayList<>();
        for (Row row : result)
            ids.add(row.getString(0));
        return ids;
    }

    @Test
    public void testSelectionWithoutTheDocument()
    {
        createRows();
        for (int pageSize : new int[]{ 3, 5000 })
        {
            assertThat(ids(sessionNet().execute(new SimpleStatement(select("id", DESCENDING, "")).setFetchSize(pageSize))))
            .containsExactly("k9", "k8", "k7", "k6", "k5", "k4", "k3", "k2", "k1", "k0");
            assertThat(ids(sessionNet().execute(new SimpleStatement(select("id", "{\"filter\": {\"price\": 4}}", "")).setFetchSize(pageSize))))
            .containsExactly("k4");
        }
        assertRows(execute("SELECT id FROM %s WHERE expr(" + index + ", '" + BY_PRICE + "') LIMIT 2"), row("k0"), row("k1"));
    }

    @Test
    public void testClausesOnTheSortedRows()
    {
        createRows();
        // the limit is for the one row of the result
        for (String expression : new String[]{ BY_PRICE, "{}" })
        {
            for (String limit : new String[]{ "", " LIMIT 4" })
                assertThat(sessionNet().execute(new SimpleStatement(select("count(*)", expression, limit)).setFetchSize(3)).one().getLong(0)).as(expression + limit).isEqualTo(10);
        }
        assertThat(ids(sessionNet().execute(new SimpleStatement(select("id", BY_PRICE, " LIMIT 3 OFFSET 2")).setFetchSize(2))))
        .containsExactly("k2", "k3", "k4");
        assertThat(ids(sessionNet().execute(new SimpleStatement(select("id", BY_PRICE, " AND token(id) > token('k4')")).setFetchSize(2))))
        .isEqualTo(ids(sessionNet().execute(new SimpleStatement(select("id", BY_PRICE, " AND token(id) > token('k4')")).setFetchSize(5000))))
        .doesNotContain("k4")
        .isSorted();
        assertThatThrownBy(() -> sessionNet().execute(select("id", BY_PRICE, " GROUP BY id"))).isInstanceOf(InvalidQueryException.class);
    }

    @Test
    public void testPagingState()
    {
        createRows();
        for (ProtocolVersion version : PROTOCOL_VERSIONS)
        {
            Statement statement = new SimpleStatement(select("id", BY_PRICE, " LIMIT 7")).setFetchSize(3);
            List<String> ids = new ArrayList<>();
            com.datastax.driver.core.PagingState state = null;
            int pages = 0;
            do
            {
                ResultSet page = sessionNet(version).execute(statement.setPagingState(state));
                for (int i = page.getAvailableWithoutFetching(); i > 0; i--)
                    ids.add(page.one().getString(0));
                state = page.getExecutionInfo().getPagingState();
                pages++;
            }
            while (state != null);
            assertThat(ids).as(version.toString()).containsExactly("k0", "k1", "k2", "k3", "k4", "k5", "k6");
            assertThat(pages).isEqualTo(3);
        }
    }

    @Test
    public void testBrokenPlaceOfSeveralPaths() throws IOException
    {
        createManyRows(5);
        PartitionRangeReadCommand command = command("{\"sort\":{\"n\":1,\"price\":-1}}", "");
        SortedQueryPager pager = new SortedQueryPager(command, null);
        String id = page(pager, command).get(1);
        RowKey key = RowKey.of(command.metadata().partitioner.decorateKey(ByteBufferUtil.bytes(id)));
        for (byte[] broken : new byte[][]{ { 1, 0 }, { 1, 0, 2 }, { 1, 0, 0 }, { 1, 0, 0, -1, -1 } })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                out.write(pager.state().partitionKey.duplicate().limit(SortedQueryPager.STATE_HEADER_BYTES));
                SearchBatch.writePlace(new SortedPlace(broken, key), out);
                PagingState changed = withHash(pager, out.toByteArray());
                assertThatThrownBy(() -> new SortedQueryPager(command, changed)).isInstanceOf(InvalidRequestException.class).hasMessageContaining("paging state");
            }
        }
    }

    @Test
    public void testPagingStateOfAnotherQuery()
    {
        createRows();
        for (String other : new String[]{ select("id", DESCENDING, ""),
                                          select("id", "{}", ""),
                                          formatQuery("SELECT id FROM %s") })
        {
            byte[] state = sessionNet().execute(new SimpleStatement(other).setFetchSize(3)).getExecutionInfo().getPagingStateUnsafe();
            assertThat(state).isNotNull();
            assertThatThrownBy(() -> sessionNet().execute(new SimpleStatement(select("id", BY_PRICE, "")).setFetchSize(3).setPagingStateUnsafe(state)))
            .as(other).isInstanceOf(InvalidQueryException.class).hasMessageContaining("paging state");
        }
    }

    private static String next(PartitionIterator rows)
    {
        try (RowIterator partition = rows.next())
        {
            return UTF8Type.instance.compose(partition.partitionKey().getKey());
        }
    }

    private PartitionRangeReadCommand command(String expression, String rest)
    {
        return (PartitionRangeReadCommand) parseReadCommand(select("*", expression, rest));
    }

    private void createManyRows(int rows)
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + '\'');
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": " + i / 7 + '}');
    }

    private static final String BY_N = "{\"sort\": {\"n\": 1}}";

    /**
     * The same rows as in small pages, wherever a limit is.
     */
    @Test
    public void testPagesThatAreTooLargeForTheMemory()
    {
        createManyRows(6300);
        List<String> all = ids(sessionNet().execute(new SimpleStatement(select("id", BY_N, "")).setFetchSize(900)));
        assertThat(all).hasSize(6300).doesNotHaveDuplicates();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        for (int i = 0; i < all.size(); i += 7)
        {
            List<String> tied = new ArrayList<>();
            for (int j = i; j < i + 7; j++)
                tied.add("k" + j);
            tied.sort((a, b) -> table.decorateKey(ByteBufferUtil.bytes(a)).compareTo(table.decorateKey(ByteBufferUtil.bytes(b))));
            assertThat(all.subList(i, i + 7)).isEqualTo(tied);
        }
        for (int[] sizes : new int[][]{ { 0, Integer.MAX_VALUE }, { 5001, 5500 }, { 5700, 5500 }, { 6000, 6000 }, { 6300, 5500 }, { 7000, 6000 } })
        {
            int limit = sizes[0];
            String rest = limit == 0 ? "" : " LIMIT " + limit;
            List<String> expected = all.subList(0, limit == 0 ? 6300 : Math.min(limit, 6300));
            assertThat(ids(sessionNet().execute(new SimpleStatement(select("id", BY_N, rest)).setFetchSize(sizes[1])))).as(rest + ", " + sizes[1]).isEqualTo(expected);
        }
        List<String> internal = new ArrayList<>();
        for (UntypedResultSet.Row row : execute(select("id", BY_N, " LIMIT 5700")))
            internal.add(row.getString("id"));
        assertThat(internal).isEqualTo(all.subList(0, 5700));
        for (int pageSize : new int[]{ 900, 5500, Integer.MAX_VALUE })
            assertThat(sessionNet().execute(new SimpleStatement(select("count(*)", BY_N, "")).setFetchSize(pageSize)).one().getLong(0)).isEqualTo(6300);
    }

    /**
     * The next rows are read when they are asked for, and the pager can go on after any of them.
     */
    @Test
    public void testPagerWhileALargePageIsRead()
    {
        createManyRows(6300);
        List<String> all = ids(sessionNet().execute(new SimpleStatement(select("id", BY_N, "")).setFetchSize(900)));
        PartitionRangeReadCommand command = command(BY_N, " LIMIT 6200");
        SortedQueryPager pager = new SortedQueryPager(command, null);
        ScanningJsonIndex.entriesUntilFailure.set(Integer.MAX_VALUE);
        try (ReadExecutionController controller = command.executionController();
             PartitionIterator rows = pager.fetchPageInternal(PageSize.NONE, controller))
        {
            for (int i = 0; i < 6200; i++)
            {
                assertThat(rows.hasNext()).isTrue();
                if (i == 10)
                    assertThat(Integer.MAX_VALUE - ScanningJsonIndex.entriesUntilFailure.get()).isLessThan(3000);
                assertThat(next(rows)).isEqualTo(all.get(i));
                assertThat(pager.maxRemaining()).isEqualTo(6199 - i);
                assertThat(pager.isExhausted()).isEqualTo(i == 6199);
                if (i % 1500 == 1499)
                    assertThat(page(new SortedQueryPager(command, pager.state()), command)).containsExactly(all.get(i + 1), all.get(i + 2));
            }
            assertThat(rows.hasNext()).isFalse();
        }
        finally
        {
            ScanningJsonIndex.entriesUntilFailure.set(Integer.MAX_VALUE);
        }

        // a page that ends with the last row can't know that, and one that finds no more is the last one
        SortedQueryPager whole = new SortedQueryPager(command(BY_N, ""), null);
        assertThat(count(whole, PageSize.inRows(6300))).isEqualTo(6300);
        assertThat(whole.isExhausted()).isFalse();
        assertThat(count(whole, PageSize.inRows(6300))).isZero();
        assertThat(whole.isExhausted()).isTrue();
        SortedQueryPager longer = new SortedQueryPager(command(BY_N, ""), null);
        assertThat(count(longer, PageSize.NONE)).isEqualTo(6300);
        assertThat(longer.isExhausted()).isTrue();
    }

    @Test
    public void testPageWeightOfALargePage()
    {
        createManyRows(6300);
        List<String> all = ids(sessionNet().execute(new SimpleStatement(select("id", BY_N, "")).setFetchSize(900)));
        try
        {
            Guardrails.instance.setPageWeightThreshold(null, "40KiB");
            ResultSet result = sessionNet().execute(new SimpleStatement(select("id", BY_N, "")).setFetchSize(5500));
            assertThat(result.getAvailableWithoutFetching()).isBetween(1, 5000);
            assertThat(ids(result)).isEqualTo(all);
        }
        finally
        {
            Guardrails.instance.setPageWeightThreshold(null, null);
        }
    }

    private int count(SortedQueryPager pager, PageSize pageSize)
    {
        int count = 0;
        try (ReadExecutionController controller = pager.executionController();
             PartitionIterator rows = pager.fetchPageInternal(pageSize, controller))
        {
            for (; rows.hasNext(); count++)
                next(rows);
        }
        return count;
    }

    /**
     * All rows of a page have one limit of steps together, whose error can come after some of them.
     */
    @Test
    public void testLargePageThatIsTooExpensive()
    {
        createManyRows(6300);
        String select = select("id", BY_N, "");
        int found = 0;
        Meter failures = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).rangeMetrics.failures;
        long failuresBefore = failures.getCount();
        QueryInfoTrackerTest.TestQueryInfoTracker tracker = new QueryInfoTrackerTest.TestQueryInfoTracker(KEYSPACE);
        StorageProxy.instance.registerQueryTracker(tracker);
        // to read a row takes 5,000
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 5000 * 3500))
        {
            assertThatThrownBy(() -> sessionNet().execute(new SimpleStatement(select).setFetchSize(Integer.MAX_VALUE))).isInstanceOf(InvalidQueryException.class)
                                                                                                                       .hasMessageContaining("is too expensive.");
            // as for other reads of a range that fail while their rows are asked for
            assertThat(failures.getCount() - failuresBefore).isEqualTo(1);
            assertThat(tracker.rangeReads.get() + tracker.errorReads.get()).isEqualTo(1);
            PartitionRangeReadCommand command = command(BY_N, "");
            SortedQueryPager pager = new SortedQueryPager(command, null);
            try (ReadExecutionController controller = command.executionController();
                 PartitionIterator rows = pager.fetchPageInternal(PageSize.NONE, controller))
            {
                for (; rows.hasNext(); found++)
                    next(rows);
                fail("All rows were read");
            }
        }
        catch (ExpensiveSearch e)
        {
            assertThat(found).isBetween(1000, 3500);
        }
        finally
        {
            StorageProxy.instance.registerQueryTracker(QueryInfoTracker.NOOP);
        }
    }

    /**
     * As a page over named partitions that is read while its rows are asked for.
     */
    @Test
    public void testReadThatFailsAfterItsBegin()
    {
        createRows();
        SinglePartitionReadCommand.Group group = parseReadCommandGroup("SELECT * FROM %s WHERE id IN ('k1', 'k2')");
        Meter failures = ClientRequestsMetricsProvider.instance.metrics(KEYSPACE).readMetrics.failures;
        long failuresBefore = failures.getCount();
        QueryInfoTrackerTest.TestQueryInfoTracker tracker = new QueryInfoTrackerTest.TestQueryInfoTracker(KEYSPACE);
        StorageProxy.instance.registerQueryTracker(tracker);
        ReadFailureException failure = new ReadFailureException(ConsistencyLevel.ONE, 0, 1, false, Collections.emptyMap());
        try (PartitionIterator rows = StorageProxy.read(group, ConsistencyLevel.ONE, ClientState.forInternalCalls(), Dispatcher.RequestTime.forImmediateExecution(),
                                                        ignored -> new PartitionIterator()
                                                        {
                                                            @Override
                                                            public boolean hasNext()
                                                            {
                                                                throw failure;
                                                            }

                                                            @Override
                                                            public RowIterator next()
                                                            {
                                                                throw failure;
                                                            }

                                                            @Override
                                                            public void close()
                                                            {
                                                            }
                                                        }))
        {
            for (int i = 0; i < 2; i++)
                assertThatThrownBy(rows::hasNext).isSameAs(failure);
        }
        finally
        {
            StorageProxy.instance.registerQueryTracker(QueryInfoTracker.NOOP);
        }
        assertThat(failures.getCount() - failuresBefore).isEqualTo(1);
        assertThat(tracker.reads.get() + tracker.errorReads.get()).isEqualTo(1);
    }

    private static List<String> page(SortedQueryPager pager, ReadCommand command)
    {
        List<String> ids = new ArrayList<>();
        try (ReadExecutionController controller = command.executionController();
             PartitionIterator partitions = pager.fetchPageInternal(PageSize.inRows(2), controller))
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    if (command.metadata().clusteringColumns().isEmpty())
                        ids.add(UTF8Type.instance.compose(partition.partitionKey().getKey()));
                    else
                        ids.add(DecimalType.instance.compose(partition.next().clustering().bufferAt(0)).toPlainString());
                }
            }
        }
        return ids;
    }

    /**
     * Each word has its weights for the paths of the query, whatever byte of them is changed.
     */
    @Test
    public void testChangedPathsOfWords() throws Exception
    {
        try (TextPaths paths = new TextPaths(List.of(new TextPaths.Definition("title", null, null), new TextPaths.Definition("brand", null, null))))
        {
            TextQuery query = paths.query("red shoes", Map.of("title", 1f, "brand", 1f), new TextQuery.Options(false, 0, 0, false, 50));
            byte[] weights;
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                RankedText.stateSerializer.serialize(RankedText.of(query, new TextStatistics(query), false), out, MessagingService.current_version);
                weights = out.toByteArray();
            }
            int accepted = 0;
            for (int i = 0; i < weights.length; i++)
            {
                for (int value = 0; value < 4; value++)
                {
                    byte[] changed = weights.clone();
                    changed[i] = (byte) value;
                    RankedText ranked;
                    try
                    {
                        ranked = RankedText.stateSerializer.deserialize(new DataInputBuffer(changed), MessagingService.current_version);
                    }
                    catch (IOException e)
                    {
                        continue;
                    }
                    if (!ranked.isOf(query))
                        continue;
                    accepted++;
                    for (List<RankedText.Term> word : ranked.termsIn(null, steps -> {}))
                        assertThat(word).extracting(RankedText.Term::path).containsExactly(query.path(0), query.path(1));
                }
            }
            assertThat(accepted).isPositive();
        }
    }

    /**
     * @return the state with another place in it and the right hash
     */
    private static PagingState withPlace(SortedQueryPager pager, DecoratedKey last, SortedPlace place) throws IOException
    {
        PagingState state = pager.state();
        ByteBuffer weights = state.partitionKey.duplicate();
        SortedPlace ofState = SearchBatch.readPlace(new DataInputBuffer(tail(weights, last), true));
        assertThat(ofState.key).isEqualTo(RowKey.of(last));
        weights.limit(weights.limit() - (int) SearchBatch.sizeOfPlace(ofState));
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            out.write(weights.duplicate());
            SearchBatch.writePlace(place, out);
            return withHash(pager, out.toByteArray());
        }
    }

    private static PagingState withHash(SortedQueryPager pager, byte[] state)
    {
        ByteBuffer content = ByteBuffer.wrap(state, SortedQueryPager.STATE_HEADER_BYTES, state.length - SortedQueryPager.STATE_HEADER_BYTES);
        ByteBuffer changed = ByteBuffer.wrap(state);
        changed.putLong(SortedQueryPager.STATE_HEADER_BYTES - Long.BYTES, pager.hash(content));
        return new PagingState(changed, null, pager.state().remaining, 0);
    }

    private static ByteBuffer tail(ByteBuffer state, DecoratedKey key)
    {
        ByteBuffer tail = state.duplicate();
        tail.position(tail.limit() - (int) SearchBatch.sizeOfPlace(new SortedPlace(new byte[Float.BYTES], RowKey.of(key))));
        return tail;
    }

    /**
     * A score is a number of 0 or more, as others have different orders on disk and in memory.
     */
    @Test
    public void testStatesWithPlacesThatNoRowHas() throws IOException
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 5; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, '{\"title\": \"red\", \"name\": \"abc\"}')", "k" + i);
        PartitionRangeReadCommand ranked = (PartitionRangeReadCommand) parseReadCommand(select("*", "{\"query\":{\"match\":{\"title\":\"red\"}}}", " LIMIT 5"));
        SortedQueryPager pager = new SortedQueryPager(ranked, null);
        List<String> first = page(pager, ranked);
        DecoratedKey last = ranked.metadata().partitioner.decorateKey(ByteBufferUtil.bytes(first.get(1)));
        assertThat(page(new SortedQueryPager(ranked, withPlace(pager, last, new SortedPlace(SortedPlace.scoreKey(100), RowKey.of(last)))), ranked)).isEqualTo(first);
        assertThat(page(new SortedQueryPager(ranked, withPlace(pager, last, new SortedPlace(SortedPlace.scoreKey(0), RowKey.of(last)))), ranked)).isEmpty();
        for (float score : new float[]{ Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, -1 })
        {
            PagingState changed = withPlace(pager, last, new SortedPlace(SortedPlace.scoreKey(score), RowKey.of(last)));
            assertThatThrownBy(() -> new SortedQueryPager(ranked, changed)).as("" + score).isInstanceOf(InvalidRequestException.class);
        }

        PartitionRangeReadCommand sorted = (PartitionRangeReadCommand) parseReadCommand(select("*", "{\"sort\": {\"name\": 1}}", ""));
        SortedQueryPager byName = new SortedQueryPager(sorted, null);
        page(byName, sorted);
        for (int keyBytes : new int[]{ 30 << 10, 40 << 10 })
        {
            byte[] state;
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                out.write(byName.state().partitionKey.duplicate().limit(SortedQueryPager.STATE_HEADER_BYTES));
                SearchBatch.writePlace(new SortedPlace(new byte[]{ 1 }, RowKey.of(sorted.metadata().partitioner.decorateKey(ByteBuffer.allocate(keyBytes)))), out);
                state = out.toByteArray();
            }
            // more than 36 KB is no state, whatever is in it
            assertThat(CheckedMemory.read(keyBytes + " bytes", () -> new SortedQueryPager(sorted, withHash(byName, state)))).isEqualTo(keyBytes == 30 << 10);
        }
    }

    /**
     * A length in a state is one of what is left, at most.
     */
    @Test
    public void testLargeLengthsInStates() throws IOException
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, brand'}");
        for (int i = 0; i < 9; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"name\": \"n" + i + "\", \"title\": \"red shoe" + (char) ('a' + i) + "\", \"brand\": \"red" + i + "\"}");
        for (String expression : new String[]{ "{\"sort\": {\"name\": 1}}",
                                               "{\"sort\": {\"$search\": {\"query\": \"red sho\", \"path\": [\"title\", \"brand\"], \"prefix\": true, \"maxExpansions\": 5}}}" })
        {
            PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand(select("*", expression, " LIMIT 8"));
            SortedQueryPager pager = new SortedQueryPager(command, null);
            page(pager, command);
            byte[] state = ByteBufferUtil.getArray(pager.state().partitionKey);
            assertThat(CheckedMemory.read("the state", () -> new SortedQueryPager(command, withHash(pager, state)))).isTrue();
            for (int offset = SortedQueryPager.STATE_HEADER_BYTES; offset < state.length; offset++)
            {
                for (int length : new int[]{ state.length - offset, 1 << 16, CheckedMemory.LARGE })
                {
                    for (boolean hasRest : new boolean[]{ true, false })
                    {
                        byte[] changed = CheckedMemory.withNumber(state, offset, length, hasRest);
                        CheckedMemory.read(expression + " with " + length + " at " + offset, () -> new SortedQueryPager(command, withHash(pager, changed)));
                    }
                }
            }
        }
    }

    /**
     * A changed state with a matching hash is refused, or gives a page of the rows that the query finds.
     */
    @Test
    public void testChangedStatesWithTheirHash() throws IOException
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title, brand'}");
        for (int i = 0; i < 9; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": " + i + ", \"title\": \"red shoe" + (char) ('a' + i) + "\", \"brand\": \"red" + i + "\"}");
        String search = "\"sort\": {\"$search\": {\"query\": \"red sho\", \"path\": {\"title\": 2, \"brand\": 1}, \"prefix\": true, \"maxExpansions\": 5}}";
        String ofOtherWords = "{\"sort\": {\"$search\": {\"query\": \"sho\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}";
        int accepted = 0;
        for (String expression : new String[]{ '{' + search + '}', "{\"filter\": {\"n\": {\"$gte\": 0}}, " + search + '}', ofOtherWords })
        {
            PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand(select("*", expression, " LIMIT 8"));
            SortedQueryPager pager = new SortedQueryPager(command, null);
            List<String> first = page(pager, command);
            // the best words have two rows
            if (expression.equals(ofOtherWords))
                first.addAll(page(pager, command));
            PagingState state = pager.state();
            assertThat(page(new SortedQueryPager(command, state), command)).hasSize(2).doesNotContainAnyElementsOf(first);

            Random random = new Random(1);
            for (int i = 0; i < 300; i++)
            {
                ByteBuffer changed = ByteBufferUtil.clone(state.partitionKey);
                int content = changed.position() + SortedQueryPager.STATE_HEADER_BYTES;
                int offset = content + random.nextInt(changed.limit() - content);
                changed.put(offset, (byte) (changed.get(offset) ^ (1 + random.nextInt(255))));
                byte[] bytes = ByteBufferUtil.getArray(changed);
                if (random.nextInt(4) == 0)
                    bytes = CheckedMemory.withNumber(bytes, SortedQueryPager.STATE_HEADER_BYTES + random.nextInt(bytes.length - SortedQueryPager.STATE_HEADER_BYTES), random.nextInt(CheckedMemory.LARGE), true);
                try
                {
                    assertThat(page(new SortedQueryPager(command, withHash(pager, bytes)), command)).hasSizeLessThanOrEqualTo(2);
                    accepted++;
                }
                catch (InvalidRequestException e)
                {
                    assertThat(e).hasMessageContaining("The paging state is not of this query");
                }
            }
        }
        // another score or token is another place to go on from
        assertThat(accepted).isPositive();
    }

    /**
     * A state says whether the rows of the best words are over, and has the words of a search for the others only then.
     */
    @Test
    public void testOtherWordsInStates() throws IOException
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 9; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"shoe" + (char) ('a' + i / 3) + "\"}");
        String expression = "{\"sort\": {\"$search\": {\"query\": \"sho\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 1}}}";
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand(select("*", expression, " LIMIT 9"));
        SortedQueryPager pager = new SortedQueryPager(command, null);
        int place = SortedQueryPager.STATE_HEADER_BYTES + 1;
        for (int page = 0; page < 2; page++)
        {
            page(pager, command);
            byte[] state = ByteBufferUtil.getArray(pager.state().partitionKey);
            // later, and then searched
            assertThat(state[place]).isEqualTo((byte) (page == 0 ? 1 : 3));
            for (int other = -1; other < 5; other++)
            {
                byte[] changed = state.clone();
                changed[place] = (byte) other;
                boolean isValid = page == 0 ? other >= 0 && other < 3 : other == 3;
                if (isValid)
                    // the best word has one row more
                    assertThat(page(new SortedQueryPager(command, withHash(pager, changed)), command)).as("%s on page %s", other, page).hasSize(page == 0 && other != 1 ? 1 : 2);
                else
                    assertThatThrownBy(() -> new SortedQueryPager(command, withHash(pager, changed))).as("%s on page %s", other, page).isInstanceOf(InvalidRequestException.class);
            }
        }
    }

    /**
     * The clustering restored from a state is checked against the table.
     */
    @Test
    public void testClusteringsInStates() throws IOException
    {
        createTable("CREATE TABLE %s (id text, c decimal, d text, doc text, PRIMARY KEY (id, c, d))");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + '\'');
        for (int i = 0; i < 9; i++)
            execute("INSERT INTO %s (id, c, d, doc) VALUES ('k', " + i + ", 'd', '{\"n\": 1}')");
        SinglePartitionReadCommand command = (SinglePartitionReadCommand) parseReadCommand(select("*", "{\"sort\": {\"n\": 1}}", "").replace(" WHERE ", " WHERE id = 'k' AND "));
        SinglePartitionReadCommand.Group group = SinglePartitionReadCommand.Group.one(command);
        SortedQueryPager pager = new SortedQueryPager(group, null);
        assertThat(page(pager, command)).hasSize(2);
        PagingState state = pager.state();
        assertThat(page(new SortedQueryPager(group, state), command)).containsExactly("2", "3");

        Random random = new Random(1);
        int accepted = 0;
        int refused = 0;
        for (int i = 0; i < 300; i++)
        {
            byte[] changed = ByteBufferUtil.getArray(state.partitionKey);
            changed[changed.length - 1 - random.nextInt(8)] ^= 1 + random.nextInt(255);
            if (random.nextInt(4) == 0)
                changed = CheckedMemory.withNumber(changed, SortedQueryPager.STATE_HEADER_BYTES + random.nextInt(changed.length - SortedQueryPager.STATE_HEADER_BYTES), random.nextInt(CheckedMemory.LARGE), true);
            try
            {
                assertThat(page(new SortedQueryPager(group, withHash(pager, changed)), command)).hasSizeLessThanOrEqualTo(2);
                accepted++;
            }
            catch (InvalidRequestException e)
            {
                assertThat(e).hasMessageContaining("The paging state is not of this query");
                refused++;
            }
        }
        assertThat(accepted).isPositive();
        assertThat(refused).isPositive();

        // the last value is a text, which has to be UTF-8
        byte[] bytes = ByteBufferUtil.getArray(state.partitionKey);
        byte[] invalid = bytes.clone();
        invalid[invalid.length - 1] = (byte) 0xFF;
        assertThatThrownBy(() -> new SortedQueryPager(group, withHash(pager, invalid))).isInstanceOf(InvalidRequestException.class).hasMessageContaining("The paging state is not of this query");

        // decimals of any exponent are values of the table
        int exponent = Bytes.lastIndexOf(bytes, (byte) 5) + 1;
        for (byte first : new byte[]{ Byte.MIN_VALUE, Byte.MAX_VALUE, 1, -1 })
        {
            byte[] changed = bytes.clone();
            changed[exponent] = first;
            List<String> next = page(new SortedQueryPager(group, withHash(pager, changed)), command);
            if (first < 0)
                assertThat(next).isEmpty();
            else
                assertThat(next).containsExactly("1", "2");
        }
    }

    /**
     * The key of the last row is in the state, which has less room than a key can take.
     */
    @Test
    public void testKeysThatAreTooLongForAState()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 4; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "x".repeat(40_000) + i, "{\"n\": " + i + ", \"title\": \"red\"}");
        for (String expression : new String[]{ "{\"sort\": {\"n\": 1}}", "{\"query\":{\"match\":{\"title\":\"red\"}}}" })
        {
            PartitionRangeReadCommand command = (PartitionRangeReadCommand) parseReadCommand(select("*", expression, " LIMIT 4"));
            SortedQueryPager pager = new SortedQueryPager(command, null);
            assertThat(page(pager, command)).hasSize(2);
            assertThatThrownBy(pager::state).as(expression).isInstanceOf(InvalidRequestException.class)
                                            .hasMessageContaining("key of its last row has 40001 bytes").hasMessageContaining("limit is 32767");
            assertThat(ids(sessionNet().execute(new SimpleStatement(select("id", expression, " LIMIT 4")).setFetchSize(5000)))).hasSize(4);
        }
    }

    /**
     * Protocol 3 has two bytes with a sign for the length of the key, which is the state here.
     */
    @Test
    public void testLongStatesInProtocol3()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + '\'');
        for (int length : new int[]{ 32_600, 33_000 })
        {
            execute("TRUNCATE %s");
            for (int i = 0; i < 4; i++)
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "x".repeat(length) + i, "{\"n\": " + i + '}');
            PartitionRangeReadCommand command = (PartitionRangeReadCommand) parseReadCommand(select("*", "{\"sort\": {\"n\": 1}}", " LIMIT 4"));
            SortedQueryPager pager = new SortedQueryPager(command, null);
            assertThat(page(pager, command)).hasSize(2);
            if (length > Short.MAX_VALUE)
            {
                assertThatThrownBy(pager::state).isInstanceOf(InvalidRequestException.class);
                continue;
            }
            PagingState state = PagingState.deserialize(pager.state().serialize(ProtocolVersion.V3), ProtocolVersion.V3);
            assertThat(page(new SortedQueryPager(command, state), command)).hasSize(2);
        }
    }

    @Test
    public void testPagerWithAnotherLimitAfterTheLastRow()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + '\'');
        execute("INSERT INTO %s (id, doc) VALUES ('a', '{\"n\": 1}')");
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) parseReadCommand(select("*", "{\"sort\": {\"n\": 1}}", " LIMIT 4"));
        SortedQueryPager pager = new SortedQueryPager(command, null);
        assertThat(page(pager, command)).hasSize(1);
        assertThat(pager.isExhausted()).isTrue();
        assertThat(pager.withUpdatedLimit(DataLimits.cqlLimits(3)).isExhausted()).isTrue();
    }

    /**
     * A state has the rows of a filter that keeps few of them, which are at most 1,000 on a node.
     */
    @Test
    public void testFewRowsInStates() throws IOException
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 9; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": " + i % 2 + ", \"title\": \"shoe" + (char) ('a' + i) + "\"}");
        String expression = "{\"filter\": {\"n\": 0}, \"sort\": {\"$search\": {\"query\": \"sho\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}";
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand(select("*", expression, " LIMIT 8"));
        SortedQueryPager pager = new SortedQueryPager(command, null);
        List<String> first = page(pager, command);
        byte[] state = ByteBufferUtil.getArray(pager.state().partitionKey);
        assertThat(state[SortedQueryPager.STATE_HEADER_BYTES]).isEqualTo((byte) 6);
        for (int rows : new int[]{ 0, 1, 5, 1000 })
        {
            byte[] changed = CheckedMemory.withNumber(state, SortedQueryPager.STATE_HEADER_BYTES, rows + 1, true);
            assertThat(page(new SortedQueryPager(command, withHash(pager, changed)), command)).as("" + rows).hasSize(2).doesNotContainAnyElementsOf(first);
        }
        byte[] tooMany = CheckedMemory.withNumber(state, SortedQueryPager.STATE_HEADER_BYTES, 1002, true);
        assertThatThrownBy(() -> new SortedQueryPager(command, withHash(pager, tooMany))).isInstanceOf(InvalidRequestException.class);

        // also if all words count, as soon as they are more than a search with several words takes
        String allWords = expression.replace(", \"maxExpansions\": 2", "");
        for (int words : new int[]{ 20, 30 })
        {
            for (int i = 0; i < 9; i++)
            {
                int from = i * words;
                String title = IntStream.range(from, from + words).mapToObj(word -> "shoe" + Integer.toString(word + 100, 26)).collect(Collectors.joining(" "));
                execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": " + i % 2 + ", \"title\": \"" + title + "\"}");
            }
            PartitionRangeReadCommand ofAllWords = (PartitionRangeReadCommand) searchCommand(select("*", allWords, " LIMIT 8"));
            SortedQueryPager other = new SortedQueryPager(ofAllWords, null);
            assertThat(page(other, ofAllWords)).hasSize(first.size());
            assertThat(ByteBufferUtil.getArray(other.state().partitionKey)[SortedQueryPager.STATE_HEADER_BYTES]).as(words + " words of each row").isEqualTo((byte) (words == 20 ? 0 : 6));
        }
    }

    /**
     * The number of rows in a state can be stale or changed. A node doesn't read all rows of a filter
     * that keeps many.
     */
    @Test
    public void testManyRowsInsteadOfFew() throws IOException
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < 26; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"n\": 0, \"title\": \"shoe" + (char) ('a' + i) + "\"}");
        String expression = "{\"filter\": {\"n\": 0}, \"sort\": {\"$search\": {\"query\": \"sho\", \"path\": \"title\", \"prefix\": true, \"maxExpansions\": 2}}}";
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) searchCommand(select("*", expression, " LIMIT 1000"));
        SortedQueryPager pager = new SortedQueryPager(command, null);
        page(pager, command);
        for (int i = 0; i < 12_000; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, '{\"n\": 0, \"title\": \"other\"}')", "o" + i);
        byte[] state = CheckedMemory.withNumber(ByteBufferUtil.getArray(pager.state().partitionKey), SortedQueryPager.STATE_HEADER_BYTES, 6, true);
        ScanningJsonIndex.filteredRows.set(0);
        assertThatThrownBy(() -> page(new SortedQueryPager(command, withHash(pager, state)), command)).isInstanceOf(ExpensiveSearch.class)
                                                                                                      .hasMessageContaining("Start it again from its first page");
        assertThat(ScanningJsonIndex.filteredRows.getAndSet(0)).isBetween(5000, 10_001);
    }
}
