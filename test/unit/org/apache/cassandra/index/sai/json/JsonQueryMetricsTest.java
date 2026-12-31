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

package org.apache.cassandra.index.sai.json;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import javax.management.ObjectName;

import org.junit.Before;
import org.junit.Test;

import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.distributed.shared.WithProperties;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What the metrics of a JSON index tell of its searches.
 */
public class JsonQueryMetricsTest extends SegmentsOfSSTablesTester
{
    private static final int KIND = ROWS / 5;

    @Before
    public void connectToMetrics() throws Exception
    {
        startJMXServer();
        createMBeanServerConnection();
    }

    @Override
    protected String indexOptions()
    {
        return "{'text_paths': 'text', 'index_analyzer': 'whitespace'}";
    }

    private long total(String name)
    {
        return ((Number) getMetricValue(objectName(name, KEYSPACE, currentTable(), index, "TableQueryMetrics"))).longValue();
    }

    private long tableTotal(String name)
    {
        return ((Number) getMetricValue(objectNameNoIndex(name, KEYSPACE, currentTable(), "TableQueryMetrics"))).longValue();
    }

    private Map<String, Long> totals()
    {
        Map<String, Long> totals = new LinkedHashMap<>();
        for (String name : new String[]{ "TotalQueriesCompleted", "TotalRowsFetched", "TotalRowsReturned", "TotalQueryTimeouts" })
            totals.put(name, total(name));
        return totals;
    }

    private void assertCounted(Map<String, Long> before, long queries, long rowsFetched, long rowsReturned)
    {
        Map<String, Long> after = totals();
        assertThat(after.get("TotalQueriesCompleted") - before.get("TotalQueriesCompleted")).as("queries").isEqualTo(queries);
        assertThat(after.get("TotalRowsFetched") - before.get("TotalRowsFetched")).as("rows fetched").isEqualTo(rowsFetched);
        assertThat(after.get("TotalRowsReturned") - before.get("TotalRowsReturned")).as("rows returned").isEqualTo(rowsReturned);
        assertThat(after.get("TotalQueryTimeouts")).as("timeouts").isEqualTo(before.get("TotalQueryTimeouts"));
    }

    @Test
    public void testRowsOfSearches() throws Exception
    {
        createTableWithSegments(2);
        Map<String, Long> before = totals();
        assertThat(ids("{\"filter\": {\"kind\": 1}}")).hasSize(KIND);
        assertCounted(before, 1, KIND, KIND);

        before = totals();
        assertThat(ids("{\"filter\": {\"kind\": 1}, \"sort\": {\"price\": 1}}")).hasSize(KIND);
        assertCounted(before, 1, KIND, KIND);

        // the index leaves the row out without a read
        before = totals();
        assertThat(ids("{\"filter\": {\"kind\": 7}}")).isEmpty();
        assertCounted(before, 1, 0, 0);

        for (String histogram : new String[]{ "QueryLatency", "RowsFetched", "RowsReturned", "SearchSteps", "SSTableIndexesHit" })
            assertThat(getMBeanAttribute(objectName(histogram, KEYSPACE, currentTable(), index, "PerQuery"), "Count")).as(histogram).isEqualTo(3L);
        assertThat(getMBeanAttribute(objectName("SSTableIndexesHit", KEYSPACE, currentTable(), index, "PerQuery"), "Max")).isEqualTo(2L);
        // each row that was read is several steps
        assertThat((Long) getMBeanAttribute(objectName("SearchSteps", KEYSPACE, currentTable(), index, "PerQuery"), "Max")).isGreaterThan(KIND);
    }

    /**
     * The counters stay without the histograms.
     */
    @Test
    public void testHistogramsEnabledAndDisabled() throws Exception
    {
        for (boolean histograms : new boolean[]{ true, false })
        {
            for (boolean latency : new boolean[]{ true, false })
            {
                String as = "histograms " + histograms + ", latency " + latency;
                try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.SAI_HISTOGRAMS_ENABLED, histograms)
                                                                     .set(CassandraRelevantProperties.SAI_ALL_QUERIES_LATENCY_HISTOGRAM_ENABLED, latency))
                {
                    createTableWithSegments(1);
                    assertThat(ids("{\"filter\": {\"kind\": 1}}")).hasSize(KIND);
                }
                assertThat(total("TotalQueriesCompleted")).as(as).isEqualTo(1);
                assertThat(total("TotalRowsFetched")).as(as).isEqualTo(KIND);
                assertThat(total("TotalRowsReturned")).as(as).isEqualTo(KIND);
                for (String name : new String[]{ "SSTableIndexesHit", "RowsFetched", "RowsReturned", "SearchSteps", "QueryLatency" })
                {
                    ObjectName histogram = objectName(name, KEYSPACE, currentTable(), index, "PerQuery");
                    boolean isThere = histograms || latency && name.equals("QueryLatency");
                    assertThat(isMetricPresent(histogram)).as(name + " with " + as).isEqualTo(isThere);
                    if (isThere)
                        assertThat(getMBeanAttribute(histogram, "Count")).as(name + " with " + as).isEqualTo(1L);
                }
            }
        }
    }

    /**
     * Too many words begin with the letter, so a search for them reads the few rows of the filter.
     */
    @Test
    public void testRowsThatAreReadForFewHits()
    {
        createTableWithSegments(1);
        Map<String, Long> before = totals();
        String expression = "{\"filter\": {\"price\": {\"$lt\": 50}}, \"sort\": {\"$search\": {\"query\": \"word1\", \"prefix\": true, \"path\": \"text\", \"maxExpansions\": 2}}}";
        int found = executeSearch("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT 100").size();
        long rows = total("TotalRowsFetched") - before.get("TotalRowsFetched");
        assertThat(found).isPositive();
        assertThat(total("TotalRowsReturned") - before.get("TotalRowsReturned")).isEqualTo(found);
        assertThat(rows).isGreaterThan(found);
    }

    /**
     * The word is there five times and in each fifth document, so its counts add up to all documents.
     */
    @Test
    public void testRowsThatAreReadWithoutAWord()
    {
        createTableWithSegments(1);
        List<String> expected = ids("{\"filter\": {\"price\": {\"$lt\": 50}, \"kind\": {\"$ne\": 1}}}");
        String match = "{\"match\":{\"text\":\"kind1 kind1 kind1 kind1 kind1\"}}";
        Map<String, Long> before = totals();
        assertThat(ids("{\"query\":{\"bool\":{\"filter\":{\"range\":{\"price\":{\"lt\":50}}},\"must_not\":" + match + "}}}")).containsExactlyInAnyOrderElementsOf(expected);
        assertCounted(before, 1, expected.size(), expected.size());
    }

    @Test
    public void testSearchThatFails()
    {
        createTableWithSegments(1);
        for (String sort : new String[]{ "", ", \"sort\": {\"price\": 1}" })
        {
            Map<String, Long> before = totals();
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 100_000))
            {
                assertThatThrownBy(() -> ids("{\"filter\": {\"kind\": 1}" + sort + '}')).isInstanceOf(InvalidQueryException.class).hasMessageContaining("too expensive");
            }
            assertThat(total("TotalQueriesCompleted") - before.get("TotalQueriesCompleted")).as(sort).isEqualTo(1);
            assertThat(total("TotalRowsFetched") - before.get("TotalRowsFetched")).as(sort).isLessThan(KIND);
        }
    }

    @Test
    public void testFilterThatNothingMatches()
    {
        createTableWithSegments(1);
        for (String sort : new String[]{ "", ", \"sort\": {\"price\": 1}" })
        {
            Map<String, Long> before = totals();
            assertThat(ids("{\"filter\": {\"kind\": {\"$in\": []}}" + sort + '}')).isEmpty();
            assertCounted(before, 1, 0, 0);
        }
    }

    @Test
    public void testVectorSearch() throws Exception
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, v vector<float, 2>)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
        for (int i = 0; i < 20; i++)
        {
            execute("INSERT INTO %s (id, doc, v) VALUES (?, ?, ?)", "k" + i, "{\"kind\": " + i % 2 + '}', vector(1f, (float) i));
            if (i % 10 == 9)
                flush();
        }
        for (String expression : new String[]{ "{}", "{\"filter\": {\"kind\": 1}}" })
        {
            Map<String, Long> before = totals();
            long queries = tableTotal("TotalQueriesCompleted");
            long returned = tableTotal("TotalRowsReturned");
            long fetched = tableTotal("TotalRowsFetched");
            assertThat(executeSearch("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') ORDER BY v ANN OF [1, 1] LIMIT 5")).hasSize(5);
            assertCounted(before, 0, 0, 0);
            assertThat(tableTotal("TotalQueriesCompleted") - queries).as(expression).isEqualTo(1);
            assertThat(tableTotal("TotalRowsReturned") - returned).as(expression).isEqualTo(5);
            assertThat(tableTotal("TotalRowsFetched") - fetched).as(expression).isGreaterThanOrEqualTo(5);
            assertThat(getMBeanAttribute(objectNameNoIndex("SSTableIndexesHit", KEYSPACE, currentTable(), "PerQuery"), "Min")).as(expression).isEqualTo(2L);
        }
    }

    /**
     * As a replica reads, for a query whose time is over when the last row was read.
     */
    @Test
    public void testSearchThatTimesOutAndIsClosedTwice()
    {
        createTableWithSegments(1);
        for (boolean isOver : new boolean[]{ false, true })
        {
            Map<String, Long> before = totals();
            ReadCommand command = parseReadCommand("SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": {\"kind\": 1}}')");
            long timeout = TimeUnit.SECONDS.toNanos(100);
            command.setMonitoringTime(approxTime.now(), false, timeout, timeout);
            try (ReadExecutionController controller = command.executionController())
            {
                UnfilteredPartitionIterator rows = command.indexSearcher().search(controller);
                for (int i = 0; i < 10; i++)
                    rows.next().close();
                if (isOver)
                    command.setMonitoringTime(Math.max(0, approxTime.now() - 2 * approxTime.error()), false, 0, 0);
                rows.close();
                rows.close();
            }
            assertThat(total("TotalQueriesCompleted") - before.get("TotalQueriesCompleted")).isEqualTo(1);
            assertThat(total("TotalQueryTimeouts") - before.get("TotalQueryTimeouts")).isEqualTo(isOver ? 1 : 0);
        }
    }

    @Test
    public void testIndexThatIsCreatedAgain()
    {
        createTableWithSegments(1);
        ids("{\"filter\": {\"kind\": 1}}");
        dropIndex("DROP INDEX %s." + index);
        createIndex("CREATE CUSTOM INDEX " + index + " ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
        assertThat(total("TotalQueriesCompleted")).isZero();
        Map<String, Long> before = totals();
        ids("{\"filter\": {\"kind\": 1}}");
        assertCounted(before, 1, KIND, KIND);
    }

    @Test
    public void testDrop()
    {
        createTableWithSegments(1);
        createIndex("CREATE CUSTOM INDEX ON %s (other) USING 'StorageAttachedIndex'");
        dropIndex("DROP INDEX %s." + index);
        assertMetricDoesNotExist(objectName("TotalRowsFetched", KEYSPACE, currentTable(), index, "TableQueryMetrics"));
        assertMetricExists(objectNameNoIndex("TotalRowsFetched", KEYSPACE, currentTable(), "TableQueryMetrics"));
    }
}
