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

import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.codahale.metrics.Counter;
import com.codahale.metrics.Histogram;
import com.codahale.metrics.Timer;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.index.json.search.SearchCounts;
import org.apache.cassandra.index.sai.metrics.AbstractMetrics;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;

import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Those of the metrics of {@link TableQueryMetrics} that the searches of a JSON index have, with the same names, and the steps of a search.
 */
final class JsonQueryMetrics extends AbstractMetrics
{
    @Nullable
    final Timer queryLatency;
    /** The four are {@code null} if {@link CassandraRelevantProperties#SAI_HISTOGRAMS_ENABLED} is false. */
    @Nullable
    final Histogram sstablesHit;
    @Nullable
    final Histogram rowsFetched;
    @Nullable
    final Histogram rowsReturned;
    @Nullable
    final Histogram searchSteps;
    final Counter totalRowsFetched;
    final Counter totalRowsReturned;
    final Counter totalQueriesCompleted;
    final Counter totalQueryTimeouts;
    final Counter countedFromLists;
    final Counter countedByReading;

    JsonQueryMetrics(String keyspace, String table, String index)
    {
        super(keyspace, table, index, TableQueryMetrics.PerQuery.METRIC_TYPE);

        boolean hasHistograms = CassandraRelevantProperties.SAI_HISTOGRAMS_ENABLED.getBoolean();
        queryLatency = hasHistograms || CassandraRelevantProperties.SAI_ALL_QUERIES_LATENCY_HISTOGRAM_ENABLED.getBoolean()
                       ? Metrics.timer(createMetricName("QueryLatency"))
                       : null;
        sstablesHit = hasHistograms ? Metrics.histogram(createMetricName("SSTableIndexesHit"), false) : null;
        rowsFetched = hasHistograms ? Metrics.histogram(createMetricName("RowsFetched"), false) : null;
        rowsReturned = hasHistograms ? Metrics.histogram(createMetricName("RowsReturned"), false) : null;
        searchSteps = hasHistograms ? Metrics.histogram(createMetricName("SearchSteps"), false) : null;

        totalRowsFetched = Metrics.counter(createMetricName("TotalRowsFetched", TableQueryMetrics.PerTable.METRIC_TYPE));
        totalRowsReturned = Metrics.counter(createMetricName("TotalRowsReturned", TableQueryMetrics.PerTable.METRIC_TYPE));
        totalQueriesCompleted = Metrics.counter(createMetricName("TotalQueriesCompleted", TableQueryMetrics.PerTable.METRIC_TYPE));
        countedFromLists = Metrics.counter(createMetricName("CountedFromLists", TableQueryMetrics.PerTable.METRIC_TYPE));
        countedByReading = Metrics.counter(createMetricName("CountedByReading", TableQueryMetrics.PerTable.METRIC_TYPE));
        totalQueryTimeouts = Metrics.counter(createMetricName("TotalQueryTimeouts", TableQueryMetrics.PerTable.METRIC_TYPE));
    }

    void record(SearchCounts search)
    {
        if (queryLatency != null)
            queryLatency.update(search.elapsedNanos, TimeUnit.NANOSECONDS);
        if (sstablesHit != null)
        {
            sstablesHit.update(search.sstables);
            rowsFetched.update(search.rowsRead);
            rowsReturned.update(search.rowsFound);
            searchSteps.update(search.steps);
        }

        totalRowsFetched.inc(search.rowsRead);
        totalRowsReturned.inc(search.rowsFound);
        totalQueriesCompleted.inc();
        if (search.isTimedOut)
            totalQueryTimeouts.inc();
    }
}
