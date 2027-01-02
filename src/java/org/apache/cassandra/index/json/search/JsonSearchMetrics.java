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

import com.codahale.metrics.Counter;
import com.codahale.metrics.Gauge;

import org.apache.cassandra.index.sai.json.UpdatedRowsCache;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.metrics.MetricNameFactory;

import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Of the searches on JSON indexes.
 */
public final class JsonSearchMetrics
{
    private static final MetricNameFactory factory = new DefaultNameFactory("JsonSearch");

    /** Requests of searches that this node has ended because of their work. */
    public static final Counter endedByLimit = Metrics.counter(factory.createMetricName("EndedByLimit"));
    /** Requests of searches that this node has ended because most of their time was over, after a part of the work that they may take. */
    public static final Counter endedLate = Metrics.counter(factory.createMetricName("EndedLate"));
    /** Requests of ranked searches that found no place on this node, as it had too many others. */
    public static final Counter turnedAway = Metrics.counter(factory.createMetricName("TurnedAway"));
    /** Requests of searches that this node has refused, as it was still comparing the SSTables of an index of rows. */
    public static final Counter notCompared = Metrics.counter(factory.createMetricName("NotCompared"));
    /** Rows that were read ahead for a search which ended before it needed them. */
    public static final Counter unusedRows = Metrics.counter(factory.createMetricName("UnusedRows"));

    /** Ranked searches of this coordinator in which more words match the start of a word than are searched for. */
    public static final Counter bestWordsOfPrefix = Metrics.counter(factory.createMetricName("BestWordsOfPrefix"));
    /** Ranked searches of this coordinator in which more words are near to a fuzzy one than are searched for. */
    public static final Counter bestWordsOfFuzzy = Metrics.counter(factory.createMetricName("BestWordsOfFuzzy"));

    /** Entries that the cache of filters has thrown out for others. */
    public static final Counter evictedFilters = Metrics.counter(factory.createMetricName("EvictedFilters"));
    /** How often a search found no room for what it would have kept of updated rows, and how often something went for others. */
    public static final Counter refusedUpdatedRows = Metrics.counter(factory.createMetricName("RefusedUpdatedRows"));
    public static final Counter evictedUpdatedRows = Metrics.counter(factory.createMetricName("EvictedUpdatedRows"));
    /** What searches of updated rows keep for the next ones. */
    public static final Gauge<Long> updatedRowsCacheBytes = Metrics.register(factory.createMetricName("UpdatedRowsCacheBytes"), UpdatedRowsCache::bytes);

    private JsonSearchMetrics()
    {
    }
}
