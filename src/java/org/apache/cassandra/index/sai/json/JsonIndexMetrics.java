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

import com.codahale.metrics.Gauge;

import org.apache.cassandra.index.sai.AttachedIndex;
import org.apache.cassandra.index.sai.metrics.AbstractMetrics;

import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

/**
 * Those of the metrics of {@link org.apache.cassandra.index.sai.metrics.IndexMetrics} that a JSON index has, with the same names.
 */
final class JsonIndexMetrics extends AbstractMetrics
{
    JsonIndexMetrics(JsonIndexGroup group)
    {
        super(group.cfs.getKeyspaceName(), group.cfs.name, group.index.getIndexMetadata().name, "IndexMetrics");

        Metrics.register(createMetricName("DiskUsedBytes"), (Gauge<Long>) () -> diskUsedBytes(group.index));
        Metrics.register(createMetricName("SSTableCellCount"), (Gauge<Long>) () -> cellCount(group.index));
        Metrics.register(createMetricName("SSTablesWithoutIndex"), (Gauge<Integer>) () -> sstablesWithoutIndex(group.index));
        Metrics.register(createMetricName("MemtableOnHeapIndexBytes"), (Gauge<Long>) group::memtableBytesOnHeap);
        Metrics.register(createMetricName("MemtableOffHeapIndexBytes"), (Gauge<Long>) group::memtableBytesOffHeap);
        if (group.areMerged())
        {
            Metrics.register(createMetricName("SSTableRowsInParts"), (Gauge<Long>) group.segments.sharedRows::count);
            Metrics.register(createMetricName("SkippedPartsBytes"), (Gauge<Long>) group.withoutPlace::bytes);
        }
    }

    private static long diskUsedBytes(JsonIndex index)
    {
        long bytes = 0;
        for (AttachedIndex.SSTableState state : index.sstables())
            bytes += state.status == AttachedIndex.SSTableStatus.READY ? state.diskSize() : 0;
        return bytes;
    }

    private static long cellCount(JsonIndex index)
    {
        long documents = 0;
        for (AttachedIndex.SSTableState state : index.sstables())
            documents += state.cellCount == null ? 0 : state.cellCount;
        return documents;
    }

    private static int sstablesWithoutIndex(JsonIndex index)
    {
        int without = 0;
        for (AttachedIndex.SSTableState state : index.sstables())
            without += state.status == AttachedIndex.SSTableStatus.READY ? 0 : 1;
        return without;
    }
}
