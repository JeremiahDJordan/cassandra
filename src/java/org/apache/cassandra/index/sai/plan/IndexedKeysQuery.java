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

package org.apache.cassandra.index.sai.plan;

import java.io.IOError;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.CloseableIterator;

/// A planned SAI query whose rows are fetched by the caller rather than by [StorageAttachedIndexSearcher], as the
/// trie read path does. It runs the same planning, retries and guardrails as the searcher, and the caller must end it
/// with [#finish()] or [#abort()] to release the referenced index views.
public final class IndexedKeysQuery
{
    private static final Logger logger = LoggerFactory.getLogger(IndexedKeysQuery.class);

    private final ReadCommand command;
    private final QueryController controller;
    private final QueryContext queryContext;
    private final FilterTree filterTree;
    @Nullable
    private final Orderer ordering;
    private final Iterator<? extends PrimaryKey> keys;
    // The ranges that this node replicates according to the coordinator of a top-K query, or null if it didn't send them
    @Nullable
    private final ReplicatedRanges replicatedRanges;

    private IndexedKeysQuery(ReadCommand command,
                             QueryController controller,
                             QueryContext queryContext,
                             FilterTree filterTree,
                             @Nullable Orderer ordering,
                             Iterator<? extends PrimaryKey> keys)
    {
        this.command = command;
        this.controller = controller;
        this.queryContext = queryContext;
        this.filterTree = filterTree;
        this.ordering = ordering;
        this.keys = keys;
        this.replicatedRanges = command instanceof PartitionRangeReadCommand
                                ? ((PartitionRangeReadCommand) command).replicatedRanges()
                                : null;
    }

    public static IndexedKeysQuery plan(ReadCommand command, StorageAttachedIndexQueryPlan indexQueryPlan)
    {
        QueryContext queryContext = new QueryContext(command);
        QueryController controller = indexQueryPlan.newQueryController(command, queryContext);
        int retries = 0;
        while (true)
        {
            try
            {
                FilterTree filterTree = controller.buildFilter();
                StorageAttachedIndexSearcher.maybeTriggerReferencedIndexesGuardrail(filterTree, controller, command);
                Plan plan = controller.buildPlan();
                Iterator<? extends PrimaryKey> keys = controller.buildIterator(plan);
                plan = controller.optimizedPlan();
                return new IndexedKeysQuery(command, controller, queryContext, filterTree, plan.ordering(), keys);
            }
            catch (QueryView.Builder.MissingIndexException e)
            {
                if (e.isDropped && retries < 8)
                {
                    logger.debug("Index " + e.indexName + " dropped while preparing the query plan. Retrying.");
                    retries++;
                    continue;
                }
                controller.abort();
                throw new IOError(e);
            }
            catch (Throwable t)
            {
                controller.abort();
                throw t;
            }
        }
    }

    public ReadCommand command()
    {
        return command;
    }

    public QueryContext queryContext()
    {
        return queryContext;
    }

    public FilterTree filterTree()
    {
        return filterTree;
    }

    /// The ordering of the keys, or null when they come in primary key order from [#keys()].
    @Nullable
    public Orderer ordering()
    {
        return ordering;
    }

    /// The query's orderer, if it has an `ORDER BY` clause, even when the plan returns keys in primary key order.
    @Nullable
    public Orderer orderer()
    {
        return controller.getOrderer();
    }

    /// Keys in primary key order; only valid when [#ordering()] is null.
    public KeyRangeIterator keys()
    {
        assert ordering == null;
        return (KeyRangeIterator) keys;
    }

    /// Keys in [#ordering()] order, possibly repeated once per index source; only valid when it is not null.
    @SuppressWarnings("unchecked")
    public CloseableIterator<PrimaryKeyWithSortKey> orderedKeys()
    {
        assert ordering != null;
        return (CloseableIterator<PrimaryKeyWithSortKey>) keys;
    }

    /// The memtables and sstables the ordering index was queried on, referenced until the query ends.
    public ColumnFamilyStore.ViewFragment orderingView()
    {
        assert ordering != null;
        return controller.getQueryView(ordering.context).viewFragment;
    }

    public List<AbstractBounds<PartitionPosition>> keyRanges()
    {
        List<DataRange> ranges = controller.dataRanges();
        List<AbstractBounds<PartitionPosition>> out = new ArrayList<>(ranges.size());
        for (int i = 0; i < ranges.size(); i++)
            out.add(ranges.get(i).keyRange());
        return out;
    }

    /// The key to skip to before reading the first one of [#keys()].
    public PrimaryKey firstSkipTarget()
    {
        return StorageAttachedIndexSearcher.firstSkipTarget(controller, command);
    }

    /// The most keys of a partition to read the rows of at a time.
    public int partitionRowBatchSize()
    {
        return Math.min(StorageAttachedIndexSearcher.PARTITION_ROW_BATCH_SIZE, command.limits().count());
    }

    public PrimaryKey.Factory primaryKeyFactory()
    {
        return controller.primaryKeyFactory();
    }

    /// Of the given candidates, in the order of the query, those that the filter of another index lets through.
    public FilteredCandidates filteredCandidates(Supplier<PrimaryKeyWithSortKey> candidates, int limit)
    {
        return controller.filteredCandidates(candidates, limit);
    }

    /// Whether the key's clustering is selected by the command, and its partition is in a range that this node replicates.
    public boolean selects(PrimaryKey key)
    {
        return controller.selects(key) && (replicatedRanges == null || replicatedRanges.contains(key.token()));
    }

    /// The clustering filter to read the rows of `keys`, which share one partition.
    public ClusteringIndexFilter clusteringIndexFilter(List<PrimaryKey> keys)
    {
        return controller.clusteringIndexFilter(keys);
    }

    private void closeKeys()
    {
        if (keys instanceof AutoCloseable)
            FileUtils.closeQuietly((AutoCloseable) keys);
    }

    /// Releases the query's resources and records its metrics.
    public void finish()
    {
        try
        {
            closeKeys();
        }
        finally
        {
            controller.finish();
        }
    }

    /// Releases the query's resources without recording metrics.
    public void abort()
    {
        try
        {
            closeKeys();
        }
        finally
        {
            controller.abort();
        }
    }
}
