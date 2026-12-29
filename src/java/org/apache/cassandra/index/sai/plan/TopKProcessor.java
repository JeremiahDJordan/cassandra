/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.plan;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.commons.lang3.tuple.Triple;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.BTreeComplexColumn;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BaseRowIterator;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.geo.GeoOrder;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher.ScoreOrderedResultRetriever;
import org.apache.cassandra.index.sai.utils.InMemoryPartitionIterator;
import org.apache.cassandra.index.sai.utils.InMemoryUnfilteredPartitionIterator;
import org.apache.cassandra.index.sai.utils.PartitionInfo;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.TopKSelector;
import org.apache.cassandra.utils.btree.BTree;

import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * Processor applied to SAI based ORDER BY queries.
 * </p>
 * On a replica:
 * <ul>
 *     <li>filter(ScoreOrderedResultRetriever) is used to collect up to the top-K rows.</li>
 *     <li>The result is returned in PK order so that coordinator can merge from multiple replicas.</li>
 * </ul>
 * On a coordinator:
 * <ul>
 *     <li>reorder(PartitionIterator) is used to consume all rows from the provided partitions,
 *     compute the order based on either a column ordering or a similarity score, and keep top-K.</li>
 *     <li>The result is returned in score/sortkey order.</li>
 * </ul>
 */
public class TopKProcessor
{
    public static final String INDEX_MAY_HAVE_BEEN_DROPPED = "An index may have been dropped. Ordering on non-clustering " +
                                                             "column requires the column to be indexed";
    protected static final Logger logger = LoggerFactory.getLogger(TopKProcessor.class);
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();

    private final ReadCommand command;
    private final IndexContext indexContext;
    private final RowFilter.Expression expression;
    private final ColumnMetadata scoreColumn;
    // Null unless the query orders by several columns
    @Nullable
    private final MultiColumnSort multiColumnSort;
    // The distance the rows are ordered by, if they are
    @Nullable
    private final GeoOrder order;
    // Lazily compute this value, if needed.
    private VectorFloat<?> queryVector = null;

    private final int limit;
    // The most rows of a partition that the query returns: PER PARTITION LIMIT, or 1 for SELECT DISTINCT
    private final int perPartitionLimit;

    public TopKProcessor(ReadCommand command)
    {
        this.command = command;

        Pair<IndexContext, RowFilter.Expression> indexAndExpression = findTopKIndexContext();
        // this can happen in case an index was dropped after the query was initiated
        if (indexAndExpression == null)
            throw invalidRequest(INDEX_MAY_HAVE_BEEN_DROPPED);

        this.indexContext = indexAndExpression.left;
        this.expression = indexAndExpression.right;
        this.limit = command.limits().count();
        this.perPartitionLimit = command.limits().perPartitionCount();
        this.multiColumnSort = expression.tieBreakers().isEmpty()
                               ? null
                               : new MultiColumnSort(command, expression, indexContext.columnFamilyStore().indexManager);
        this.order = expression instanceof RowFilter.GeoExpression ? ((RowFilter.GeoExpression) expression).predicate().order() : null;
        this.scoreColumn = ColumnMetadata.syntheticScoreColumn(expression.column(), FloatType.instance);
    }

    /**
     * Sort the specified filtered rows according to the {@code ORDER BY} clause and keep the first {@link #limit} rows.
     * Called on the coordinator side.
     *
     * @param partitions the partitions collected by the coordinator. It will be closed as a side-effect.
     * @return the provided rows, sorted and trimmed to {@link #limit} rows
     */
    public PartitionIterator reorder(PartitionIterator partitions)
    {
        // We consume the partitions iterator and create a new one. Use a try-with-resources block to ensure the
        // original iterator is closed. We do not expect exceptions here, but if they happen, we want to make sure the
        // original iterator is closed to prevent leaking resources, which could compound the effect of an exception.
        try (partitions)
        {
            Comparator<Triple<PartitionInfo, Row, ?>> comparator = rowComparator();
            TopKSelector<Triple<PartitionInfo, Row, ?>> topK = new TopKSelector<>(comparator, limit);
            while (partitions.hasNext())
            {
                try (BaseRowIterator<?> partitionRowIterator = partitions.next())
                {
                    if (isScored())
                    {
                        addPartitionRows(topK, processScoredPartition(partitionRowIterator), comparator);
                    }
                    else
                    {
                        List<Triple<PartitionInfo, Row, ?>> rows = new ArrayList<>();
                        while (partitionRowIterator.hasNext())
                        {
                            Row row = (Row) partitionRowIterator.next();
                            rows.add(Triple.of(PartitionInfo.create(partitionRowIterator), row, sortValue(partitionRowIterator, row)));
                        }
                        addPartitionRows(topK, rows, comparator);
                    }
                }
            }

            // Convert the topK results to a PartitionIterator
            List<Pair<PartitionInfo, Row>> sortedRows = new ArrayList<>(topK.size());
            for (Triple<PartitionInfo, Row, ?> triple : topK.getShared())
                sortedRows.add(isScored() ? withScore(triple.getLeft(), triple.getMiddle(), (Float) triple.getRight())
                                          : Pair.create(triple.getLeft(), triple.getMiddle()));
            return InMemoryPartitionIterator.create(command, sortedRows);
        }
    }

    private boolean isScored()
    {
        return expression.operator() == Operator.ANN || expression.operator() == Operator.BM25;
    }

    /**
     * Leaves the score that a row was sorted by in its synthetic score column, which {@code score()} selects. A partition
     * with only static content, represented by an empty static row, has it in its static content.
     */
    private Pair<PartitionInfo, Row> withScore(PartitionInfo partitionInfo, Row row, float score)
    {
        if (row.isStatic())
            return Pair.create(partitionInfo.withStaticRow(withScore(partitionInfo.staticRow, scoreColumn, score)), row);
        return Pair.create(partitionInfo, withScore(row, scoreColumn, score));
    }

    /**
     * Adds a score to a row on the coordinator, after the versions of the row are merged.
     *
     * @return the row with the score in its synthetic score column, in place of any other score it has
     */
    public static Row withScore(Row row, ColumnMetadata scoreColumn, float score)
    {
        Cell<?> cell = row.getCell(scoreColumn);
        if (row.isEmpty() || (cell != null && Float.compare(FloatType.instance.compose(cell.buffer()), score) == 0))
            return row;

        BTree.Builder<ColumnData> data = BTree.builder(ColumnData.comparator);
        data.add(BufferCell.live(scoreColumn, LivenessInfo.NO_TIMESTAMP, FloatType.instance.decompose(score)));
        for (ColumnData columnData : row)
        {
            if (!columnData.column().equals(scoreColumn))
                data.add(columnData instanceof ComplexColumnData ? BTreeComplexColumn.from((ComplexColumnData) columnData) : columnData);
        }
        return BTreeRow.create(row.clustering(), row.primaryKeyLivenessInfo(), row.deletion(), data.build());
    }

    /**
     * Adds the rows of a partition to the top-k selection. Only the first {@link #perPartitionLimit} rows of the
     * partition can be in the results, so we don't let the others take the place of rows of other partitions: the
     * per-partition limit is only applied after this processor (see {@code RangeCommands#partitions}).
     */
    private <T extends Triple<PartitionInfo, Row, ?>> void addPartitionRows(TopKSelector<Triple<PartitionInfo, Row, ?>> topK,
                                                                            List<T> rows,
                                                                            Comparator<Triple<PartitionInfo, Row, ?>> comparator)
    {
        if (rows.size() > perPartitionLimit)
        {
            rows.sort(comparator);
            rows = rows.subList(0, perPartitionLimit);
        }
        topK.addAll(rows);
    }

    /**
     * Sort the specified unfiltered rows according to the {@code ORDER BY} clause, keep the first {@link #limit} rows,
     * and then order them again by primary key.
     * </p>
     * This is meant to be used on the replica-side, before reconciliation. We need to order the rows by primary key
     * after the top-k selection to avoid confusing reconciliation later, on the coordinator. Note that due to sstable
     * overlap and how the full data set of each node is queried for top-k queries we can have multiple versions of the
     * same row in the coordinator even with CL=ONE. Reconciliation should remove those duplicates, but it needs the
     * rows to be ordered by primary key to do so. See CNDB-12308 for details.
     * </p>
     * Caller must close the supplied iterator.
     *
     * @param partitions the partitions collected in the replica side of a query. It will be closed as a side-effect.
     * @return the provided rows, sorted by the requested {@code ORDER BY} chriteria, trimmed to {@link #limit} rows,
     * and the sorted again by primary key.
     */
    public UnfilteredPartitionIterator filter(ScoreOrderedResultRetriever partitions)
    {
        try (partitions)
        {
            TreeMap<PartitionInfo, TreeSet<Unfiltered>> unfilteredByPartition = new TreeMap<>(Comparator.comparing(pi -> pi.key));

            if (multiColumnSort != null)
            {
                for (Triple<PartitionInfo, Row, ?> row : selectMultiColumn(partitions))
                    addUnfiltered(unfilteredByPartition, row.getLeft(), row.getMiddle());
                return new InMemoryUnfilteredPartitionIterator(command, unfilteredByPartition);
            }

            int rowsMatched = 0;
            // Because each “partition” from ScoreOrderedResultRetriever is actually a single row, or the rows of a
            // partition that share the score of its static row or of its partition key, we can simply read them until
            // we have enough.
            while (rowsMatched < limit && partitions.hasNext())
            {
                try (BaseRowIterator<?> partitionRowIterator = partitions.next())
                {
                    rowsMatched += processSortedPartition(unfilteredByPartition, partitionRowIterator, limit - rowsMatched);
                }
            }

            return new InMemoryUnfilteredPartitionIterator(command, unfilteredByPartition);
        }
    }

    /**
     * Selects the first {@link #limit} rows of an {@code ORDER BY} on several columns. The partitions have one row each
     * and only come in the order of the first column, so this also reads all the rows that tie on it with the last one
     * that is needed. It keeps less than twice as many rows as it selects, but {@code partitions} remembers the primary
     * key of every row that it returns, so the memory for the keys grows with the number of rows that tie.
     */
    private List<Triple<PartitionInfo, Row, ?>> selectMultiColumn(ScoreOrderedResultRetriever partitions)
    {
        Comparator<Triple<PartitionInfo, Row, ?>> comparator = rowComparator();
        List<Triple<PartitionInfo, Row, ?>> rows = new ArrayList<>();
        // With a per-partition limit, the number of rows read of each partition until it reaches that limit, and the value
        // of the first column in the row that reaches it. Neither gets partitions once there are enough rows, because the
        // next rows only tie with the last one.
        Map<DecoratedKey, Integer> rowsByPartition = new HashMap<>();
        Map<DecoratedKey, ByteBuffer> lastByPartition = new HashMap<>();
        boolean limitsPartitions = perPartitionLimit < limit;

        int selected = 0;
        // The value of the first column in the last of the selected rows
        ByteBuffer last = null;
        while (partitions.hasNext())
        {
            try (BaseRowIterator<?> partition = partitions.next())
            {
                DecoratedKey key = partition.partitionKey();
                Row row = (Row) partition.next();
                ByteBuffer[] values = multiColumnSort.read(key, partition.staticRow(), row);

                ByteBuffer first = values[0];

                if (selected >= limit && multiColumnSort.compareFirst(first, last) > 0)
                    break;

                boolean isPartitionFull = limitsPartitions && lastByPartition.containsKey(key);
                if (isPartitionFull && multiColumnSort.compareFirst(first, lastByPartition.get(key)) > 0)
                {
                    partitions.skipPartition(key);
                    continue;
                }

                rows.add(Triple.of(PartitionInfo.create(partition), row, values));

                if (selected < limit && !isPartitionFull)
                {
                    if (limitsPartitions && rowsByPartition.merge(key, 1, Integer::sum) == perPartitionLimit)
                    {
                        rowsByPartition.remove(key);
                        lastByPartition.put(key, first);
                    }

                    // The first rows can come in any order, see ScoreOrderedResultRetriever#fillPendingRows
                    if (selected == 0 || multiColumnSort.compareFirst(first, last) > 0)
                        last = first;
                    if (++selected == limit)
                        rowsByPartition.clear();
                }

                if (rows.size() - limit >= limit)
                    keepFirstRows(rows, comparator);
            }
        }
        keepFirstRows(rows, comparator);
        return rows;
    }

    /**
     * Sorts the given rows and removes those that can't be in the results because of the limits.
     */
    private void keepFirstRows(List<Triple<PartitionInfo, Row, ?>> rows, Comparator<Triple<PartitionInfo, Row, ?>> comparator)
    {
        rows.sort(comparator);
        Map<DecoratedKey, Integer> rowsByPartition = new HashMap<>();
        int kept = 0;
        for (int i = 0; i < rows.size() && kept < limit; i++)
        {
            Triple<PartitionInfo, Row, ?> row = rows.get(i);
            if (perPartitionLimit >= limit || rowsByPartition.merge(row.getLeft().key, 1, Integer::sum) <= perPartitionLimit)
                rows.set(kept++, row);
        }
        rows.subList(kept, rows.size()).clear();
    }

    /**
     * The order of the results: that of {@link #comparator()}, and the primary key for the rows that tie.
     */
    private Comparator<Triple<PartitionInfo, Row, ?>> rowComparator()
    {
        return comparator().thenComparing(Triple::getLeft, Comparator.comparing(pi -> pi.key))
                           .thenComparing(Triple::getMiddle, command.metadata().comparator);
    }

    /**
     * @return what {@link #comparator()} compares of a row for a scalar ordering
     */
    private Object sortValue(BaseRowIterator<?> partition, Row row)
    {
        if (multiColumnSort != null)
            return multiColumnSort.read(partition.partitionKey(), partition.staticRow(), row);

        Cell<?> cell = row.getCell(expression.column());
        if (order != null)
        {
            ByteBuffer point = cell == null ? null : indexContext.indexedValue(cell.buffer());
            return point == null ? Double.POSITIVE_INFINITY : order.distance(point);
        }
        return cell == null ? null : indexContext.sortKey(cell.buffer());
    }

    /**
     * Constructs a comparator for triple (PartitionInfo, Row, X) used for top-K ranking.
     * For ANN/BM25 we compare descending by X (float score). For ORDER_BY_ASC or DESC,
     * we compare ascending/descending by the row’s relevant ByteBuffer data.
     */
    private Comparator<Triple<PartitionInfo, Row, ?>> comparator()
    {
        if (isScored())
        {
            // For similarity, higher is better, so reversed
            return Comparator.comparing((Triple<PartitionInfo, Row, ?> t) -> (Float) t.getRight()).reversed();
        }

        if (order != null)
            return Comparator.comparingDouble(t -> (Double) t.getRight());

        if (multiColumnSort != null)
            return Comparator.comparing(t -> (ByteBuffer[]) t.getRight(), multiColumnSort);

        return Comparator.comparing(t -> (ByteBuffer) t.getRight(), MultiColumnSort.comparator(expression, indexContext.getValidator()));
    }

    /**
     * Processes all rows in a single partition to compute scores (for ANN or BM25)
     */
    private List<Triple<PartitionInfo, Row, Float>> processScoredPartition(BaseRowIterator<?> partitionRowIterator)
    {
        // Compute key and static row score once per partition
        DecoratedKey key = partitionRowIterator.partitionKey();
        Row staticRow = partitionRowIterator.staticRow();
        PartitionInfo partitionInfo = PartitionInfo.create(partitionRowIterator);
        float keyAndStaticScore = getScoreForRow(key, staticRow);
        List<Triple<PartitionInfo, Row, Float>> rows = new ArrayList<>();

        // A partition with only static content takes part in the top-k selection through an empty static row, which
        // InMemoryPartitionIterator removes, so the partition is returned with its static content and no rows.
        if (!partitionRowIterator.hasNext())
            rows.add(Triple.of(partitionInfo, BTreeRow.emptyRow(Clustering.STATIC_CLUSTERING), keyAndStaticScore));

        // The coordinator's partitions are filtered, so they hold rows only
        while (partitionRowIterator.hasNext())
        {
            Row row = (Row) partitionRowIterator.next();
            float rowScore = getScoreForRow(null, row);
            rows.add(Triple.of(partitionInfo, row, keyAndStaticScore + rowScore));
        }

        return rows;
    }

    /**
     * Processes a partition of {@link StorageAttachedIndexSearcher.ScoreOrderedResultRetriever}, without scoring it. It
     * has a single row, or none if only its static row matches, unless the ordered column is static or in the partition
     * key: then its rows are tied, and the first ones in clustering order are kept, as the coordinator does.
     *
     * @return the number of rows added, counting a partition with only a static row as one row
     */
    private int processSortedPartition(TreeMap<PartitionInfo, TreeSet<Unfiltered>> unfilteredByPartition,
                                       BaseRowIterator<?> partitionRowIterator,
                                       int maxRows)
    {
        PartitionInfo partitionInfo = PartitionInfo.create(partitionRowIterator);
        if (!partitionRowIterator.hasNext())
        {
            addUnfiltered(unfilteredByPartition, partitionInfo, null);
            return 1;
        }

        int rows = 0;
        while (rows < maxRows && partitionRowIterator.hasNext())
        {
            addUnfiltered(unfilteredByPartition, partitionInfo, partitionRowIterator.next());
            rows++;
        }
        return rows;
    }

    private void addUnfiltered(SortedMap<PartitionInfo, TreeSet<Unfiltered>> unfilteredByPartition,
                               PartitionInfo partitionInfo,
                               Unfiltered unfiltered)
    {
        var map = unfilteredByPartition.computeIfAbsent(partitionInfo, k -> new TreeSet<>(command.metadata().comparator));
        if (unfiltered != null)
            map.add(unfiltered);
    }

    private float getScoreForRow(DecoratedKey key, Row row)
    {
        ColumnMetadata column = indexContext.getDefinition();

        if (column.isPartitionKey() && key == null)
            return 0;

        if (column.isStatic() && !row.isStatic())
            return 0;

        if ((column.isClusteringColumn() || column.isRegular()) && row.isStatic())
            return 0;

        // If we have a synthetic score column, use it, unless the row's vector is newer than the score: a replica sends
        // the score with the timestamp of the value it is computed from (see StorageAttachedIndexSearcher), and a newer
        // vector can come from a replica that sends no score.
        var scoreData = row.getColumnData(scoreColumn);
        if (scoreData != null)
        {
            var cell = (Cell<?>) scoreData;
            ColumnData valueData = expression.operator() == Operator.BM25 ? null : row.getColumnData(column);
            if (valueData == null || valueData.maxTimestamp() <= cell.timestamp())
                return FloatType.instance.compose(cell.buffer());
        }

        // Replicas send no ANN score if the query doesn't use synthetic scores (see Ordering.Ann), or if they are on a
        // messaging version below DS 10 (see ReadCommand#columnFilter(int)).
        if (expression.operator() == Operator.BM25)
            throw new IllegalStateException(indexContext.logMessage("Got row " + row.clustering().toString(command.metadata()) +
                                                                    " without its BM25 score from the replica"));

        ByteBuffer value = indexContext.getValueOf(key, row, command.nowInSec());
        if (value != null)
        {
            if (queryVector == null)
                queryVector = vts.createFloatVector(TypeUtil.decomposeVector(indexContext, expression.getIndexValue().duplicate()));
            var vector = vts.createFloatVector(TypeUtil.decomposeVector(indexContext, value));
            return indexContext.getIndexWriterConfig().getSimilarityFunction().compare(vector, queryVector);
        }
        return 0;
    }

    private Pair<IndexContext, RowFilter.Expression> findTopKIndexContext()
    {
        ColumnFamilyStore cfs = Keyspace.openAndGetStore(command.metadata());

        for (RowFilter.Expression expression : command.rowFilter().expressions())
        {
            StorageAttachedIndex sai = findOrderingIndexFor(cfs.indexManager, expression);
            if (sai != null)
                return Pair.create(sai.getIndexContext(), expression);
        }

        return null;
    }

    @Nullable
    private StorageAttachedIndex findOrderingIndexFor(SecondaryIndexManager sim, RowFilter.Expression e)
    {
        if (!e.isOrderingExpression())
        {
            return null;
        }

        IndexHints hints = command.rowFilter().indexHints;
        if (e instanceof RowFilter.MultiColumnBm25Expression)
        {
            List<ColumnMetadata> columns = ((RowFilter.MultiColumnBm25Expression) e).columns();
            StorageAttachedIndex primary = null;
            for (int i = 0; i < columns.size(); i++)
            {
                StorageAttachedIndex idx = sim.getBestIndexFor(columns.get(i), Operator.BM25, hints)
                                              .filter(StorageAttachedIndex.class::isInstance)
                                              .map(StorageAttachedIndex.class::cast)
                                              .orElse(null);
                if (idx == null)
                    return null;
                if (i == 0)
                    primary = idx;
            }
            return primary;
        }
        return sim.getBestIndexFor(e, hints, StorageAttachedIndex.class).orElse(null);
    }
}
