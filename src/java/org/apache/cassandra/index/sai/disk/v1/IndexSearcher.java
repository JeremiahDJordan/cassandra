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
package org.apache.cassandra.index.sai.disk.v1;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.List;
import javax.annotation.Nullable;

import com.google.common.util.concurrent.Runnables;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.IndexSearcherContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PostingListKeyRangeIterator;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v1.postings.LazyMergePostingList;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.RowIdToPrimaryKeyWithSortKeyIterator;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithByteComparable;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithDistance;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.RowIdWithMeta;
import org.apache.cassandra.index.sai.utils.SegmentOrdering;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.format.CellReader;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.SortingIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/**
 * Abstract reader for individual segments of an on-disk index.
 *
 * Accepts shared resources (token/offset file readers), and uses them to perform lookups against on-disk data
 * structures.
 */
public abstract class IndexSearcher implements Closeable, SegmentOrdering
{
    protected final PrimaryKeyMap.Factory primaryKeyMapFactory;
    protected final PerIndexFiles indexFiles;
    protected final SegmentMetadata metadata;
    protected final IndexContext indexContext;

    protected IndexSearcher(PrimaryKeyMap.Factory primaryKeyMapFactory,
                            PerIndexFiles perIndexFiles,
                            SegmentMetadata segmentMetadata,
                            IndexContext indexContext)
    {
        this.primaryKeyMapFactory = primaryKeyMapFactory;
        this.indexFiles = perIndexFiles;
        this.metadata = segmentMetadata;
        this.indexContext = indexContext;
    }

    /**
     * @return memory usage of underlying on-disk data structure
     */
    public abstract long indexFileCacheSize();

    /**
     * Search on-disk index synchronously.  Used for WHERE clause predicates, including BOUNDED_ANN.
     *
     * @param expression   to filter on disk index
     * @param keyRange     key range specific in read command, used by ANN index
     * @param queryContext to track per sstable cache and per query metrics
     * @param defer        create the iterator in a deferred state
     * @return {@link KeyRangeIterator} that matches given expression
     */
    public abstract KeyRangeIterator search(Expression expression, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, boolean defer) throws IOException;

    /**
     * @return {@code true} if {@link #searchSegmentPosting} is supported on this searcher for segment-level union
     */
    public boolean supportsPostingSearch()
    {
        return false;
    }

    /**
     * Searches this segment and returns the matching {@link PostingList}, or {@code null} when unsupported or
     * when no rows match. Callers must check {@link #supportsPostingSearch()} first.
     */
    @Nullable
    public PostingList searchSegmentPosting(Expression expression, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext) throws IOException
    {
        return null;
    }

    public long getMatchingRowsCount(Expression expression, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext) throws IOException
    {
        try (KeyRangeIterator iterator = search(expression, keyRange, queryContext, false))
        {
            return iterator.getMaxKeys();
        }
    }

    /**
     * Order the rows by the given Orderer.  Used for ORDER BY clause when
     * (1) the WHERE predicate is either a partition restriction or a range restriction on the index,
     * (2) there is no WHERE predicate, or
     * (3) the planner determines it is better to post-filter the ordered results by the predicate.
     *
     * @param orderer      the object containing the ordering logic
     * @param slice        optional predicate to get a slice of the index
     * @param keyRange     key range specific in read command, used by ANN index
     * @param queryContext to track per sstable cache and per query metrics
     * @param limit        the initial num of rows to returned, used by ANN index. More rows may be requested if filtering throws away more than expected!
     * @return an iterator of {@link PrimaryKeyWithSortKey} in score order
     */
    public abstract CloseableIterator<PrimaryKeyWithSortKey> orderBy(Orderer orderer, Expression slice, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, int limit) throws IOException;

    /** First segment row to consider for the cursor term. The cursor row itself is excluded after the merge. */
    protected int resumeRow(Orderer orderer) throws IOException
    {
        if (orderer.resumeKey == null || orderer.resumeKey.compareTo(metadata.minKey) <= 0)
            return 0;
        if (orderer.resumeKey.compareTo(metadata.maxKey) > 0)
            return Integer.MAX_VALUE;
        try (PrimaryKeyMap map = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap())
        {
            long row = map.ceiling(orderer.resumeKey);
            return row < 0 ? Integer.MAX_VALUE : (int) Math.min(Integer.MAX_VALUE, Math.max(0, row - metadata.segmentRowIdOffset));
        }
    }

    /**
     * Order the rows by the given Orderer.  Used for ORDER BY clause when the WHERE predicates
     * have been applied first, yielding a list of primary keys.  Again, `limit` is a planner hint for ANN to determine
     * the initial number of results returned, not a maximum.
     */
    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderResultsBy(SSTableReader reader, QueryContext context, List<PrimaryKey> keys, Orderer orderer, int limit) throws IOException
    {
        try (CellReader cells = reader.cellReader(indexContext.getDefinition()))
        {
            // This reads the cells of all the keys.
            return SortingIterator.createCloseable(
                orderer.getComparator(),
                keys,
                key ->
                {
                    // Each key costs an SSTable read, so check the query timeout before each one.
                    context.checkpoint();
                    Cell<?> value = cells.read(key.partitionKey(), key.clustering());
                    context.countRead(value);
                    ByteBuffer sortKey = indexContext.sortKey(value);
                    if (sortKey == null)
                        return null;
                    if (orderer.isGeo())
                        return PrimaryKeyWithDistance.create(indexContext, reader.descriptor.id, key, orderer.geoOrder(), sortKey);
                    // We encode the bytes to make sure they compare correctly.
                    ByteComparable byteComparable = encode(sortKey);
                    return new PrimaryKeyWithByteComparable(indexContext, reader.descriptor.id, key, byteComparable);
                },
                Runnables.doNothing()
            );
        }
    }

    private ByteComparable encode(ByteBuffer input)
    {
        return indexContext.isLiteral() ? v -> ByteSource.preencoded(input)
                                        : v -> TypeUtil.asComparableBytes(input, indexContext.getValidator(), v);
    }

    /**
     * The rows of this segment that the key range can select, bounds of the rows that the iterator of a search reads:
     * from the first row of the left token of the range to the last row of its right token. They are looked up in the
     * primary key map once, when a merge of more than {@code max_lazy_posting_lists} lists asks for them.
     */
    protected class SegmentRows implements LazyMergePostingList.Rows
    {
        private final AbstractBounds<PartitionPosition> keyRange;
        private boolean found;
        private int firstRow;
        private int lastRow;

        public SegmentRows(AbstractBounds<PartitionPosition> keyRange)
        {
            this.keyRange = keyRange;
        }

        @Override
        public int firstRow()
        {
            find();
            return firstRow;
        }

        @Override
        public int lastRow()
        {
            find();
            return lastRow;
        }

        @Override
        public int lastSegmentRow()
        {
            return (int) Math.min(metadata.maxSSTableRowId - metadata.segmentRowIdOffset, Integer.MAX_VALUE - 1);
        }

        private void find()
        {
            if (found)
                return;
            found = true;
            firstRow = 0;
            lastRow = lastSegmentRow();
            if (keyRange == null || keyRange instanceof Range && ((Range<?>) keyRange).isTrulyWrapAround())
                return;

            // a right token at or after the last key of the segment, such as the largest token, ends past its rows
            Token right = keyRange.right.getToken();
            Token after = keyRange.right.isMinimum() || right.compareTo(metadata.maxKey.token()) >= 0
                          ? null
                          : right.nextValidToken();
            if (keyRange.left.isMinimum() && after == null)
                return;
            try (PrimaryKeyMap primaryKeyMap = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap())
            {
                if (!keyRange.left.isMinimum())
                {
                    long sstableRowId = primaryKeyMap.ceiling(indexContext.keyFactory().createTokenOnly(keyRange.left.getToken()));
                    // no row of the segment is at or after the left token if there is none in the sstable
                    firstRow = sstableRowId < 0
                               ? lastSegmentRow() + 1
                               : (int) Math.max(0, sstableRowId - metadata.segmentRowIdOffset);
                }
                if (after != null)
                {
                    // the rows of the right token end before the first row of the token after it
                    long sstableRowId = primaryKeyMap.ceiling(indexContext.keyFactory().createTokenOnly(after));
                    if (sstableRowId >= 0)
                        lastRow = (int) Math.max(-1, Math.min(lastRow, sstableRowId - 1 - metadata.segmentRowIdOffset));
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
    }

    public KeyRangeIterator toPrimaryKeyIterator(PostingList postingList, QueryContext queryContext) throws IOException
    {
        if (postingList == null || postingList.size() == 0)
        {
            FileUtils.closeQuietly(postingList);
            return KeyRangeIterator.empty();
        }

        try
        {
            IndexSearcherContext searcherContext = new IndexSearcherContext(metadata.minKey,
                                                                            metadata.maxKey,
                                                                            metadata.minSSTableRowId,
                                                                            metadata.maxSSTableRowId,
                                                                            metadata.segmentRowIdOffset,
                                                                            queryContext,
                                                                            postingList);
            return new PostingListKeyRangeIterator(indexContext, primaryKeyMapFactory.newPerSSTablePrimaryKeyMap(queryContext), searcherContext);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(postingList);
            throw t;
        }
    }

    protected CloseableIterator<PrimaryKeyWithSortKey> toMetaSortedIterator(CloseableIterator<? extends RowIdWithMeta> rowIdIterator, QueryContext queryContext) throws IOException
    {
        try
        {
            if (rowIdIterator == null || !rowIdIterator.hasNext())
            {
                FileUtils.closeQuietly(rowIdIterator);
                return CloseableIterator.emptyIterator();
            }

            IndexSearcherContext searcherContext = new IndexSearcherContext(metadata.minKey,
                                                                            metadata.maxKey,
                                                                            metadata.minSSTableRowId,
                                                                            metadata.maxSSTableRowId,
                                                                            metadata.segmentRowIdOffset,
                                                                            queryContext,
                                                                            null);
            PrimaryKeyMap pkm = primaryKeyMapFactory.newPerSSTablePrimaryKeyMapForRanking(queryContext, metadata.minKey, metadata.maxKey);
            return new RowIdToPrimaryKeyWithSortKeyIterator(indexContext,
                                                            pkm.getSSTableId(),
                                                            rowIdIterator,
                                                            pkm,
                                                            searcherContext);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(rowIdIterator);
            throw t;
        }
    }
}
