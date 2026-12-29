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

package org.apache.cassandra.index.sai.disk.v10;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.LongPredicate;

import com.google.common.base.MoreObjects;
import io.netty.util.concurrent.FastThreadLocal;
import org.agrona.collections.IntArrayList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.FeatureNeedsIndexRebuildException;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.KDTreeIndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentMeta;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.disk.v2.PrimaryKeyWithSource;
import org.apache.cassandra.index.sai.geo.GeoCover;
import org.apache.cassandra.index.sai.geo.GeoKeyRanges;
import org.apache.cassandra.index.sai.geo.GeoPredicate;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.MulticastQueryEventListeners;
import org.apache.cassandra.index.sai.metrics.QueryEventListener;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.plan.Plan;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.SparseFixedBitSet;

/**
 * Executes 1D numeric {@link Expression} and {@link Orderer} queries against a SAI format JA
 * {@link V10DictionaryReader} with columnar 128-element leaf blocks and auxiliary postings pyramid.
 */
public final class V10NumericIndexSearcher extends IndexSearcher implements V10CountingSearcher
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
    private static final FastThreadLocal<byte[]> EQ_BOUND_SCRATCH = new FastThreadLocal<byte[]>()
    {
        @Override
        protected byte[] initialValue()
        {
            return new byte[32];
        }
    };

    // small key ranges are counted for an estimate as long as their blocks don't have more bytes together
    private static final int MAX_COUNTED_BYTES = 16 * V10DictionaryReader.BlockPositions.SMALL_KEY_RANGE_BYTES;
    private static final int SMALL_CANDIDATE_KEYS_LIMIT = 4 * V10PostingsWriter.BP128_SIZE;

    private final SSTableReader sstable;
    private final V10DictionaryReader reader;
    private final QueryEventListener.BKDIndexEventListener perColumnEventListener;
    private final ByteComparable.Version encodingVersion;
    private final int fixedValueLength;
    private final int expectedWidth;

    public V10NumericIndexSearcher(SSTableContext sstableContext,
                                   PerIndexFiles perIndexFiles,
                                   SegmentMetadata segmentMetadata,
                                   IndexContext indexContext) throws IOException
    {
        super(sstableContext.primaryKeyMapFactory(), perIndexFiles, segmentMetadata, indexContext);
        this.sstable = sstableContext.sstable;
        this.reader = V10OnDiskFormat.openDictionaryReader(indexContext, perIndexFiles, segmentMetadata);
        this.encodingVersion = perIndexFiles.usedPerIndexComponents().byteComparableVersionFor(IndexComponentType.TERMS_DATA);
        this.fixedValueLength = reader.meta().fixedValueLength;
        this.expectedWidth = TypeUtil.fixedSizeOf(indexContext.getValidator());
        this.perColumnEventListener = (QueryEventListener.BKDIndexEventListener) indexContext.getColumnQueryMetrics();
    }

    @Override
    public long indexFileCacheSize()
    {
        return reader.memoryUsage();
    }

    @Override
    public boolean supportsPostingSearch()
    {
        return true;
    }

    @Override
    @SuppressWarnings("resource")
    public KeyRangeIterator search(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context, boolean defer) throws IOException
    {
        PostingList postingList = searchPosting(exp, keyRange, context);
        return toPrimaryKeyIterator(postingList, context);
    }

    @Override
    public long count(Expression expression, QueryContext context) throws IOException
    {
        checkTermsWidth();
        return reader.count(encodeBound(expression.lower), expression.lower == null || expression.lower.inclusive,
                            encodeBound(expression.upper), expression.upper == null || expression.upper.inclusive, context);
    }

    @Override
    public PostingList postings(Expression expression, QueryContext context) throws IOException
    {
        return searchPosting(expression, null, context);
    }

    @Override
    public void visitValues(ValueVisitor visitor, QueryContext context) throws IOException
    {
        checkTermsWidth();
        AbstractType<?> type = indexContext.getValidator();
        reader.visitTerms((term, postings) -> visitor.visit(TypeUtil.fromComparableBytes(ByteSource.preencoded(term), type, encodingVersion),
                                                            postings), context);
    }

    @Override
    public PostingList searchSegmentPosting(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context) throws IOException
    {
        return searchPosting(exp, keyRange, context);
    }

    private PostingList searchPosting(Expression exp, AbstractBounds<PartitionPosition> keyRange, QueryContext context) throws IOException
    {
        if (logger.isTraceEnabled())
            logger.trace(indexContext.logMessage("Searching JA numeric segment on expression '{}'..."), exp);

        if (exp.getOp() == Expression.Op.GEO)
            return searchPlaces(exp.getGeoPredicate(), keyRange, context);

        if (!exp.getOp().isEqualityOrRange())
            throw new IllegalArgumentException(indexContext.logMessage("Unsupported expression during index query: " + exp));

        checkTermsWidth();
        QueryEventListener.BKDIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        if (isOutsideSegment(exp))
        {
            listener.onIntersectionEarlyExit();
            return PostingList.EMPTY;
        }
        listener.onSegmentHit();
        long startNanos = Clock.Global.nanoTime();

        PostingList result;
        if (exp.getOp().isEquality()
            || (exp.lower != null && exp.upper != null && exp.lower.inclusive && exp.upper.inclusive
                && exp.lower.value.encoded.equals(exp.upper.value.encoded)))
        {
            byte[] key = borrowEqScratch();
            TypeUtil.toComparableBytes(exp.lower.value.encoded, indexContext.getValidator(), key);
            result = exactMatch(key, listener);
        }
        else
        {
            byte[] lower = encodeBound(exp.lower);
            boolean lowerInc = exp.lower == null || exp.lower.inclusive;
            byte[] upper = encodeBound(exp.upper);
            boolean upperInc = exp.upper == null || exp.upper.inclusive;

            if (lower != null && upper != null && lowerInc && upperInc && Arrays.equals(lower, upper))
                result = exactMatch(lower, listener);
            else
                result = reader.numericRangeMatch(lower, lowerInc, upper, upperInc, context, new SegmentRows(keyRange), listener);
        }

        long elapsed = Clock.Global.nanoTime() - startNanos;
        listener.onIntersectionComplete(elapsed, TimeUnit.NANOSECONDS);
        return result;
    }

    private PostingList searchPlaces(GeoPredicate predicate, AbstractBounds<PartitionPosition> keyRange, QueryContext context) throws IOException
    {
        checkTermsWidth();
        QueryEventListener.BKDIndexEventListener listener = MulticastQueryEventListeners.of(context, perColumnEventListener);
        listener.onSegmentHit();
        long startNanos = Clock.Global.nanoTime();

        GeoKeyRanges ranges = keyRanges(predicate, context);
        Tracing.trace("Reading {} key ranges of a segment of the geo index {} with {} places",
                      ranges.size(), indexContext.getIndexName(), reader.meta().postingCount);
        PostingList result = reader.numericRangesMatch(ranges, edgeTest(predicate), context, new SegmentRows(keyRange), listener);
        listener.onIntersectionComplete(Clock.Global.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
        return result;
    }

    private GeoKeyRanges keyRanges(GeoPredicate predicate, QueryContext context) throws IOException
    {
        if (TypeUtil.isLineOrPolygon(indexContext.getValidator()))
            return predicate.boxes();

        try (V10DictionaryReader.BlockPositions positions = reader.new BlockPositions(context))
        {
            return GeoCover.of(predicate, places(positions, context));
        }
        catch (UncheckedIOException e)
        {
            throw e.getCause();
        }
    }

    /**
     * @return the test for the keys of ranges that aren't inside
     */
    private LongPredicate edgeTest(GeoPredicate predicate)
    {
        return TypeUtil.isLineOrPolygon(indexContext.getValidator()) ? number -> true : predicate::mayMatch;
    }

    private static GeoCover.Keys places(V10DictionaryReader.BlockPositions positions, QueryContext context)
    {
        return new GeoCover.Keys()
        {
            @Override
            public boolean[] areSmall(long[] first, long[] last)
            {
                return positions.areSmall(first, last);
            }

            @Override
            public void checkpoint()
            {
                context.checkpoint();
            }
        };
    }

    /**
     * Estimates the rows matching a geo predicate by the size of the leaf blocks of its key ranges. The rows of small
     * ranges are counted, up to a number of bytes, as a single key can have any number of rows. Those of further small
     * ranges come from the histogram, which knows the keys with the most rows.
     */
    public long estimatePlaces(GeoPredicate predicate)
    {
        V10SegmentMeta meta = reader.meta();
        double bytesPerRow = (double) (meta.blocksEnd - meta.blocksStart) / meta.postingCount;
        boolean isLineOrPolygon = TypeUtil.isLineOrPolygon(indexContext.getValidator());
        // each box of a line or polygon that is inside the search finds its row
        double entriesPerRow = isLineOrPolygon ? Math.max(1, (double) meta.postingCount / metadata.numRows) : 1;
        QueryContext context = new QueryContext();
        GeoKeyRanges inside = new GeoKeyRanges();
        GeoKeyRanges others = new GeoKeyRanges();
        double rows = 0;
        try (V10DictionaryReader.BlockPositions positions = reader.new BlockPositions(context))
        {
            GeoKeyRanges ranges = isLineOrPolygon
                                  ? predicate.boxes()
                                  : GeoCover.forEstimate(predicate, places(positions, context));
            long[] firstBlocks = positions.of(ranges.first());
            long[] lastBlocks = positions.of(ranges.last());
            long countedBytes = 0;
            long lastCounted = -1;
            for (int range = 0; range < ranges.size(); range++)
            {
                long bytes = lastBlocks[range] - firstBlocks[range];
                // several small ranges can be in one block
                long moreBytes = firstBlocks[range] == lastCounted ? bytes : bytes + V10DictionaryReader.BlockPositions.SMALL_KEY_RANGE_BYTES;
                if (bytes <= V10DictionaryReader.BlockPositions.SMALL_KEY_RANGE_BYTES && countedBytes + moreBytes <= MAX_COUNTED_BYTES)
                {
                    countedBytes += moreBytes;
                    lastCounted = lastBlocks[range];
                    (isLineOrPolygon && ranges.isInside(range) ? inside : others).add(ranges.first(range), ranges.last(range), ranges.isInside(range));
                }
                else
                {
                    double entries = bytes > V10DictionaryReader.BlockPositions.SMALL_KEY_RANGE_BYTES || metadata.termsDistribution == null
                                     ? bytes / bytesPerRow
                                     : metadata.termsDistribution.estimateNumRowsInRange(term(ranges.first(range)), true, term(ranges.last(range)), true);
                    rows += entries / (ranges.isInside(range) ? entriesPerRow : 1);
                }
            }
            if (others.size() > 0)
                rows += reader.numericRangesCount(others, edgeTest(predicate), context);
            if (inside.size() > 0)
                rows += reader.numericRangesCount(inside, edgeTest(predicate), context) / entriesPerRow;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        finally
        {
            context.closePrefetches();
        }
        return Math.min(isLineOrPolygon ? metadata.numRows : meta.postingCount, Math.round(rows));
    }

    private ByteComparable term(long key)
    {
        return metadata.version.onDiskFormat().encodeForTrie(ByteBufferUtil.bytes(key), indexContext.getValidator());
    }

    private PostingList exactMatch(byte[] key, QueryEventListener.BKDIndexEventListener listener) throws IOException
    {
        PostingList postings = reader.exactMatch(key, 0, fixedValueLength, false, listener.postingListEventListener());
        listener.postingListsHit(postings == null ? 0 : 1);
        return postings == null ? PostingList.EMPTY : postings;
    }

    private boolean isOutsideSegment(Expression exp)
    {
        return exp.lower != null && isBefore(metadata.maxTerm, exp.lower)
               || exp.upper != null && isAfter(metadata.minTerm, exp.upper);
    }

    private boolean isBefore(ByteBuffer term, Expression.Bound lower)
    {
        int cmp = TypeUtil.compare(term, lower.value.encoded, indexContext.getValidator(), metadata.version);
        return cmp < 0 || cmp == 0 && !lower.inclusive;
    }

    private boolean isAfter(ByteBuffer term, Expression.Bound upper)
    {
        int cmp = TypeUtil.compare(term, upper.value.encoded, indexContext.getValidator(), metadata.version);
        return cmp > 0 || cmp == 0 && !upper.inclusive;
    }

    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderBy(Orderer orderer, Expression slice, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext, int limit) throws IOException
    {
        checkTermsWidth();
        if (orderer.isGeo())
            return nearestPlaces(orderer, slice, keyRange, queryContext, limit);

        byte[] lower = null;
        boolean lowerInc = true;
        byte[] upper = null;
        boolean upperInc = true;
        if (slice != null && slice.getOp().isEqualityOrRange())
        {
            lower = encodeBound(slice.lower);
            lowerInc = slice.lower == null || slice.lower.inclusive;
            upper = encodeBound(slice.upper);
            upperInc = slice.upper == null || slice.upper.inclusive;
        }
        return toMetaSortedIterator(reader.orderedPostings(lower, lowerInc, upper, upperInc, null, orderer.isAscending(),
                                                            queryContext, orderer.resumeTerm, resumeRow(orderer)), queryContext);
    }

    /**
     * Orders the rows of the key range by distance. Reads the places of all of them if they are so few, such as those of
     * a partition, that this is cheaper than looking for them in the index.
     */
    private CloseableIterator<PrimaryKeyWithSortKey> nearestPlaces(Orderer orderer, Expression slice, AbstractBounds<PartitionPosition> keyRange, QueryContext context, int limit) throws IOException
    {
        SegmentRows rows = new SegmentRows(keyRange);
        int count = rows.lastRow() - rows.firstRow() + 1;
        if (count <= 0)
            return CloseableIterator.emptyIterator();

        if (count <= rows.lastSegmentRow() && !isNearestCheaper(count, limit))
        {
            // the keys are read while the map is open
            try (PrimaryKeyMap primaryKeyMap = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap())
            {
                List<PrimaryKey> keys = new ArrayList<>(count);
                for (int row = rows.firstRow(); row <= rows.lastRow(); row++)
                {
                    context.checkpointPeriodically(row - rows.firstRow());
                    PrimaryKey key = primaryKeyMap.primaryKeyFromRowId(metadata.segmentRowIdOffset + row);
                    if (!key.isStaticRow())
                        keys.add(key);
                }
                return super.orderResultsBy(sstable, context, keys, orderer, limit);
            }
        }
        GeoPredicate predicate = slice == null ? null : slice.getGeoPredicate();
        return toMetaSortedIterator(reader.nearest(orderer.geoOrder(), predicate, null, rows, context), context);
    }

    /**
     * Orders candidate rows by distance or scalar value without reading their table cells when walking the
     * segment index with a matching-row bitset is cheaper.
     */
    @Override
    public CloseableIterator<PrimaryKeyWithSortKey> orderResultsBy(SSTableReader sstable, QueryContext context, List<PrimaryKey> keys, Orderer orderer, int limit) throws IOException
    {
        if (keys.isEmpty() || reader.meta().postingCount == 0)
            return CloseableIterator.emptyIterator();

        checkTermsWidth();
        if (!orderer.isGeo() && !isOrderedWalkCheaper(keys.size(), limit))
            return super.orderResultsBy(sstable, context, keys, orderer, limit);

        Object rowIdSpace = primaryKeyMapFactory.rowIdSpace();
        int ownSegmentCount = 0;
        int foreignSourceCount = 0;
        int nonSourceCount = 0;
        if (rowIdSpace != null)
        {
            for (int i = 0; i < keys.size(); i++)
            {
                context.checkpointPeriodically(i);
                PrimaryKey key = keys.get(i);
                if (key instanceof PrimaryKeyWithSource)
                {
                    PrimaryKeyWithSource pkws = (PrimaryKeyWithSource) key;
                    if (pkws.hasRowIdsOf(rowIdSpace))
                    {
                        long row = pkws.getSourceRowId();
                        if (row >= metadata.minSSTableRowId && row <= metadata.maxSSTableRowId)
                            ownSegmentCount++;
                    }
                    else
                    {
                        foreignSourceCount++;
                    }
                }
                else
                {
                    nonSourceCount++;
                }
            }
            if (foreignSourceCount == 0 && nonSourceCount == 0 && ownSegmentCount == 0)
                return CloseableIterator.emptyIterator();
            // Keys from other SSTables are excluded from this small-list pre-check, bounding cross-SSTable partial updates to at most SMALL_CANDIDATE_KEYS_LIMIT cell reads.
            if (!orderer.isGeo() && keys.size() <= SMALL_CANDIDATE_KEYS_LIMIT && !isOrderedWalkCheaper(ownSegmentCount + nonSourceCount, limit))
                return super.orderResultsBy(sstable, context, keys, orderer, limit);
        }

        IntArrayList rowsOfSegment = new IntArrayList();
        List<PrimaryKey> keysOfSegment = new ArrayList<>(rowIdSpace != null && foreignSourceCount == 0 && nonSourceCount == 0 ? ownSegmentCount : keys.size());
        if (rowIdSpace != null && foreignSourceCount == 0 && nonSourceCount == 0)
        {
            for (int i = 0; i < keys.size(); i++)
            {
                context.checkpointPeriodically(i);
                PrimaryKeyWithSource pkws = (PrimaryKeyWithSource) keys.get(i);
                long row = pkws.getSourceRowId();
                if (row >= metadata.minSSTableRowId && row <= metadata.maxSSTableRowId)
                {
                    rowsOfSegment.addInt(metadata.toSegmentRowId(row));
                    keysOfSegment.add(pkws);
                }
            }
        }
        else
        {
            try (PrimaryKeyMap primaryKeyMap = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap())
            {
                for (int i = 0; i < keys.size(); i++)
                {
                    context.checkpoint();
                    PrimaryKey key = keys.get(i);
                    long row = primaryKeyMap.exactRowIdOrInvertedCeiling(key);
                    if (row >= metadata.minSSTableRowId && row <= metadata.maxSSTableRowId)
                    {
                        rowsOfSegment.addInt(metadata.toSegmentRowId(row));
                        keysOfSegment.add(key);
                    }
                }
            }
        }
        if (keysOfSegment.isEmpty())
            return CloseableIterator.emptyIterator();

        if (orderer.isGeo())
        {
            if (!isNearestCheaper(keysOfSegment.size(), limit))
                return super.orderResultsBy(sstable, context, keysOfSegment, orderer, limit);

            BitSet rows = toSegmentBitSet(rowsOfSegment);
            return toMetaSortedIterator(reader.nearest(orderer.geoOrder(), null, rows, new SegmentRows(null), context), context);
        }

        if (!isOrderedWalkCheaper(keysOfSegment.size(), limit))
            return super.orderResultsBy(sstable, context, keysOfSegment, orderer, limit);

        BitSet rows = toSegmentBitSet(rowsOfSegment);
        long maxWalked = V10FilteredOrderIterator.maxWalkedPostings(keysOfSegment.size());
        V10DictionaryReader.OrderedPostings walkIterator = null;
        PrimaryKeyMap pkm = null;
        try
        {
            walkIterator = reader.orderedPostings(null, true, null, true, null, orderer.isAscending(),
                                                  context, orderer.resumeTerm, resumeRow(orderer), rows, maxWalked);
            pkm = primaryKeyMapFactory.newPerSSTablePrimaryKeyMap();
            return new V10FilteredOrderIterator(indexContext,
                                                pkm.getSSTableId(),
                                                metadata.segmentRowIdOffset,
                                                context,
                                                orderer,
                                                keysOfSegment,
                                                rowsOfSegment,
                                                rows,
                                                pkm,
                                                walkIterator,
                                                remainingKeys -> super.orderResultsBy(sstable, context, remainingKeys, orderer, limit));
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(walkIterator);
            FileUtils.closeQuietly(pkm);
            throw t;
        }
    }

    private BitSet toSegmentBitSet(IntArrayList rowsOfSegment)
    {
        BitSet rows = new SparseFixedBitSet(1 + metadata.toSegmentRowId(metadata.maxSSTableRowId));
        for (int i = 0; i < rowsOfSegment.size(); i++)
            rows.set(rowsOfSegment.getInt(i));
        return rows;
    }

    private boolean isNearestCheaper(int rows, int limit)
    {
        return Plan.CostCoefficients.geoWalkCost(rows, limit, reader.meta().postingCount) < Plan.CostCoefficients.geoReadCost(rows);
    }

    private boolean isOrderedWalkCheaper(int rows, int limit)
    {
        return Plan.CostCoefficients.v10OrderedWalkCost(rows, limit, reader.meta().postingCount, 1)
               < Plan.CostCoefficients.orderedReadCost(rows);
    }

    private byte[] borrowEqScratch()
    {
        byte[] buf = EQ_BOUND_SCRATCH.get();
        if (buf.length < fixedValueLength)
        {
            buf = new byte[fixedValueLength];
            EQ_BOUND_SCRATCH.set(buf);
        }
        // the terms of the types with values shorter than the terms are padded with zeros
        Arrays.fill(buf, 0, fixedValueLength, (byte) 0);
        return buf;
    }

    private byte[] encodeBound(Expression.Bound bound)
    {
        if (bound == null)
            return null;
        byte[] out = new byte[fixedValueLength];
        TypeUtil.toComparableBytes(bound.value.encoded, indexContext.getValidator(), out);
        return out;
    }

    private void checkTermsWidth()
    {
        if (fixedValueLength != expectedWidth)
            throw new FeatureNeedsIndexRebuildException(String.format(KDTreeIndexSearcher.INDEX_TERMS_HAVE_OTHER_WIDTH, indexContext.getIndexName(), fixedValueLength, expectedWidth));
        int minWidth = metadata.minTerm.remaining();
        int maxWidth = metadata.maxTerm.remaining();
        if (indexContext.getValidator().unwrap() instanceof DecimalType && (minWidth != expectedWidth || maxWidth != expectedWidth))
            throw new FeatureNeedsIndexRebuildException(String.format(KDTreeIndexSearcher.INDEX_MIN_MAX_TERMS_HAVE_OTHER_WIDTH, indexContext.getIndexName(), minWidth, maxWidth, expectedWidth));
    }

    @Override
    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("indexContext", indexContext)
                          .add("count", reader.meta().postingCount)
                          .add("fixedValueLength", fixedValueLength)
                          .add("blocks", reader.meta().numBlocks)
                          .toString();
    }

    @Override
    public void close()
    {
        reader.close();
    }
}
