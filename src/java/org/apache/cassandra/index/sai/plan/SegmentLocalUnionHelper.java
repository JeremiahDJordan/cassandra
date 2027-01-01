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

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.IndexSearcherContext;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.PostingListKeyRangeIterator;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v1.IndexSearcher;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.postings.WindowedBitSetUnionPostingList;
import org.apache.cassandra.index.sai.disk.v10.V10CountingSearcher;
import org.apache.cassandra.index.sai.disk.v10.V10LiteralIndexSearcher;
import org.apache.cassandra.index.sai.iterators.KeyRangeConcatIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeTermIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.Throwables;

/**
 * Batched exact-lookup planning and per-segment union execution for format JA {@link Plan.Union} queries.
 * Combines disjunction and IN-list postings within each JA segment on row IDs before materializing primary keys.
 * When {@code use_term_statistics} is false, non-batchable range, prefix, and pattern disjuncts are cached during
 * planning and remain on the ordinary path while {@code IN} and equality predicates are combined per segment.
 */
final class SegmentLocalUnionHelper
{
    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    private SegmentLocalUnionHelper()
    {
    }

    /**
     * Plans {@code OR} / {@code IN} index scans using batched exact counts on format JA segments, with enabled term
     * histograms only for the rare values, avoiding per-term {@link PrimaryKeyMap} opens and cached iterators
     * during planning so execution can combine postings per segment.
     */
    static void addBatchedOrIndexScans(QueryController controller,
                                       Plan.Builder builder,
                                       Collection<Expression> expressions,
                                       Plan.DataScope scope)
    {
        Map<IndexContext, List<Expression>> literalGroups = new LinkedHashMap<>();
        List<Expression> otherExpressions = new ArrayList<>();

        for (Expression expression : expressions)
        {
            if (expression.getOp() == Expression.Op.NOT_EQ)
            {
                builder.add(controller.buildInequalityPlan(expression, scope));
            }
            else if (expression.getOp().isNullPredicate()
                     || expression.getOp() == Expression.Op.NOT_MATCH
                     || expression.hasUnindexedEmptyValue())
            {
                builder.add(controller.buildIndexScanPlan(expression, scope));
            }
            else if (expression.isLiteral()
                     && isExactCountEligible(expression)
                     && !controller.hasCachedKeyIterator(expression, scope))
            {
                List<Expression> group = literalGroups.get(expression.context);
                if (group == null)
                {
                    group = new ArrayList<>();
                    literalGroups.put(expression.context, group);
                }
                group.add(expression);
            }
            else
            {
                otherExpressions.add(expression);
            }
        }

        AbstractBounds<PartitionPosition> mergeRange = controller.mergeRange();
        QueryContext queryContext = controller.queryContext();
        long tableRows = controller.planFactory.tableMetrics.rows;

        for (Map.Entry<IndexContext, List<Expression>> entry : literalGroups.entrySet())
        {
            List<Expression> group = entry.getValue();
            if (group.size() <= 1)
            {
                addSingleExactOrFallback(controller, builder, group.get(0), scope, tableRows);
                continue;
            }

            QueryView view = controller.getQueryView(entry.getKey()).forScope(scope);
            if (!supportsV10LiteralBatchCount(view, mergeRange))
            {
                for (int i = 0; i < group.size(); i++)
                    addSingleExactOrFallback(controller, builder, group.get(i), scope, tableRows);
                continue;
            }

            if (controller.usesTermsHistograms())
            {
                controller.addIndexScansUsingHistograms(builder, group, scope);
                continue;
            }

            List<Expression> searchedGroup = new ArrayList<>(group.size());
            for (int i = 0; i < group.size(); i++)
                searchedGroup.add(group.get(i).searchedRanges().get(0));

            Map<SSTableIndex, long[]> countsOfIndexes = new IdentityHashMap<>();
            try
            {
                for (SSTableIndex index : view.sstableIndexes)
                {
                    queryContext.checkpoint();
                    if (index.isEmpty())
                        continue;
                    long[] counts = new long[group.size()];
                    countsOfIndexes.put(index, counts);
                    List<Segment> segments = index.getSegments();
                    for (int s = 0; s < segments.size(); s++)
                    {
                        Segment segment = segments.get(s);
                        if (!segment.intersects(mergeRange))
                            continue;
                        long[] segCounts = ((V10LiteralIndexSearcher) segment.getIndexSearcher()).countBatch(searchedGroup, queryContext);
                        for (int i = 0; i < counts.length; i++)
                            counts[i] += segCounts[i];
                    }
                }
            }
            catch (Throwable t)
            {
                throw Throwables.cleaned(t);
            }

            for (int i = 0; i < group.size(); i++)
            {
                queryContext.checkpointPeriodically(i);
                int position = i;
                long matchingRowCount = controller.sumMatchingRows(group.get(i), scope,
                                                                   index -> index.estimateMatchingRowsCount(searchedGroup.get(position)),
                                                                   index -> index.isEmpty() ? 0L : countsOfIndexes.get(index)[position]);
                builder.add(controller.planFactory.indexScan(group.get(i), Math.min(matchingRowCount, tableRows), scope));
            }
        }

        for (int i = 0; i < otherExpressions.size(); i++)
            addSingleExactOrFallback(controller, builder, otherExpressions.get(i), scope, tableRows);
    }

    /**
     * Executes a {@link Plan.Union} by combining eligible format JA segment postings on row IDs before building
     * primary key iterators. Returns {@code null} when fewer than two union leaves are eligible so the caller
     * falls back to the default union execution.
     */
    @Nullable
    static KeyRangeIterator executeUnion(QueryController controller, List<Plan.KeysIteration> subplans)
    {
        List<Plan.IndexScan> eligibleScans = new ArrayList<>();
        List<Plan.KeysIteration> fallbackPlans = new ArrayList<>();
        flattenUnionSubplans(controller, subplans, eligibleScans, fallbackPlans);
        if (eligibleScans.size() <= 1)
            return null;

        Map<IndexScopeKey, List<Expression>> groups = new LinkedHashMap<>();
        for (int i = 0; i < eligibleScans.size(); i++)
        {
            Plan.IndexScan scan = eligibleScans.get(i);
            IndexScopeKey key = new IndexScopeKey(scan.predicate.context, scan.scope);
            List<Expression> exprs = groups.get(key);
            if (exprs == null)
            {
                exprs = new ArrayList<>();
                groups.put(key, exprs);
            }
            exprs.add(scan.predicate.searchedRanges().get(0));
        }

        AbstractBounds<PartitionPosition> mergeRange = controller.mergeRange();
        QueryContext queryContext = controller.queryContext();
        if (!hasCombinableSegment(controller, groups, mergeRange, queryContext))
            return null;

        List<KeyRangeIterator> outerIterators = new ArrayList<>();
        Set<SSTableIndex> referencedIndexes = new HashSet<>();
        Map<CrossColumnBucketKey, List<SegmentExpressions>> crossColumnBuckets = new LinkedHashMap<>();
        try
        {
            for (Map.Entry<IndexScopeKey, List<Expression>> entry : groups.entrySet())
            {
                IndexContext indexContext = entry.getKey().context;
                Plan.DataScope scope = entry.getKey().scope;
                List<Expression> expressions = entry.getValue();
                QueryView view = controller.getQueryView(indexContext).forScope(scope);

                if (!view.memtableIndexes.isEmpty())
                {
                    for (int i = 0; i < expressions.size(); i++)
                    {
                        queryContext.checkpointPeriodically(i);
                        KeyRangeIterator memIter = indexContext.searchMemtable(queryContext, view.memtableIndexes, expressions.get(i), mergeRange, false);
                        if (KeyRangeTermIterator.hasKeys(memIter))
                            outerIterators.add(memIter);
                    }
                }

                for (SSTableIndex index : view.sstableIndexes)
                {
                    queryContext.checkpoint();
                    if (index.isEmpty())
                        continue;

                    List<Segment> intersecting = intersectingSegments(index, mergeRange);
                    if (intersecting.isEmpty())
                        continue;

                    referenceIndex(index, referencedIndexes);
                    queryContext.addSstablesHit(1);

                    if (!allSupportPostingSearch(intersecting))
                    {
                        for (int i = 0; i < expressions.size(); i++)
                        {
                            queryContext.checkpoint();
                            KeyRangeIterator ki = index.search(expressions.get(i), mergeRange, queryContext, false, false);
                            if (ki != null && ki.getMaxKeys() > 0)
                                outerIterators.add(ki);
                            else
                                FileUtils.closeQuietly(ki);
                        }
                        continue;
                    }

                    if (intersecting.size() == 1 && intersecting.get(0).metadata.segmentRowIdOffset == 0L)
                    {
                        Segment segment = intersecting.get(0);
                        CrossColumnBucketKey bucketKey = new CrossColumnBucketKey(index.getSSTable().descriptor.id,
                                                                                  indexContext.getDefinition().isStatic(),
                                                                                  indexContext.getDefinition().isPartitionKey());
                        List<SegmentExpressions> bucket = crossColumnBuckets.get(bucketKey);
                        if (bucket == null)
                        {
                            bucket = new ArrayList<>();
                            crossColumnBuckets.put(bucketKey, bucket);
                        }
                        bucket.add(new SegmentExpressions(index, segment, expressions));
                    }
                    else
                    {
                        KeyRangeIterator multiSegIter = buildPerSegmentUnionIterator(intersecting, expressions, mergeRange, queryContext);
                        if (multiSegIter != null && multiSegIter.getMaxKeys() > 0)
                            outerIterators.add(multiSegIter);
                        else
                            FileUtils.closeQuietly(multiSegIter);
                    }
                }
            }

            for (List<SegmentExpressions> bucket : crossColumnBuckets.values())
            {
                KeyRangeIterator bucketIter = buildCrossColumnBucketIterator(bucket, mergeRange, queryContext);
                if (bucketIter != null && bucketIter.getMaxKeys() > 0)
                    outerIterators.add(bucketIter);
                else
                    FileUtils.closeQuietly(bucketIter);
            }

            for (int i = 0; i < fallbackPlans.size(); i++)
                outerIterators.add((KeyRangeIterator) fallbackPlans.get(i).execute(controller));

            KeyRangeIterator union = KeyRangeUnionIterator.build(outerIterators);
            return wrapWithReferencedIndexes(union, referencedIndexes, queryContext);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(outerIterators);
            releaseIndexesQuietly(referencedIndexes);
            throw Throwables.cleaned(t);
        }
    }

    private static void addSingleExactOrFallback(QueryController controller,
                                                 Plan.Builder builder,
                                                 Expression expression,
                                                 Plan.DataScope scope,
                                                 long tableRows)
    {
        if (!controller.usesTermsHistograms() && isExactCountEligible(expression) && !controller.hasCachedKeyIterator(expression, scope))
        {
            long exact = tryExactCount(controller, expression, scope);
            if (exact >= 0L)
            {
                builder.add(controller.planFactory.indexScan(expression, Math.min(exact, tableRows), scope));
                return;
            }
        }
        builder.add(controller.buildIndexScanPlan(expression, scope));
    }

    private static boolean isExactCountEligible(Expression predicate)
    {
        Expression.Op op = predicate.getOp();
        return (op == Expression.Op.EQ
                || op == Expression.Op.MATCH
                || op == Expression.Op.CONTAINS_KEY
                || op == Expression.Op.CONTAINS_VALUE)
               && predicate.phrase() == null
               && predicate.lower != null
               && !predicate.context.isVector()
               && predicate.withUncanonicalizedBounds() == null
               && predicate.searchedRanges().size() == 1;
    }

    private static long tryExactCount(QueryController controller, Expression predicate, Plan.DataScope scope)
    {
        AbstractBounds<PartitionPosition> mergeRange = controller.mergeRange();
        QueryContext queryContext = controller.queryContext();
        QueryView view = controller.getQueryView(predicate.context).forScope(scope);
        boolean hasCountableSegment = false;
        for (SSTableIndex index : view.sstableIndexes)
        {
            if (index.isEmpty())
                continue;
            List<Segment> segments = index.getSegments();
            for (int s = 0; s < segments.size(); s++)
            {
                Segment segment = segments.get(s);
                if (!segment.intersects(mergeRange))
                    continue;
                if (!(segment.getIndexSearcher() instanceof V10CountingSearcher))
                    return -1L;
                hasCountableSegment = true;
            }
        }
        if (!hasCountableSegment)
            return -1L;

        Expression searched = predicate.searchedRanges().get(0);
        return controller.sumMatchingRows(predicate, scope,
                                          index -> index.estimateMatchingRowsCount(searched),
                                          index -> countRows(index, searched, mergeRange, queryContext));
    }

    private static long countRows(SSTableIndex index, Expression searched, AbstractBounds<PartitionPosition> mergeRange, QueryContext queryContext)
    {
        long count = 0L;
        try
        {
            for (Segment segment : index.getSegments())
            {
                if (segment.intersects(mergeRange))
                    count += ((V10CountingSearcher) segment.getIndexSearcher()).count(searched, queryContext);
            }
        }
        catch (Throwable t)
        {
            throw Throwables.cleaned(t);
        }
        return count;
    }

    private static boolean supportsV10LiteralBatchCount(QueryView view, AbstractBounds<PartitionPosition> mergeRange)
    {
        boolean hasCountableSegment = false;
        for (SSTableIndex index : view.sstableIndexes)
        {
            if (index.isEmpty())
                continue;
            List<Segment> segments = index.getSegments();
            for (int s = 0; s < segments.size(); s++)
            {
                Segment segment = segments.get(s);
                if (!segment.intersects(mergeRange))
                    continue;
                if (!(segment.getIndexSearcher() instanceof V10LiteralIndexSearcher))
                    return false;
                hasCountableSegment = true;
            }
        }
        return hasCountableSegment;
    }

    private static void flattenUnionSubplans(QueryController controller,
                                             List<Plan.KeysIteration> subplans,
                                             List<Plan.IndexScan> eligibleScans,
                                             List<Plan.KeysIteration> fallbackPlans)
    {
        for (int i = 0; i < subplans.size(); i++)
        {
            Plan.KeysIteration subplan = subplans.get(i);
            if (subplan instanceof Plan.Union)
            {
                flattenUnionSubplans(controller, ((Plan.Union) subplan).subplansList(), eligibleScans, fallbackPlans);
            }
            else if (subplan instanceof Plan.IndexScan && isSegmentCombinableScan(controller, (Plan.IndexScan) subplan))
            {
                eligibleScans.add((Plan.IndexScan) subplan);
            }
            else
            {
                fallbackPlans.add(subplan);
            }
        }
    }

    private static boolean isSegmentCombinableScan(QueryController controller, Plan.IndexScan scan)
    {
        if (scan.ordering != null || scan.predicate == null)
            return false;
        Expression predicate = scan.predicate;
        Expression.Op op = predicate.getOp();
        if (op.isNonEquality()
            || op.isNullPredicate()
            || op == Expression.Op.NOT_MATCH
            || predicate.withUncanonicalizedBounds() != null
            || predicate.searchedRanges().size() != 1
            || predicate.context.isVector())
        {
            return false;
        }
        return !controller.hasCachedKeyIterator(predicate, scan.scope);
    }

    private static boolean hasCombinableSegment(QueryController controller,
                                                Map<IndexScopeKey, List<Expression>> groups,
                                                AbstractBounds<PartitionPosition> mergeRange,
                                                QueryContext queryContext)
    {
        for (IndexScopeKey key : groups.keySet())
        {
            QueryView view = controller.getQueryView(key.context).forScope(key.scope);
            for (SSTableIndex index : view.sstableIndexes)
            {
                queryContext.checkpoint();
                if (index.isEmpty())
                    continue;
                List<Segment> segments = index.getSegments();
                for (int s = 0; s < segments.size(); s++)
                {
                    Segment segment = segments.get(s);
                    if (segment.intersects(mergeRange) && segment.getIndexSearcher().supportsPostingSearch())
                        return true;
                }
            }
        }
        return false;
    }

    private static List<Segment> intersectingSegments(SSTableIndex index, AbstractBounds<PartitionPosition> mergeRange)
    {
        List<Segment> segments = index.getSegments();
        List<Segment> result = new ArrayList<>(segments.size());
        for (int i = 0; i < segments.size(); i++)
        {
            Segment segment = segments.get(i);
            if (segment.intersects(mergeRange))
                result.add(segment);
        }
        return result;
    }

    private static boolean allSupportPostingSearch(List<Segment> segments)
    {
        for (int i = 0; i < segments.size(); i++)
        {
            if (!segments.get(i).getIndexSearcher().supportsPostingSearch())
                return false;
        }
        return true;
    }

    private static KeyRangeIterator buildPerSegmentUnionIterator(List<Segment> intersecting,
                                                                 List<Expression> expressions,
                                                                 AbstractBounds<PartitionPosition> mergeRange,
                                                                 QueryContext queryContext) throws IOException
    {
        KeyRangeConcatIterator.Builder concat = KeyRangeConcatIterator.builder(intersecting.size());
        try
        {
            for (int i = 0; i < intersecting.size(); i++)
            {
                Segment segment = intersecting.get(i);
                List<PostingList> postings = new ArrayList<>();
                try
                {
                    collectSegmentPostings(segment, expressions, mergeRange, queryContext, postings);
                }
                catch (Throwable t)
                {
                    closePostings(postings);
                    throw t;
                }
                if (postings.isEmpty())
                    continue;
                PostingList combined = WindowedBitSetUnionPostingList.combine(postings, segmentRowCount(segment), queryContext);
                concat.add(segment.getIndexSearcher().toPrimaryKeyIterator(combined, queryContext));
            }
            return concat.build();
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(concat.ranges());
            throw t;
        }
    }

    @Nullable
    private static KeyRangeIterator buildCrossColumnBucketIterator(List<SegmentExpressions> bucket,
                                                                   AbstractBounds<PartitionPosition> mergeRange,
                                                                   QueryContext queryContext) throws IOException
    {
        if (bucket.size() == 1)
        {
            SegmentExpressions only = bucket.get(0);
            List<PostingList> postings = new ArrayList<>();
            try
            {
                collectSegmentPostings(only.segment, only.expressions, mergeRange, queryContext, postings);
            }
            catch (Throwable t)
            {
                closePostings(postings);
                throw t;
            }
            if (postings.isEmpty())
                return null;
            PostingList combined = WindowedBitSetUnionPostingList.combine(postings, segmentRowCount(only.segment), queryContext);
            return only.segment.getIndexSearcher().toPrimaryKeyIterator(combined, queryContext);
        }

        List<PostingList> postings = new ArrayList<>();
        PrimaryKey minKey = null;
        PrimaryKey maxKey = null;
        long minRowId = Long.MAX_VALUE;
        long maxRowId = 0L;
        try
        {
            for (int i = 0; i < bucket.size(); i++)
            {
                SegmentExpressions entry = bucket.get(i);
                int before = postings.size();
                collectSegmentPostings(entry.segment, entry.expressions, mergeRange, queryContext, postings);
                if (postings.size() > before)
                {
                    minKey = KeyRangeIterator.nullSafeMin(minKey, entry.segment.metadata.minKey);
                    maxKey = KeyRangeIterator.nullSafeMax(maxKey, entry.segment.metadata.maxKey);
                    minRowId = Math.min(minRowId, entry.segment.metadata.minSSTableRowId);
                    maxRowId = Math.max(maxRowId, entry.segment.metadata.maxSSTableRowId);
                }
            }
            if (postings.isEmpty())
                return null;
            int rowCount = (int) Math.min(PostingList.END_OF_STREAM, Math.max(0L, maxRowId + 1L));
            PostingList combined = WindowedBitSetUnionPostingList.combine(postings, rowCount, queryContext);
            // Ownership of postings transferred to combined.
            postings.clear();
            SegmentExpressions first = bucket.get(0);
            return wrapCombinedPosting(first.index.getIndexContext(), first.segment, minKey, maxKey, minRowId, maxRowId, combined, queryContext);
        }
        catch (Throwable t)
        {
            closePostings(postings);
            throw t;
        }
    }

    private static KeyRangeIterator wrapCombinedPosting(IndexContext indexContext,
                                                        Segment segment,
                                                        PrimaryKey minKey,
                                                        PrimaryKey maxKey,
                                                        long minRowId,
                                                        long maxRowId,
                                                        PostingList postingList,
                                                        QueryContext queryContext) throws IOException
    {
        PrimaryKeyMap pkm = null;
        try
        {
            IndexSearcherContext searcherContext = new IndexSearcherContext(minKey,
                                                                            maxKey,
                                                                            minRowId,
                                                                            maxRowId,
                                                                            0L,
                                                                            queryContext,
                                                                            postingList);
            pkm = segment.sstableContext.primaryKeyMapFactory().newPerSSTablePrimaryKeyMap(queryContext);
            return new PostingListKeyRangeIterator(indexContext, pkm, searcherContext);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(pkm);
            FileUtils.closeQuietly(postingList);
            throw t;
        }
    }

    private static void collectSegmentPostings(Segment segment,
                                               List<Expression> expressions,
                                               AbstractBounds<PartitionPosition> mergeRange,
                                               QueryContext queryContext,
                                               List<PostingList> out) throws IOException
    {
        IndexSearcher searcher = segment.getIndexSearcher();
        if (searcher instanceof V10LiteralIndexSearcher && expressions.size() > 1)
        {
            List<Expression> batchable = null;
            List<Expression> nonBatchable = null;
            for (int i = 0; i < expressions.size(); i++)
            {
                Expression expr = expressions.get(i);
                if (V10LiteralIndexSearcher.isBatchablePointExpression(expr))
                {
                    if (batchable == null)
                        batchable = new ArrayList<>(expressions.size());
                    batchable.add(expr);
                }
                else
                {
                    if (nonBatchable == null)
                        nonBatchable = new ArrayList<>();
                    nonBatchable.add(expr);
                }
            }

            if (batchable != null && batchable.size() > 1)
            {
                List<PostingList> batchResults = ((V10LiteralIndexSearcher) searcher).searchPostingsBatch(batchable, queryContext);
                for (int i = 0; i < batchResults.size(); i++)
                {
                    PostingList pl = batchResults.get(i);
                    if (pl != null && !pl.isEmpty())
                        out.add(pl);
                    else
                        FileUtils.closeQuietly(pl);
                }
            }
            else if (batchable != null)
            {
                addSinglePosting(searcher, batchable.get(0), mergeRange, queryContext, out);
            }

            if (nonBatchable != null)
            {
                for (int i = 0; i < nonBatchable.size(); i++)
                {
                    queryContext.checkpointPeriodically(i);
                    addSinglePosting(searcher, nonBatchable.get(i), mergeRange, queryContext, out);
                }
            }
            return;
        }

        for (int i = 0; i < expressions.size(); i++)
        {
            queryContext.checkpointPeriodically(i);
            addSinglePosting(searcher, expressions.get(i), mergeRange, queryContext, out);
        }
    }

    private static void addSinglePosting(IndexSearcher searcher,
                                         Expression expr,
                                         AbstractBounds<PartitionPosition> mergeRange,
                                         QueryContext queryContext,
                                         List<PostingList> out) throws IOException
    {
        PostingList pl = searcher.searchSegmentPosting(expr, mergeRange, queryContext);
        if (pl != null && !pl.isEmpty())
            out.add(pl);
        else
            FileUtils.closeQuietly(pl);
    }

    private static KeyRangeIterator wrapWithReferencedIndexes(KeyRangeIterator iterator,
                                                              Set<SSTableIndex> referencedIndexes,
                                                              QueryContext queryContext)
    {
        if (iterator.getMaxKeys() == 0)
        {
            FileUtils.closeQuietly(iterator);
            releaseIndexesQuietly(referencedIndexes);
            return KeyRangeIterator.empty();
        }
        if (referencedIndexes.isEmpty())
            return iterator;
        return new ReferencedKeyRangeIterator(iterator, referencedIndexes, queryContext);
    }

    private static void referenceIndex(SSTableIndex index, Set<SSTableIndex> referencedIndexes)
    {
        if (referencedIndexes.contains(index))
            return;
        boolean success = index.reference();
        if (!success)
            throw new IllegalStateException("Failed to reference the index " + index);
        referencedIndexes.add(index);
    }

    private static void releaseIndexesQuietly(Set<SSTableIndex> referencedIndexes)
    {
        for (SSTableIndex index : referencedIndexes)
        {
            try
            {
                index.release();
            }
            catch (Throwable e)
            {
                logger.error(String.format("Failed to release index %s", index.getSSTable()), e);
            }
        }
    }

    private static void closePostings(List<PostingList> postings)
    {
        for (int i = 0; i < postings.size(); i++)
            FileUtils.closeQuietly(postings.get(i));
    }

    private static int segmentRowCount(Segment segment)
    {
        long span = segment.metadata.maxSSTableRowId - segment.metadata.segmentRowIdOffset + 1L;
        return (int) Math.min(PostingList.END_OF_STREAM, Math.max(0L, span));
    }

    private static final class IndexScopeKey
    {
        final IndexContext context;
        final Plan.DataScope scope;

        IndexScopeKey(IndexContext context, Plan.DataScope scope)
        {
            this.context = context;
            this.scope = scope;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof IndexScopeKey))
                return false;
            IndexScopeKey that = (IndexScopeKey) o;
            return Objects.equals(context, that.context) && scope == that.scope;
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(context, scope);
        }
    }

    private static final class CrossColumnBucketKey
    {
        final SSTableId<?> sstableId;
        final boolean isStatic;
        final boolean isPartitionKey;

        CrossColumnBucketKey(SSTableId<?> sstableId, boolean isStatic, boolean isPartitionKey)
        {
            this.sstableId = sstableId;
            this.isStatic = isStatic;
            this.isPartitionKey = isPartitionKey;
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof CrossColumnBucketKey))
                return false;
            CrossColumnBucketKey that = (CrossColumnBucketKey) o;
            return isStatic == that.isStatic
                   && isPartitionKey == that.isPartitionKey
                   && Objects.equals(sstableId, that.sstableId);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(sstableId, isStatic, isPartitionKey);
        }
    }

    private static final class SegmentExpressions
    {
        final SSTableIndex index;
        final Segment segment;
        final List<Expression> expressions;

        SegmentExpressions(SSTableIndex index, Segment segment, List<Expression> expressions)
        {
            this.index = index;
            this.segment = segment;
            this.expressions = expressions;
        }
    }

    private static final class ReferencedKeyRangeIterator extends KeyRangeIterator
    {
        private final KeyRangeIterator delegate;
        private final Set<SSTableIndex> referencedIndexes;
        private final QueryContext context;
        private boolean closed;

        ReferencedKeyRangeIterator(KeyRangeIterator delegate, Set<SSTableIndex> referencedIndexes, QueryContext context)
        {
            super(delegate.getMinimum(), delegate.getMaximum(), delegate.getMaxKeys());
            this.delegate = delegate;
            this.referencedIndexes = referencedIndexes;
            this.context = context;
        }

        @Override
        public int mergedIterators()
        {
            return delegate.mergedIterators();
        }

        @Override
        protected PrimaryKey computeNext()
        {
            try
            {
                return delegate.hasNext() ? delegate.next() : endOfData();
            }
            finally
            {
                context.checkpoint();
            }
        }

        @Override
        protected void performSkipTo(PrimaryKey nextKey)
        {
            try
            {
                delegate.skipTo(nextKey);
            }
            finally
            {
                context.checkpoint();
            }
        }

        @Override
        public void close()
        {
            if (closed)
                return;
            closed = true;
            FileUtils.closeQuietly(delegate);
            releaseIndexesQuietly(referencedIndexes);
        }
    }
}
