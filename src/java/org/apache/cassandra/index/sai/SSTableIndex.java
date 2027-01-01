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

package org.apache.cassandra.index.sai;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;

import com.google.common.base.MoreObjects;
import com.google.common.base.Objects;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.virtual.SimpleDataSet;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.sai.disk.EmptyIndex;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMapIterator;
import org.apache.cassandra.index.sai.disk.SearchableIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v1.V1SearchableIndex;
import org.apache.cassandra.index.sai.disk.v10.V10PresentRows;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentMeta;
import org.apache.cassandra.index.sai.iterators.KeyRangeAntiJoinIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIntersectionIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.sstable.SSTableIdFactory;
import org.apache.cassandra.io.sstable.SSTableWatcher;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.Throwables;

/**
 * SSTableIndex is created for each column index on individual sstable to track per-column indexer.
 */
public class SSTableIndex implements Comparable<SSTableIndex>
{
    private static final Logger logger = LoggerFactory.getLogger(SSTableIndex.class);

    // sort sstable index by first key then last key
    public static final Comparator<SSTableIndex> COMPARATOR = Comparator.comparing((SSTableIndex s) -> s.getSSTable().first)
                                                                        .thenComparing(s -> s.getSSTable().last)
                                                                        .thenComparing(s -> s.getSSTable().descriptor.id, SSTableIdFactory.COMPARATOR);

    private final SSTableContext sstableContext;
    private final IndexContext indexContext;
    private final SSTableReader sstable;
    private final SearchableIndex searchableIndex;
    private final IndexComponents.ForRead perIndexComponents;

    private final AtomicInteger references = new AtomicInteger(1);
    private final AtomicBoolean indexWasDropped = new AtomicBoolean(false);

    public SSTableIndex(SSTableContext sstableContext, IndexComponents.ForRead perIndexComponents)
    {
        assert perIndexComponents.context().getValidator() != null;
        this.perIndexComponents = perIndexComponents;
        this.searchableIndex = createSearchableIndex(sstableContext, perIndexComponents);

        this.sstableContext = sstableContext.sharedCopy(); // this line must not be before any code that may throw
        this.indexContext = perIndexComponents.context();
        this.sstable = sstableContext.sstable;
    }

    private static SearchableIndex createSearchableIndex(SSTableContext sstableContext, IndexComponents.ForRead perIndexComponents)
    {
        if (CassandraRelevantProperties.SAI_INDEX_READS_DISABLED.getBoolean())
        {
            logger.info("Creating dummy (empty) index searcher for sstable {} as SAI index reads are disabled", sstableContext.sstable.descriptor);
            return new EmptyIndex();
        }

        return perIndexComponents.onDiskFormat().newSearchableIndex(sstableContext, perIndexComponents);
    }

    public IndexContext getIndexContext()
    {
        return indexContext;
    }

    /**
     * Returns the concrete on-disk perIndex components used by this index instance.
     */
    public IndexComponents.ForRead usedPerIndexComponents()
    {
        return perIndexComponents;
    }

    public SSTableContext getSSTableContext()
    {
        return sstableContext;
    }

    public List<Segment> getSegments()
    {
        return searchableIndex.getSegments();
    }

    public long indexFileCacheSize()
    {
        return searchableIndex.indexFileCacheSize();
    }

    /**
     * @return number of indexed rows, note that rows may have been updated or removed in sstable.
     */
    public long getRowCount()
    {
        return searchableIndex.getRowCount();
    }

    /**
     * Returns the total number of terms in all indexed rows of this index.
     * This number is approximate because it does not account for any deletions
     * that may have occurred since the index was built.
     */
    public long getApproximateTermCount()
    {
        return searchableIndex.getApproximateTermCount();
    }

    /**
     * Estimates the number of rows that would be returned by this index given the predicate using the index
     * histogram.
     * Note that this is not a guarantee of the number of rows that will actually be returned.
     *
     * @param context of the query that the estimate is for, if any
     * @param beforeSegment called before the estimate of each segment, and once for an empty index
     * @return an approximate number of the matching rows
     */
    public long estimateMatchingRowsCount(Expression predicate, @Nullable QueryContext context, Runnable beforeSegment)
    {
        return searchableIndex.estimateMatchingRowsCount(predicate, context, beforeSegment);
    }

    /**
     * Counts the number of rows that would be returned by this index given the predicate.
     *
     * @return the row count
     */
    public long getMatchingRowsCount(Expression predicate, AbstractBounds<PartitionPosition> keyRange, QueryContext queryContext)
    {
        queryContext.checkpoint();
        queryContext.addSstablesHit(1);
        assert !isReleased();

        try
        {
            if (!predicate.getOp().isNullPredicate()
                && predicate.getOp() != Expression.Op.NOT_MATCH
                && !predicate.getOp().isNonEquality())
            {
                return searchableIndex.getMatchingRowsCount(predicate, keyRange, queryContext);
            }

            try (KeyRangeIterator keyIterator = search(predicate, keyRange, queryContext, false))
            {
                return keyIterator.getMaxKeys();
            }
        }
        catch (Throwable e)
        {
            if (logger.isDebugEnabled() && !(e instanceof AbortedOperationException))
                logger.debug(String.format("Failed search an index %s.", getSSTable()), e);
            throw Throwables.cleaned(e);
        }
    }

    /**
     * @return total size of per-column SAI components, in bytes
     */
    public long sizeOfPerColumnComponents()
    {
        return perIndexComponents.liveSizeOnDiskInBytes();
    }

    /**
     * @return total size of per-sstable SAI components, in bytes
     */
    public long sizeOfPerSSTableComponents()
    {
        return sstableContext.usedPerSSTableComponents().liveSizeOnDiskInBytes();
    }

    /**
     * @return the smallest possible sstable row id in this index.
     */
    public long minSSTableRowId()
    {
        return searchableIndex.minSSTableRowId();
    }

    /**
     * @return the largest possible sstable row id in this index.
     */
    public long maxSSTableRowId()
    {
        return searchableIndex.maxSSTableRowId();
    }

    public ByteBuffer minTerm()
    {
        return searchableIndex.minTerm();
    }

    public ByteBuffer maxTerm()
    {
        return searchableIndex.maxTerm();
    }

    public DecoratedKey minKey()
    {
        return searchableIndex.minKey();
    }

    public DecoratedKey maxKey()
    {
        return searchableIndex.maxKey();
    }

    // Returns an iterator for NEQ, NOT_CONTAINS_KEY, NOT_CONTAINS_VALUE, which
    // 1. Either includes everything if the column type values can be truncated and
    // thus the keys cannot be matched precisely,
    // 2. or includes everything minus the keys matching the expression
    // if the column type values cannot be truncated, i.e., matching the keys is always precise.
    // (not matching precisely will lead to false negatives)
    // 3. or includes everything if the expression's value is an empty value that the index doesn't store, which
    // matches no indexed value (see Expression#hasUnindexedEmptyValue).
    // The negations on a collection index (NOT CONTAINS, NOT CONTAINS KEY and m[k] != v) include everything, because
    // the index can match keys whose collection no longer holds the value (see IndexContext#canSubtractMatches).
    //
    // keys k such that row(k) not contains v = (all keys) \ (keys k such that row(k) contains v)
    //
    // For an index on a static column, all keys are the keys of the static rows of all partitions, which match the
    // whole partitions, including those with only a static row and those without one.
    //
    // Note that rows in other indexes are not matched, so this can return false positives,
    // but they are not a problem as post-filtering would get rid of them.
    // The keys matched in other indexes cannot be safely subtracted
    // as indexes may contain false positives caused by deletes and updates.
    //
    // This relies on every source of the query (sstables and memtables) providing the keys of all its rows, so the
    // caller can ask not to subtract (see KeyRangeTermIterator).
    private KeyRangeIterator getNonEqIterator(Expression expression,
                                              AbstractBounds<PartitionPosition> keyRange,
                                              QueryContext context,
                                              boolean defer,
                                              boolean subtractMatches) throws IOException
    {
        KeyRangeIterator allKeys = allSSTableKeys(keyRange, context);
        if (!subtractMatches
            || TypeUtil.supportsRounding(expression.validator)
            || !this.getVersion().onDiskFormat().indexFeatureSet().isRowAware()
            || expression.hasUnindexedEmptyValue()
            || !IndexContext.canSubtractMatches(expression)
            || hasTruncatedTerms())
        {
            return allKeys;
        }
        else
        {
            Expression negExpression = expression.negated();
            KeyRangeIterator matchedKeys = searchableIndex.search(negExpression, keyRange, context, defer);
            return KeyRangeAntiJoinIterator.create(allKeys, matchedKeys);
        }
    }

    public KeyRangeIterator search(Expression expression,
                                   AbstractBounds<PartitionPosition> keyRange,
                                   QueryContext context,
                                   boolean defer) throws IOException
    {
        return search(expression, keyRange, context, defer, true);
    }

    /**
     * @param subtractMatches for a negative expression (NEQ, NOT_CONTAINS_KEY, NOT_CONTAINS_VALUE), whether to leave
     *                        out the keys whose row matches the negated expression, when possible, or return all keys
     */
    public KeyRangeIterator search(Expression expression,
                                   AbstractBounds<PartitionPosition> keyRange,
                                   QueryContext context,
                                   boolean defer,
                                   boolean subtractMatches) throws IOException
    {
        if (expression.getOp().isNullPredicate())
        {
            boolean present = expression.getOp() == Expression.Op.IS_NOT_NULL;
            if (getVersion() != Version.JA || indexContext.isVector() || !(searchableIndex instanceof V1SearchableIndex)
                || (!present && (!subtractMatches || sstable.mayHaveTombstones())))
                return allSSTableKeys(keyRange, context);

            V10PresentRows rows = ((V1SearchableIndex) searchableIndex).presentRows(present, context);
            return rows == null ? allSSTableKeys(keyRange, context) : keysWithPresence(keyRange, rows, context);
        }
        if (expression.getOp() == Expression.Op.NOT_MATCH)
        {
            KeyRangeIterator candidates = allSSTableKeys(keyRange, context);
            if (!subtractMatches)
                return candidates;

            try
            {
                return subtractMatches(candidates, expression, keyRange, context, defer);
            }
            catch (Throwable t)
            {
                FileUtils.closeQuietly(candidates);
                throw t;
            }
        }
        if (expression.getOp().isNonEquality())
        {
            return getNonEqIterator(expression, keyRange, context, defer, subtractMatches);
        }

        return searchableIndex.search(expression, keyRange, context, defer);
    }

    /**
     * @return whether any segment of this index contains prefix-truncated literal terms
     */
    public boolean hasTruncatedTerms()
    {
        if (!getVersion().onOrAfter(Version.JA) || indexContext.isVector() || !(searchableIndex instanceof V1SearchableIndex))
            return false;
        List<Segment> segments = getSegments();
        for (int i = 0; i < segments.size(); i++)
        {
            if (V10SegmentMeta.hasTruncatedTerms(segments.get(i).metadata.componentMetadatas.getOptional(IndexComponentType.TERMS_DATA)))
                return true;
        }
        return false;
    }

    /**
     * @return the rows with a value for the column, or {@code null} if they aren't known
     */
    @Nullable
    public V10PresentRows presentRows(QueryContext context)
    {
        return getVersion() == Version.JA && !indexContext.isVector() && searchableIndex instanceof V1SearchableIndex
               ? ((V1SearchableIndex) searchableIndex).presentRows(true, true, context)
               : null;
    }

    private KeyRangeIterator keysWithPresence(AbstractBounds<PartitionPosition> keyRange, V10PresentRows rows, QueryContext context) throws IOException
    {
        try
        {
            return PrimaryKeyMapIterator.create(sstableContext, keyRange, false, rows, context);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(rows);
            throw t;
        }
    }

    /** Only subtract from candidates whose indexed value cannot have been overwritten in another source. */
    public KeyRangeIterator subtractMatches(KeyRangeIterator candidates, Expression expression,
                                             AbstractBounds<PartitionPosition> keyRange, QueryContext context,
                                             boolean defer) throws IOException
    {
        if (!indexFeatureSet().isRowAware() || !indexContext.getDefinition().isRegular())
            return candidates;

        if (expression.getOp() == Expression.Op.IS_NULL)
        {
            if (getVersion() != Version.JA || indexContext.isVector() || !(searchableIndex instanceof V1SearchableIndex)
                || sstable.mayHaveTombstones())
                return candidates;
            V10PresentRows rows = ((V1SearchableIndex) searchableIndex).presentRows(true, context);
            return rows == null ? candidates : KeyRangeAntiJoinIterator.create(candidates, keysWithPresence(keyRange, rows, context));
        }

        assert expression.getOp() == Expression.Op.NOT_MATCH;
        // An expired or deleted term can still have a posting, and prefix-truncated terms can produce false positives.
        if (!expression.canSubtractMatches() || sstable.mayHaveTombstones() || expression.hasUnindexedEmptyValue() || hasTruncatedTerms())
            return candidates;

        KeyRangeIntersectionIterator.Builder matches = KeyRangeIntersectionIterator.builder().withTimeoutChecks(context);
        try
        {
            for (Expression match : expression.negatedMatches())
                matches.add(searchableIndex.search(match, keyRange, context, defer));
            return KeyRangeAntiJoinIterator.create(candidates, matches.build());
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(matches.ranges());
            throw t;
        }
    }

    public List<CloseableIterator<PrimaryKeyWithSortKey>> orderBy(Orderer orderer,
                                                                  Expression predicate,
                                                                  AbstractBounds<PartitionPosition> keyRange,
                                                                  QueryContext context,
                                                                  int limit,
                                                                  long totalRows) throws IOException
    {
        context.checkpoint();
        context.addSstablesHit(1);
        assert !isReleased();

        return searchableIndex.orderBy(orderer, predicate, keyRange, context, limit, totalRows);
    }

    public void populateSegmentView(SimpleDataSet dataSet)
    {
        searchableIndex.populateSystemView(dataSet, sstable);
    }

    public Version getVersion()
    {
        return perIndexComponents.version();
    }

    public IndexFeatureSet indexFeatureSet()
    {
        return getVersion().onDiskFormat().indexFeatureSet();
    }

    public SSTableReader getSSTable()
    {
        return sstable;
    }

    public boolean reference()
    {
        while (true)
        {
            int n = references.get();
            if (n <= 0)
                return false;
            if (references.compareAndSet(n, n + 1))
            {
                return true;
            }
        }
    }

    public boolean isReleased()
    {
        return references.get() <= 0;
    }

    public boolean isEmpty()
    {
        return searchableIndex instanceof EmptyIndex;
    }

    public void release()
    {
        int n = references.decrementAndGet();

        if (n == 0)
        {
            FileUtils.closeQuietly(searchableIndex);
            sstableContext.close();

            /*
             * When SSTable is removed, storage-attached index components will be automatically removed by LogTransaction.
             * We only remove index components explicitly in case of index corruption or index rebuild if immutable
             * components are not in use.
             */
            if (indexWasDropped.get())
            {
                // Apache Cassandra's components are streamable: delete their files under the stream/rebuild
                // reservation of the SSTable, unless an index of the same name has been created since
                if (perIndexComponents.version().isApache())
                {
                    StorageAttachedIndexGroup.deleteFilesWhenNotStreamed(sstable, indexContext.getIndexName(), perIndexComponents.allAsCustomComponents());
                }
                else
                {
                    // A storage-attached index created since with the same name has deleted these files already (see
                    // StorageAttachedIndex#onAddedToExistingTable), and its own have the same names.
                    synchronized (StorageAttachedIndex.SAME_NAME_FILES_LOCK)
                    {
                        if (!StorageAttachedIndex.hasStorageAttachedIndexNamed(sstable.metadata(), indexContext.getIndexName()))
                            SSTableWatcher.instance.onIndexDropped(sstable.metadata(), perIndexComponents.forWrite());
                    }
                }
            }
        }
    }

    /**
     * Indicates that this index has been dropped by the user, and so the underlying files can be safely removed.
     */
    public void markIndexDropped()
    {
        indexWasDropped.getAndSet(true);
        release();
    }

    public boolean equals(Object o)
    {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SSTableIndex other = (SSTableIndex)o;
        return Objects.equal(sstableContext, other.sstableContext) && Objects.equal(indexContext, other.indexContext);
    }

    public int hashCode()
    {
        return Objects.hashCode(sstableContext, indexContext);
    }

    public List<CloseableIterator<PrimaryKeyWithSortKey>> orderResultsBy(QueryContext context, List<PrimaryKey> keys, Orderer orderer, int limit, long totalRows) throws IOException
    {
        context.checkpoint();
        context.addSstablesHit(1);
        assert !isReleased();

        return searchableIndex.orderResultsBy(context, keys, orderer, limit, totalRows);
    }

    public String toString()
    {
        return MoreObjects.toStringHelper(this)
                          .add("column", indexContext.getColumnName())
                          .add("sstable", sstable.descriptor)
                          .add("totalRows", sstable.getTotalRows())
                          .toString();
    }

    @Override
    public int compareTo(SSTableIndex index)
    {
        // SSTableReader is truly unique for comparison which is relied on in IntervalTree
        return getSSTable().compareTo(index.getSSTable());
    }

    protected final KeyRangeIterator allSSTableKeys(AbstractBounds<PartitionPosition> keyRange, QueryContext context) throws IOException
    {
        return PrimaryKeyMapIterator.create(sstableContext, keyRange, indexContext.getDefinition().isStatic(), null, context);
    }
}
