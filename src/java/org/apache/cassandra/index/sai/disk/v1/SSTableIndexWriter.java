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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.base.Preconditions;
import com.google.common.base.Stopwatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.quantization.ProductQuantization;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.compaction.CompactionInterruptedException;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.CompactedRows;
import org.apache.cassandra.index.sai.disk.PerIndexWriter;
import org.apache.cassandra.index.sai.disk.apache.ApacheSegmentMetadata;
import org.apache.cassandra.index.sai.disk.apache.ApacheTermType;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v3.V3OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v5.V5OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v5.V5VectorIndexSearcher;
import org.apache.cassandra.index.sai.disk.v5.V5VectorPostingsWriter;
import org.apache.cassandra.index.sai.disk.v10.V10IndexOutputs;
import org.apache.cassandra.index.sai.disk.v10.V10NumericSegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v10.V10PresentRows;
import org.apache.cassandra.index.sai.disk.v10.V10SegmentSources;
import org.apache.cassandra.index.sai.disk.v10.V10TermsMerge;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SegmentMeta;
import org.apache.cassandra.index.sai.disk.vector.CassandraDiskAnn;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.VectorCompression.CompressionType;
import org.apache.cassandra.index.sai.metrics.IndexMetrics;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.NamedMemoryLimiter;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Throwables;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Column index writer that accumulates (on-heap) indexed data from a compacted SSTable as it's being flushed to disk.
 */
@NotThreadSafe
public class SSTableIndexWriter implements PerIndexWriter
{
    private static final Logger logger = LoggerFactory.getLogger(SSTableIndexWriter.class);

    private final IndexComponents.ForWrite perIndexComponents;
    private final IndexContext indexContext;
    // how Apache Cassandra encodes the terms, if the components are in its format
    @Nullable
    private final ApacheTermType apacheTermType;
    private final IndexMetrics indexMetrics;
    private final long nowInSec = FBUtilities.nowInSeconds();
    private final NamedMemoryLimiter limiter;
    private final BooleanSupplier isIndexDropped;
    private final BooleanSupplier isIndexUnloaded;
    private final long keyCount;
    private final boolean isFlush;
    private boolean checkCount;
    private long indexedCells;
    private boolean missingPresence;

    private boolean aborted = false;
    private boolean needsRowRebuild = false;

    // segment writer
    private SegmentBuilder currentBuilder;
    @Nullable
    private V10IndexOutputs v10Outputs;
    // the segments that terms are copied from
    @Nullable
    private V10SegmentSources sources;
    private final List<SegmentMetadata> segments = new ArrayList<>();

    public SSTableIndexWriter(IndexComponents.ForWrite perIndexComponents, NamedMemoryLimiter limiter,
                              BooleanSupplier isIndexDropped, BooleanSupplier isIndexUnloaded, long keyCount)
    {
        this(perIndexComponents, limiter, isIndexDropped, isIndexUnloaded, keyCount, false);
    }

    public SSTableIndexWriter(IndexComponents.ForWrite perIndexComponents, NamedMemoryLimiter limiter,
                              BooleanSupplier isIndexDropped, BooleanSupplier isIndexUnloaded, long keyCount,
                              boolean isFlush)
    {
        this.perIndexComponents = perIndexComponents;
        this.indexContext = perIndexComponents.context();
        this.apacheTermType = perIndexComponents.version().isApache() ? ApacheTermType.of(indexContext.getValidator()) : null;
        Preconditions.checkNotNull(indexContext, "Provided components %s are the per-sstable ones, expected per-index ones", perIndexComponents);
        this.indexMetrics = indexContext.getIndexMetrics().orElse(null);
        this.limiter = limiter;
        this.isIndexDropped = isIndexDropped;
        this.isIndexUnloaded = isIndexUnloaded;
        this.keyCount = keyCount;
        this.isFlush = isFlush;
        this.checkCount = perIndexComponents.version() == Version.JA && V10OnDiskFormat.supportsCount(indexContext);
    }

    /**
     * Copies the terms of the rows from the segments of the sstables that the compaction reads, where that is possible.
     */
    public void copyFrom(CompactedRows rows)
    {
        try
        {
            sources = V10SegmentSources.open(perIndexComponents, rows, keyCount);
        }
        catch (Exception | FSReadError e)
        {
            indexContext.onMergeFailure(rows.sstables());
            logger.warn(indexContext.logMessage("Failed to open segments of input SSTables {} while compacting {}, so the index is built from the rows"),
                        rows.sstables(), perIndexComponents.descriptor(), e);
        }
    }

    public boolean needsRowRebuild()
    {
        return needsRowRebuild && !aborted;
    }

    @Override
    public IndexContext indexContext()
    {
        return indexContext;
    }

    @Override
    public IndexComponents.ForWrite writtenComponents()
    {
        return perIndexComponents;
    }

    @Override
    public void addRow(PrimaryKey key, Row row, long sstableRowId) throws IOException
    {
        if (maybeAbort() || needsRowRebuild)
            return;

        // This is to avoid duplicates (and also reduce space taken by indexes on static columns).
        // An index on a static column indexes static rows only.
        // An index on a clustering or regular column indexes regular rows only.
        // An index on a partition key column indexes both: a partition can consist of a static row alone, and it
        // would be missed if its static row wasn't indexed. This matches what the memtable index and memtable flush
        // write, and what Apache Cassandra writes.
        ColumnMetadata column = indexContext.getDefinition();
        if (!column.isPartitionKey() && column.isStatic() != row.isStatic())
            return;

        if (indexContext.isNonFrozenCollection())
        {
            Iterator<ByteBuffer> valueIterator = indexContext.getValuesOf(row, nowInSec);
            if (valueIterator != null)
            {
                while (valueIterator.hasNext())
                {
                    ByteBuffer value = valueIterator.next();
                    addTerm(indexTerm(value.duplicate()), key, sstableRowId, indexContext.getValidator());
                }
            }
        }
        else
        {
            ByteBuffer value = indexContext.getValueOf(key.partitionKey(), row, nowInSec);
            if (value != null)
            {
                if (checkCount)
                {
                    checkCount = V10OnDiskFormat.hasExactOrder(indexContext.getValidator(), value);
                    indexedCells++;
                }
                addTerm(indexTerm(value.duplicate()), key, sstableRowId, indexContext.getValidator());
            }
        }
    }

    private ByteBuffer indexTerm(ByteBuffer value)
    {
        // as Apache Cassandra does: map entries, frozen values and varints as written
        return apacheTermType != null ? apacheTermType.asIndexBytes(value) : indexContext.asIndexTerm(value, perIndexComponents.version());
    }

    @Override
    public void onSSTableWriterSwitched(Stopwatch stopwatch) throws IOException
    {
        if (maybeAbort() || needsRowRebuild)
            return;

        logger.debug("Flushing index {} with {}buffered data on sstable writer switched...", indexContext.getIndexName(), currentBuilder == null ? "no " : "");
        if (currentBuilder != null)
            flushSegment();
        // no row follows, but the sstable is only completed at the end of the compaction
        closeSources();
    }

    @Override
    public void complete(Stopwatch stopwatch) throws IOException
    {
        if (maybeAbort() || needsRowRebuild)
            return;

        // newSegmentBuilder only runs for a row with a value, so an sstable without any is checked here.
        checkVersionSupport();

        long start = stopwatch.elapsed(TimeUnit.MILLISECONDS);
        long elapsed;

        logger.debug("Completing index flush with {}buffered data...", currentBuilder == null ? "no " : "");

        try
        {
            // parts are present but there is something still in memory, let's flush that inline
            if (currentBuilder != null)
            {
                flushSegment();
                if (aborted || needsRowRebuild)
                    return;
                elapsed = stopwatch.elapsed(TimeUnit.MILLISECONDS);
                logger.debug("Completed flush of final segment for SSTable {}. Duration: {} ms. Total elapsed: {} ms",
                             perIndexComponents.descriptor(),
                             elapsed - start,
                             elapsed);
            }

            writeSegmentsMetadata();

            // No completion marker once the index is dropped: an index of the same name created since may have
            // deleted some of these files (see StorageAttachedIndex#onAddedToExistingTable). Checked again after the
            // marker is written, which deletes it with the other files if the index was dropped in between.
            if (maybeAbort())
                return;
            perIndexComponents.markComplete();
            maybeAbort();
        }
        finally
        {
            if (v10Outputs != null)
            {
                v10Outputs.close();
                v10Outputs = null;
            }
            closeSources();
            if (!needsRowRebuild)
            {
                indexContext.getIndexMetrics().ifPresent(m -> {
                    m.segmentsPerCompaction.update(segments.size());
                    segments.clear();
                    m.compactionCount.inc();
                });
            }
        }
    }

    @Override
    public void abort(Throwable cause)
    {
        if (aborted)
            return;

        aborted = true;
        needsRowRebuild = false;

        // Without a cause, this is a normal abort of the SSTable write (e.g. an interrupted compaction), not an error.
        if (cause == null)
            logger.debug("Aborting SSTable index flush for {}...", perIndexComponents.descriptor());
        else
            logger.warn("Aborting SSTable index flush for {}...", perIndexComponents.descriptor(), cause);

        // It's possible for the current builder to be unassigned after we flush a final segment.
        if (currentBuilder != null)
        {
            // If an exception is thrown out of any writer operation prior to successful segment
            // flush, we will end up here, and we need to free up builder memory tracked by the limiter:
            long allocated = currentBuilder.totalBytesAllocated();
            long globalBytesUsed = currentBuilder.release(indexContext);
            logger.debug("Aborting index writer for SSTable {} released {}. Global segment memory usage now at {}",
                         perIndexComponents.descriptor(), FBUtilities.prettyPrintMemory(allocated), FBUtilities.prettyPrintMemory(globalBytesUsed));
        }

        abortV10Outputs();
        closeSources();

        if (CassandraRelevantProperties.DELETE_CORRUPT_SAI_COMPONENTS.getBoolean())
            perIndexComponents.forceDeleteAllComponents();
        else
            logger.debug("Skipping delete of index components after failure on index build of {}.{}", perIndexComponents.indexDescriptor(), indexContext);
    }

    /**
     * abort current write if index is dropped
     *
     * @return true if current write is aborted.
     */
    private boolean maybeAbort()
    {
        if (aborted)
            return true;

        boolean dropped = isIndexDropped.getAsBoolean();
        boolean unloaded = isIndexUnloaded.getAsBoolean();
        if (!dropped && !unloaded)
            return false;

        String message = String.format("index %s is %s", indexContext.getIndexName(), dropped ? "dropped" : "unloaded");
        RuntimeException runtimeException = new RuntimeException(message);

        // abort index build for remove on disk index file
        abort(runtimeException);

        // if index is dropped, we can continue compaction task or index build without current index
        if (dropped)
            return true;

        // if index is unloaded after unassigning tenant, fail the compaction task or index build to avoid incomplete index files
        throw runtimeException;
    }

    private void addTerm(ByteBuffer term, PrimaryKey key, long sstableRowId, AbstractType<?> type) throws IOException
    {
        // The size of literal values is checked term by term once they're analyzed (see SegmentBuilder#analyzeAndAdd),
        // as the memtable index does: a value may be larger than the max term size, but not its terms.
        if (!TypeUtil.isLiteral(type) && !indexContext.validateMaxTermSize(key.partitionKey(), term, perIndexComponents.version()))
        {
            missingPresence = true;
            return;
        }

        // a segment starts at the first place on the earth, as its row ids are counted from there
        if (term.remaining() == 0 && TypeUtil.isGeo(type))
            return;

        if (currentBuilder == null)
        {
            currentBuilder = newSegmentBuilder(sstableRowId);
        }
        else if (shouldFlush(sstableRowId))
        {
            flushSegment();
            if (aborted || needsRowRebuild)
                return;
            currentBuilder = newSegmentBuilder(sstableRowId);
        }

        if (term.remaining() == 0 && TypeUtil.skipsEmptyValue(indexContext.getValidator()))
        {
            currentBuilder.recordPresence(key, sstableRowId);
            return;
        }

        long allocated = -1;
        if (sources != null)
        {
            if (currentBuilder.literalPrefixBytes > 0)
            {
                long maxTermSize = indexContext.maxTermSize();
                long maxNormalizedBytes = indexContext.isAnalyzed()
                                          ? indexContext.getAnalyzerFactory().maxTermSize(term.remaining())
                                          : term.remaining();
                boolean fitsPrefix = maxNormalizedBytes >= 0 && maxNormalizedBytes <= currentBuilder.literalPrefixBytes;
                boolean canCopy = fitsPrefix
                                  ? maxNormalizedBytes <= maxTermSize
                                  : currentBuilder.literalPrefixBytes <= maxTermSize;
                if (canCopy)
                    allocated = copyTerms(key, sstableRowId, !fitsPrefix);
            }
            else if (indexContext.isAnalyzed()
                     || indexContext.validateMaxTermSize(key.partitionKey(), term, perIndexComponents.version()))
            {
                allocated = copyTerms(key, sstableRowId, false);
            }
        }
        if (needsRowRebuild)
            return;
        if (allocated < 0)
            allocated = currentBuilder.analyzeAndAdd(term, type, key, sstableRowId, indexMetrics);
        currentBuilder.countRow(sstableRowId);
        limiter.increment(allocated);
    }

    private long copyTerms(PrimaryKey key, long sstableRowId, boolean requireTruncatedSource)
    {
        try
        {
            return ((SegmentBuilder.MergedStringSegmentBuilder) currentBuilder).copy(key, sstableRowId, requireTruncatedSource, indexMetrics);
        }
        catch (CompactionInterruptedException | AbortedOperationException e)
        {
            throw e;
        }
        catch (Exception | FSReadError e)
        {
            abandonMergeForRowRebuild(sources != null ? sources.lastReadSSTable() : null, e);
            return -1;
        }
    }

    private void abandonMergeForRowRebuild(@Nullable Descriptor failed, Throwable cause)
    {
        if (failed != null)
        {
            indexContext.onMergeFailure(failed);
            logger.warn(indexContext.logMessage("Failed to copy terms from damaged segment of SSTable {} while compacting {}, so the index will be rebuilt from the rows"),
                        failed, perIndexComponents.descriptor(), cause);
        }
        else
        {
            if (sources != null)
                indexContext.onMergeFailure(sources.sstables());
            logger.warn(indexContext.logMessage("Failed to copy terms from input SSTables {} while compacting {}, so the index will be rebuilt from the rows"),
                        sources != null ? sources.sstables() : Collections.emptyList(), perIndexComponents.descriptor(), cause);
        }

        if (currentBuilder != null)
        {
            currentBuilder.release(indexContext);
            currentBuilder = null;
        }
        abortV10Outputs();
        perIndexComponents.forceDeleteAllComponents();
        closeSources();
        segments.clear();
        needsRowRebuild = true;
    }

    private void checkMerge()
    {
        if (isIndexDropped.getAsBoolean() || isIndexUnloaded.getAsBoolean())
            throw new AbortedOperationException();
        sources.throwIfStopRequested();
    }

    private void closeSources()
    {
        FileUtils.closeQuietly(sources);
        sources = null;
    }

    private boolean shouldFlush(long sstableRowId)
    {
        // If we've hit the minimum flush size and we've breached the global limit, flush a new segment:
        boolean reachMemoryLimit = limiter.usageExceedsLimit() && currentBuilder.hasReachedMinimumFlushSize();

        if (currentBuilder.requiresFlush() || reachMemoryLimit)
        {
            logger.debug("Global limit of {} and minimum flush size of {} exceeded. " +
                         "Current builder usage is {} for {} rows. Global Usage is {}. Flushing...",
                         FBUtilities.prettyPrintMemory(limiter.limitBytes()),
                         FBUtilities.prettyPrintMemory(currentBuilder.getMinimumFlushBytes()),
                         FBUtilities.prettyPrintMemory(currentBuilder.totalBytesAllocated()),
                         currentBuilder.getRowCount(),
                         FBUtilities.prettyPrintMemory(limiter.currentBytesUsed()));
        }

        return reachMemoryLimit || currentBuilder.exceedsSegmentLimit(sstableRowId) || currentBuilder.requiresFlush();
    }

    private void flushSegment() throws IOException
    {
        currentBuilder.awaitAsyncAdditions();
        if (currentBuilder.supportsAsyncAdd()
            && currentBuilder.totalBytesAllocatedConcurrent.sum() > 1.1 * currentBuilder.totalBytesAllocated())
        {
            logger.warn("Concurrent memory usage is higher than estimated: {} vs {}",
                        currentBuilder.totalBytesAllocatedConcurrent.sum(), currentBuilder.totalBytesAllocated());
        }

        // throw exceptions that occurred during async addInternal()
        var ae = currentBuilder.getAsyncThrowable();
        if (ae != null)
            Throwables.throwAsUncheckedException(ae);

        long start = nanoTime();
        try
        {
            long bytesAllocated = currentBuilder.totalBytesAllocated();
            // only known once the queued additions are done, as a vector that can't be indexed is skipped
            SegmentMetadata segmentMetadata = currentBuilder.isEmpty() ? null : currentBuilder.flush();
            long flushMillis = Math.max(1, TimeUnit.NANOSECONDS.toMillis(nanoTime() - start));

            if (segmentMetadata == null && currentBuilder.presentRows != null && !currentBuilder.presentRows.isEmpty())
                missingPresence = true;
            if (segmentMetadata != null)
            {
                segments.add(segmentMetadata);

                double rowCount = segmentMetadata.numRows;
                double segmentBytes = segmentMetadata.componentMetadatas.indexSize();

                indexContext.getIndexMetrics().ifPresent(m -> {
                    m.compactionSegmentCellsPerSecond.update((long)(rowCount / flushMillis * 1000.0));
                    m.compactionSegmentBytesPerSecond.update((long)(segmentBytes / flushMillis * 1000.0));
                });

                logger.debug("Flushed segment with {} cells for a total of {} in {} ms for index {} with starting row id {} for sstable {}",
                             (long) rowCount, FBUtilities.prettyPrintMemory((long) segmentBytes), flushMillis, indexContext.getIndexName(),
                             segmentMetadata.minSSTableRowId, perIndexComponents.descriptor());
            }

            // Builder memory is released against the limiter at the conclusion of a successful
            // flush. Note that any failure that occurs before this (even in term addition) will
            // actuate this column writer's abort logic from the parent SSTable-level writer, and
            // that abort logic will release the current builder's memory against the limiter.
            long globalBytesUsed = currentBuilder.release(indexContext);
            currentBuilder = null;
            logger.debug("Flushing index segment for SSTable {} released {}. Global segment memory usage now at {}",
                         perIndexComponents.descriptor(), FBUtilities.prettyPrintMemory(bytesAllocated), FBUtilities.prettyPrintMemory(globalBytesUsed));

        }
        catch (AbortedOperationException e)
        {
            // only a merge of an index that is dropped or unloaded throws this
            if (!maybeAbort())
                throw e;
        }
        catch (CompactionInterruptedException e)
        {
            throw e;
        }
        catch (V10TermsMerge.InputReadException e)
        {
            abandonMergeForRowRebuild(e.sstable(), e.getCause());
        }
        catch (Throwable t)
        {
            logger.error("Failed to build index for SSTable {}", perIndexComponents.descriptor(), t);
            abortV10Outputs();
            perIndexComponents.forceDeleteAllComponents();

            indexContext.getIndexMetrics().ifPresent(m -> m.segmentFlushErrors.inc());

            throw t;
        }
    }

    private void writeSegmentsMetadata() throws IOException
    {
        if (segments.isEmpty())
        {
            abortV10Outputs();
            return;
        }

        // A segment with no terms has no metadata to hold the presence map.
        if (missingPresence && perIndexComponents.version() == Version.JA && !indexContext.isVector())
            V10PresentRows.discard(segments.get(0).componentMetadatas);

        if (perIndexComponents.version() == Version.JA
            && !indexContext.isVector()
            && indexContext.getDefinition().isRegular()
            && !indexContext.isNonFrozenCollection())
        {
            for (SegmentMetadata segment : segments)
            {
                SegmentMetadata.ComponentMetadata termsMeta = segment.componentMetadatas.getOptional(IndexComponentType.TERMS_DATA);
                if (termsMeta != null)
                    termsMeta.attributes.put(V10OnDiskFormat.NO_SHADOWED_ROWS, "1");
            }
        }

        // A scalar cell supplies at most one term. Empty, oversized, or prefix-truncated values cannot use exact counts.
        if (checkCount)
        {
            long terms = 0;
            boolean anyTruncated = false;
            for (SegmentMetadata segment : segments)
            {
                terms += segment.totalTermCount;
                if (V10SegmentMeta.hasTruncatedTerms(segment.componentMetadatas.getOptional(IndexComponentType.TERMS_DATA)))
                    anyTruncated = true;
            }
            if (!anyTruncated && terms == indexedCells)
            {
                for (SegmentMetadata segment : segments)
                    segment.componentMetadatas.get(IndexComponentType.TERMS_DATA).attributes.put(V10OnDiskFormat.EXACT_COUNT, "1");
            }
        }

        try
        {
            if (v10Outputs != null)
                v10Outputs.finish();

            try (MetadataWriter writer = new MetadataWriter(perIndexComponents))
            {
                if (perIndexComponents.version().isApache())
                    ApacheSegmentMetadata.write(writer, segments, indexContext.comparator());
                else
                    SegmentMetadata.write(writer, segments);
                if (v10Outputs != null)
                    v10Outputs.writeMetadata(writer);
            }
        }
        catch (IOException e)
        {
            abort(e);
            throw e;
        }
    }

    private V10IndexOutputs getOrCreateV10Outputs() throws IOException
    {
        if (v10Outputs == null)
            v10Outputs = new V10IndexOutputs(perIndexComponents);
        return v10Outputs;
    }

    private void abortV10Outputs()
    {
        if (v10Outputs != null)
        {
            v10Outputs.abort();
            v10Outputs = null;
        }
    }

    /**
     * The version of the components written must support vector and geo indexes. The per-index components are written at the
     * version of the sstable's per-sstable components. Checked before anything is built.
     */
    private void checkVersionSupport()
    {
        // Apache Cassandra's format has its own writer for vectors, and none for points
        if (indexContext.isVector() && apacheTermType != null)
            return;
        if (!perIndexComponents.version().canWrite(indexContext))
            throw new UnsupportedOperationException(StorageAttachedIndex.unsupportedByComponentsVersionError(perIndexComponents.version(), indexContext.getValidator()));
    }

    private SegmentBuilder newSegmentBuilder(long rowIdOffset) throws IOException
    {
        SegmentBuilder builder;
        checkVersionSupport();

        if (indexContext.isVector() && apacheTermType != null)
        {
            // Apache Cassandra's graphs are built on heap
            builder = new SegmentBuilder.VectorOnHeapSegmentBuilder(perIndexComponents, rowIdOffset, keyCount, limiter);
        }
        else if (indexContext.isVector())
        {
            // if we have a PQ instance available, we can use it to build a CompactionGraph;
            // otherwise, build on heap (which will create PQ for next time, if we have enough vectors)
            var pqi = CassandraOnHeapGraph.getPqIfPresent(indexContext, indexContext.getIndexWriterConfig()::canRefinePq);
            // If no PQ instance available in indexes of completed sstables, check if we just wrote one in the previous segment
            if (pqi == null && !segments.isEmpty())
                pqi = maybeReadPqFromLastSegment();

            if (pqi != null && V3OnDiskFormat.ENABLE_LTM_CONSTRUCTION)
            {
                var allRowsHaveVectors = allRowsHaveVectorsInWrittenSegments(indexContext);
                builder = new SegmentBuilder.VectorOffHeapSegmentBuilder(perIndexComponents, rowIdOffset, keyCount, pqi.pq, pqi.unitVectors, allRowsHaveVectors, limiter);
            }
            else
            {
                // building on heap is the only way to get a PQ from nothing (CompactionGraph only knows how to fine-tune an existing one)
                builder = new SegmentBuilder.VectorOnHeapSegmentBuilder(perIndexComponents, rowIdOffset, keyCount, limiter);
            }
        }
        else if (sources != null)
        {
            builder = new SegmentBuilder.MergedStringSegmentBuilder(perIndexComponents, rowIdOffset, limiter, this::getOrCreateV10Outputs,
                                                                    sources, this::checkMerge);
        }
        else if (indexContext.isLiteral())
        {
            builder = new SegmentBuilder.RAMStringSegmentBuilder(perIndexComponents, rowIdOffset, limiter, isFlush,
                                                                 perIndexComponents.version().onOrAfter(Version.JA) ? this::getOrCreateV10Outputs : null);
        }
        else if (apacheTermType != null)
        {
            builder = new SegmentBuilder.ApacheNumericSegmentBuilder(perIndexComponents, rowIdOffset, limiter);
        }
        else if (perIndexComponents.version().onOrAfter(Version.JA))
        {
            builder = new V10NumericSegmentBuilder(perIndexComponents, rowIdOffset, limiter, indexContext.getIndexWriterConfig(), isFlush, this::getOrCreateV10Outputs);
        }
        else
        {
            builder = new SegmentBuilder.KDTreeSegmentBuilder(perIndexComponents, rowIdOffset, limiter, indexContext.getIndexWriterConfig());
        }

        long globalBytesUsed = limiter.increment(builder.totalBytesAllocated());
        logger.debug("Created new segment builder while flushing SSTable {}. Global segment memory usage now at {} with {} active segment builders",
                     perIndexComponents.descriptor(),
                     FBUtilities.prettyPrintMemory(globalBytesUsed),
                     SegmentBuilder.ACTIVE_BUILDER_COUNT.get() - 1);

        return builder;
    }

    private static boolean allRowsHaveVectorsInWrittenSegments(IndexContext indexContext)
    {
        for (SSTableIndex index : indexContext.getView().getIndexes())
        {
            // V2 postings don't tell missing rows from shared vectors, so we err on the side of being optimistic.
            // See comments in CompactionGraph
            if (!V5OnDiskFormat.writeV5VectorPostings(index.getVersion()))
                continue;
            for (Segment segment : index.getSegments())
            {
                var searcher = (V5VectorIndexSearcher) segment.getIndexSearcher();
                var structure = searcher.getPostingsStructure();
                if (structure == V5VectorPostingsWriter.Structure.ZERO_OR_ONE_TO_MANY)
                    return false;
            }
        }
        return true;
    }

    private CassandraOnHeapGraph.PqInfo maybeReadPqFromLastSegment() throws IOException
    {
        var pqComponent = perIndexComponents.get(IndexComponentType.PQ);
        assert pqComponent != null; // we always have a PQ component even if it's not actually PQ compression

        var fhBuilder = StorageProvider.instance.indexBuildTimeFileHandleBuilderFor(pqComponent);
        try (var fh = fhBuilder.complete();
             var reader = fh.createReader())
        {
            var sm = segments.get(segments.size() - 1);
            long offset = sm.componentMetadatas.get(IndexComponentType.PQ).offset;
            // close parallel to code in CassandraDiskANN constructor, but different enough
            // (we only want the PQ codebook) that it's difficult to extract into a common method
            reader.seek(offset);
            boolean unitVectors;
            if (reader.readInt() == CassandraDiskAnn.PQ_MAGIC)
            {
                reader.readInt(); // skip over version
                unitVectors = reader.readBoolean();
            }
            else
            {
                unitVectors = true;
                reader.seek(offset);
            }
            var compressionType = CompressionType.values()[reader.readByte()];
            if (compressionType == CompressionType.PRODUCT_QUANTIZATION)
            {
                var pq = ProductQuantization.load(reader);
                return new CassandraOnHeapGraph.PqInfo(pq, unitVectors, sm.numRows);
            }
        }
        return null;
    }
}
