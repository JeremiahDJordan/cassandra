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
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.quantization.VectorCompressor;
import org.agrona.collections.IntArrayList;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.index.sai.analyzer.ByteLimitedMaterializer;
import org.apache.cassandra.index.sai.analyzer.NoOpAnalyzer;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.RAMStringIndexer;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.apache.ApacheNumericIndexWriter;
import org.apache.cassandra.index.sai.disk.apache.ApacheTermType;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.kdtree.BKDTreeRamBuffer;
import org.apache.cassandra.index.sai.disk.v1.kdtree.MutableOneDimPointValues;
import org.apache.cassandra.index.sai.disk.v1.kdtree.NumericIndexWriter;
import org.apache.cassandra.index.sai.disk.v1.trie.InvertedIndexWriter;
import org.apache.cassandra.index.sai.disk.v10.V10IndexOutputs;
import org.apache.cassandra.index.sai.disk.v10.V10LiteralIndexWriter;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v10.V10PresentRows;
import org.apache.cassandra.index.sai.disk.v10.V10SegmentSources;
import org.apache.cassandra.index.sai.disk.v10.V10TermsMerge;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph;
import org.apache.cassandra.index.sai.disk.vector.CompactionGraph;
import org.apache.cassandra.index.sai.geo.GeoBoxes;
import org.apache.cassandra.index.sai.metrics.IndexMetrics;
import org.apache.cassandra.index.sai.utils.NamedMemoryLimiter;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.metrics.QuickSlidingWindowReservoir;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.apache.lucene.util.BytesRef;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;
import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_TEST_LAST_VALID_SEGMENTS;
import static org.apache.cassandra.utils.FBUtilities.busyWaitWhile;

/**
 * Creates an on-heap index data structure to be flushed to an SSTable index.
 * <p>
 * Not threadsafe, but does potentially make concurrent calls to addInternal by
 * delegating them to an asynchronous executor.  This will be done when supportsAsyncAdd is true.
 * Callers should check getAsyncThrowable when they are done adding rows to see if there was an error.
 */
@NotThreadSafe
public abstract class SegmentBuilder
{
    private static final Logger logger = LoggerFactory.getLogger(SegmentBuilder.class);

    /** for parallelism within a single compaction */
    public static final ExecutorService compactionExecutor = executorFactory().configurePooled("SegmentBuilder", Runtime.getRuntime().availableProcessors())
                                                                                .withQueueLimit(10 * Runtime.getRuntime().availableProcessors())
                                                                                .withKeepAlive(1, TimeUnit.MINUTES)
                                                                                .withThreadPriority(Thread.MIN_PRIORITY)
                                                                                .build();

    // Served as safe net in case memory limit is not triggered or when merger merges small segments..
    public static final long LAST_VALID_SEGMENT_ROW_ID = ((long)Integer.MAX_VALUE / 2) - 1L;
    private static long testLastValidSegmentRowId = SAI_TEST_LAST_VALID_SEGMENTS.getLong();

    /** The number of column indexes being built globally. (Starts at one to avoid divide by zero.) */
    public static final AtomicLong ACTIVE_BUILDER_COUNT = new AtomicLong(1);

    /** Minimum flush size, dynamically updated as segment builds are started and completed/aborted. */
    private static volatile long minimumFlushBytes;

    protected final IndexComponents.ForWrite components;

    final AbstractType<?> termComparator;
    // orders the terms for the segment's bounds: Apache Cassandra doesn't reverse inet, varint, decimal and bigint
    private final AbstractType<?> boundsComparator;
    final AbstractAnalyzer analyzer;
    final Map<ByteBuffer, IntArrayList> positions;

    // track memory usage for this segment so we can flush when it gets too big
    private final NamedMemoryLimiter limiter;
    long totalBytesAllocated;
    // when we're adding terms asynchronously, totalBytesAllocated will be an approximation and this tracks the exact size
    final LongAdder totalBytesAllocatedConcurrent = new LongAdder();

    private final long lastValidSegmentRowID;

    private boolean flushed = false;
    private boolean active = true;

    // segment metadata
    private long minSSTableRowId = -1;
    private long maxSSTableRowId = -1;
    long segmentRowIdOffset = 0;
    protected final BitSet presentRows;
    protected final int literalPrefixBytes;
    @Nullable
    protected BitSet truncatedRows;
    int rowCount = 0;
    private long lastCountedRowId = -1;
    long totalTermCount = 0;
    int maxSegmentRowId = -1;
    // in token order
    private PrimaryKey minKey;
    private PrimaryKey maxKey;
    // in termComparator order
    protected ByteBuffer minTerm;
    protected ByteBuffer maxTerm;

    protected final AtomicInteger updatesInFlight = new AtomicInteger(0);
    protected final QuickSlidingWindowReservoir termSizeReservoir = new QuickSlidingWindowReservoir(100);
    protected AtomicReference<Throwable> asyncThrowable = new AtomicReference<>();


    public boolean requiresFlush()
    {
        return false;
    }

    public static class KDTreeSegmentBuilder extends SegmentBuilder
    {
        protected final byte[] buffer;
        private final BKDTreeRamBuffer kdTreeRamBuffer;
        private final IndexWriterConfig indexWriterConfig;

        KDTreeSegmentBuilder(IndexComponents.ForWrite components, long rowIdOffset, NamedMemoryLimiter limiter, IndexWriterConfig indexWriterConfig)
        {
            super(components, rowIdOffset, limiter);

            int typeSize = TypeUtil.fixedSizeOf(termComparator);
            this.kdTreeRamBuffer = new BKDTreeRamBuffer(1, typeSize);
            this.buffer = new byte[typeSize];
            this.indexWriterConfig = indexWriterConfig;
            totalBytesAllocated = kdTreeRamBuffer.ramBytesUsed();
            totalBytesAllocatedConcurrent.add(totalBytesAllocated);}

        public boolean isEmpty()
        {
            return kdTreeRamBuffer.numRows() == 0;
        }

        @Override
        protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
        {
            assert terms.size() == 1;
            TypeUtil.toComparableBytes(terms.get(0), termComparator, buffer);
            return kdTreeRamBuffer.addPackedValue(segmentRowId, new BytesRef(buffer));
        }

        @Override
        protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
        {
            try (NumericIndexWriter writer = new NumericIndexWriter(components,
                                                                    TypeUtil.fixedSizeOf(termComparator),
                                                                    maxSegmentRowId,
                                                                    kdTreeRamBuffer.numPoints(),
                                                                    indexWriterConfig))
            {

                MutableOneDimPointValues values = kdTreeRamBuffer.asPointValues();
                var metadataMap = writer.writeAll(metadataBuilder.intercept(values));
                metadataBuilder.setComponentsMetadata(metadataMap);
            }
        }

        @Override
        public boolean requiresFlush()
        {
            return kdTreeRamBuffer.requiresFlush();
        }
    }

    public static class RAMStringSegmentBuilder extends SegmentBuilder
    {
        final RAMStringIndexer ramIndexer;
        final ByteComparable.Version byteComparableVersion;
        private final boolean isFlush;
        @Nullable
        final V10IndexOutputs.Provider v10OutputsProvider;

        RAMStringSegmentBuilder(IndexComponents.ForWrite components, long rowIdOffset, NamedMemoryLimiter limiter)
        {
            this(components, rowIdOffset, limiter, false, null);
        }

        RAMStringSegmentBuilder(IndexComponents.ForWrite components,
                                long rowIdOffset,
                                NamedMemoryLimiter limiter,
                                boolean isFlush,
                                @Nullable V10IndexOutputs.Provider v10OutputsProvider)
        {
            super(components, rowIdOffset, limiter);
            this.byteComparableVersion = components.byteComparableVersionFor(IndexComponentType.TERMS_DATA);
            this.isFlush = isFlush;
            this.v10OutputsProvider = v10OutputsProvider;
            ramIndexer = new RAMStringIndexer(writeFrequencies(), positions != null);
            totalBytesAllocated = ramIndexer.estimatedBytesUsed();
            totalBytesAllocatedConcurrent.add(totalBytesAllocated);
        }

        private boolean writeFrequencies()
        {
            if (components.version().onOrAfter(Version.JA))
                return V10OnDiskFormat.supportsBM25(components.context());
            return !(analyzer instanceof NoOpAnalyzer) && components.version().onOrAfter(Version.BM25_EARLIEST);
        }

        public boolean isEmpty()
        {
            return ramIndexer.isEmpty();
        }

        @Override
        protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
        {
            if (positions != null)
            {
                long allocated = 0;
                for (ByteBuffer term : terms)
                {
                    IntArrayList occurrences = positions.remove(term);
                    if (occurrences != null)
                        allocated += ramIndexer.addWithPositions(encode(term), segmentRowId, occurrences.toIntArray());
                }
                return allocated;
            }

            List<BytesRef> bytesRefs = new ArrayList<>(terms.size());
            for (ByteBuffer term : terms)
                bytesRefs.add(encode(term));
            return ramIndexer.addAll(bytesRefs, segmentRowId);
        }

        private BytesRef encode(ByteBuffer term)
        {
            ByteComparable encodedTerm = components.onDiskFormat().encodeForTrie(term, termComparator);
            return new BytesRef(ByteSourceInverse.readBytes(encodedTerm.asComparableBytes(byteComparableVersion)));
        }

        @Override
        protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
        {
            if (components.version().onOrAfter(Version.JA))
            {
                IndexContext ctx = components.context();
                CompressionParams compression = ctx.getIndexWriterConfig().compressionFor(ctx.getKeyspace(), isFlush);
                boolean writeBM25 = V10OnDiskFormat.supportsBM25(ctx);
                V10IndexOutputs outputs = v10OutputsProvider.get();
                try (V10LiteralIndexWriter writer = new V10LiteralIndexWriter(outputs, writeBM25, compression, ramIndexer.termCount()))
                {
                    writer.setPresentRows(presentRows);
                    writer.setTruncatedRows(truncatedRows, literalPrefixBytes);
                    SegmentMetadata.ComponentMetadataMap metadataMap = writer.writeAll(ramIndexer, metadataBuilder,
                                                                                       writeBM25 ? ramIndexer.getDocLengths() : null);
                    metadataBuilder.setComponentsMetadata(metadataMap);
                }
                return;
            }

            try (InvertedIndexWriter writer = new InvertedIndexWriter(components, writeFrequencies()))
            {
                TermsIterator termsWithPostings = ramIndexer.getTermsWithPostings(minTerm, maxTerm, byteComparableVersion);
                var docLengths = ramIndexer.getDocLengths();
                var metadataMap = writer.writeAll(metadataBuilder.intercept(termsWithPostings), docLengths);
                metadataBuilder.setComponentsMetadata(metadataMap);
            }
        }

        @Override
        public boolean requiresFlush()
        {
            return ramIndexer.requiresFlush();
        }
    }

    /**
     * Also takes rows whose terms are copied from the segments that a compaction reads.
     */
    public static class MergedStringSegmentBuilder extends RAMStringSegmentBuilder
    {
        private final V10SegmentSources sources;
        private final Runnable checkpoint;
        private final boolean writeBM25;
        @Nullable
        private IndexMetrics copyIndexMetrics;

        /**
         * @param checkpoint throws to end the merge
         */
        MergedStringSegmentBuilder(IndexComponents.ForWrite components,
                                   long rowIdOffset,
                                   NamedMemoryLimiter limiter,
                                   V10IndexOutputs.Provider v10OutputsProvider,
                                   V10SegmentSources sources,
                                   Runnable checkpoint)
        {
            super(components, rowIdOffset, limiter, false, v10OutputsProvider);
            this.sources = sources;
            this.checkpoint = checkpoint;
            this.writeBM25 = V10OnDiskFormat.supportsBM25(components.context());
        }

        @Override
        public boolean isEmpty()
        {
            return totalTermCount == 0;
        }

        /**
         * Adds a row whose terms are copied from a segment, if there is one that they can be copied from.
         *
         * @return the bytes allocated, or -1 if the row has to be analyzed
         */
        long copy(PrimaryKey key, long sstableRowId, boolean requireTruncatedSource, @Nullable IndexMetrics indexMetrics) throws IOException
        {
            V10SegmentSources.SourceSegment source = sources.find(key);
            if (source == null || source.isAfterGap())
                return -1;
            if (requireTruncatedSource && source.truncatedPrefixBytes() != literalPrefixBytes)
                return -1;
            // a value that gave no terms may have had one over a size limit that has been raised since
            int terms = writeBM25 ? source.docLength(checkpoint) : source.hasAllValues() ? 1 : 0;
            if (terms == 0)
                return -1;

            recordPresence(key, sstableRowId);
            int segmentRowId = Math.toIntExact(sstableRowId - segmentRowIdOffset);
            maxSegmentRowId = Math.max(maxSegmentRowId, segmentRowId);
            long allocated = source.copyTo(segmentRowId);
            if (writeBM25)
            {
                long before = ramIndexer.estimatedBytesUsed();
                ramIndexer.getDocLengths().put(segmentRowId, terms);
                allocated += ramIndexer.estimatedBytesUsed() - before;
            }
            totalTermCount += terms;
            totalBytesAllocated += allocated;
            if (indexMetrics != null)
            {
                copyIndexMetrics = indexMetrics;
                indexMetrics.compactionTermsProcessedCount.inc(terms);
            }
            return allocated;
        }

        @Override
        protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
        {
            IndexContext context = components.context();
            try (V10TermsMerge terms = new V10TermsMerge(context, sources.copiedSegments(), ramIndexer,
                                                         byteComparableVersion, writeBM25, checkpoint))
            {
                if (!terms.next())
                    throw new V10TermsMerge.InputReadException(sources.lastReadSSTable(),
                                                               new IllegalStateException("The segments don't have the terms of their rows"));
                write(terms, metadataBuilder, context.getIndexWriterConfig().compressionFor(context.getKeyspace(), false));
            }
            sources.clearCopied();
        }

        private void write(V10TermsMerge terms, SegmentMetadataBuilder metadataBuilder, @Nullable CompressionParams compression) throws IOException
        {
            ByteBuffer first = decode(terms.term());
            long prevTruncatedBytes = truncatedRows == null ? 0L : truncatedRows.size() / Byte.SIZE;
            try
            {
                truncatedRows = terms.mergeTruncatedRows(truncatedRows);
            }
            finally
            {
                long newTruncatedBytes = truncatedRows == null ? 0L : truncatedRows.size() / Byte.SIZE;
                recordAllocatedBytes(newTruncatedBytes - prevTruncatedBytes);
            }
            try (V10LiteralIndexWriter writer = new V10LiteralIndexWriter(v10OutputsProvider.get(), writeBM25, compression, terms.expectedTermCount()))
            {
                writer.setPresentRows(presentRows);
                writer.setTruncatedRows(truncatedRows, literalPrefixBytes);
                metadataBuilder.setComponentsMetadata(writer.writeAll(terms, metadataBuilder, writeBM25 ? ramIndexer.getDocLengths() : null));
                metadataBuilder.setTermRange(first, decode(writer.lastTerm()));
                if (writeBM25)
                {
                    long exactTerms = terms.totalTermCount();
                    long delta = exactTerms - totalTermCount;
                    totalTermCount = exactTerms;
                    metadataBuilder.setTotalTermCount(exactTerms);
                    if (copyIndexMetrics != null && delta != 0)
                        copyIndexMetrics.compactionTermsProcessedCount.inc(delta);
                }
            }
        }

        private ByteBuffer decode(byte[] term)
        {
            return components.onDiskFormat().decodeFromTrie(ByteComparable.preencoded(byteComparableVersion, term), termComparator);
        }
    }

    /**
     * Builds the balanced tree segments of a numeric index in Apache Cassandra's format, from its terms sorted as Apache
     * sorts them: its fixed-length byte-comparable values.
     */
    public static class ApacheNumericSegmentBuilder extends SegmentBuilder
    {
        final RAMStringIndexer ramIndexer = new RAMStringIndexer(false);
        private final ApacheTermType termType = ApacheTermType.of(termComparator);

        ApacheNumericSegmentBuilder(IndexComponents.ForWrite components, long rowIdOffset, NamedMemoryLimiter limiter)
        {
            super(components, rowIdOffset, limiter);
            totalBytesAllocated = ramIndexer.estimatedBytesUsed();
            totalBytesAllocatedConcurrent.add(totalBytesAllocated);
        }

        public boolean isEmpty()
        {
            return ramIndexer.isEmpty();
        }

        @Override
        protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
        {
            List<BytesRef> bytesRefs = new ArrayList<>(terms.size());
            for (ByteBuffer term : terms)
                bytesRefs.add(new BytesRef(termType.toComparableBytes(term)));
            return ramIndexer.addAll(bytesRefs, segmentRowId);
        }

        @Override
        protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
        {
            try (TermsIterator terms = ramIndexer.getTermsWithPostings(minTerm, maxTerm, ApacheTermType.VERSION))
            {
                metadataBuilder.setComponentsMetadata(ApacheNumericIndexWriter.writeCompleteSegment(components, termType.fixedSizeOf(), terms));
            }
        }

        @Override
        public boolean requiresFlush()
        {
            return ramIndexer.requiresFlush();
        }
    }

    public static class VectorOffHeapSegmentBuilder extends SegmentBuilder
    {
        private final CompactionGraph graphIndex;

        public VectorOffHeapSegmentBuilder(IndexComponents.ForWrite components,
                                           long rowIdOffset,
                                           long keyCount,
                                           VectorCompressor<?> compressor,
                                           boolean unitVectors,
                                           boolean allRowsHaveVectors,
                                           NamedMemoryLimiter limiter)
        {
            super(components, rowIdOffset, limiter);
            try
            {
                graphIndex = new CompactionGraph(components, compressor, unitVectors, keyCount, allRowsHaveVectors);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            totalBytesAllocated = graphIndex.ramBytesUsed();
            totalBytesAllocatedConcurrent.add(totalBytesAllocated);
        }

        @Override
        public boolean isEmpty()
        {
            return graphIndex.isEmpty();
        }

        @Override
        protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        protected long addInternalAsync(List<ByteBuffer> terms, int segmentRowId)
        {
            assert terms.size() == 1;

            // CompactionGraph splits adding a node into two parts:
            // (1) maybeAddVector, which must be done serially because it writes to disk incrementally
            // (2) addGraphNode, which may be done asynchronously
            CompactionGraph.InsertionResult result;
            try
            {
                result = graphIndex.maybeAddVector(terms.get(0), segmentRowId);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            if (result.vector == null)
                return result.bytesUsed;

            updatesInFlight.incrementAndGet();
            compactionExecutor.submit(() -> {
                try
                {
                    long bytesAdded = result.bytesUsed + graphIndex.addGraphNode(result);
                    totalBytesAllocatedConcurrent.add(bytesAdded);
                    termSizeReservoir.update(bytesAdded);
                }
                catch (Throwable th)
                {
                    asyncThrowable.compareAndExchange(null, th);
                }
                finally
                {
                    updatesInFlight.decrementAndGet();
                }
            });
            // bytes allocated will be approximated immediately as the average of recently added terms,
            // rather than waiting until the async update completes to get the exact value.  The latter could
            // result in a dangerously large discrepancy between the amount of memory actually consumed
            // and the amount the limiter knows about if the queue depth grows.
            busyWaitWhile(() -> termSizeReservoir.size() == 0 && asyncThrowable.get() == null);
            if (asyncThrowable.get() != null) {
                throw new RuntimeException("Error adding term asynchronously", asyncThrowable.get());
            }
            return (long) termSizeReservoir.getMean();
        }

        @Override
        protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
        {
            if (graphIndex.isEmpty())
                return;
            var componentsMetadata = graphIndex.flush();
            metadataBuilder.setComponentsMetadata(componentsMetadata);
        }

        @Override
        public boolean supportsAsyncAdd()
        {
            return true;
        }

        @Override
        public boolean requiresFlush()
        {
            return graphIndex.requiresFlush();
        }

        @Override
        long release(IndexContext indexContext)
        {
            try
            {
                graphIndex.close();
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            return super.release(indexContext);
        }
    }

    public static class VectorOnHeapSegmentBuilder extends SegmentBuilder
    {
        private final CassandraOnHeapGraph<Integer> graphIndex;

        public VectorOnHeapSegmentBuilder(IndexComponents.ForWrite components, long rowIdOffset, long keyCount, NamedMemoryLimiter limiter)
        {
            super(components, rowIdOffset, limiter);
            graphIndex = new CassandraOnHeapGraph<>(components.context(), false, null, components.version());
            totalBytesAllocated = graphIndex.ramBytesUsed();
            totalBytesAllocatedConcurrent.add(totalBytesAllocated);
        }

        @Override
        public boolean isEmpty()
        {
            return graphIndex.isEmpty();
        }

        @Override
        protected long addInternal(List<ByteBuffer> terms, int segmentRowId)
        {
            assert terms.size() == 1;
            return graphIndex.add(terms.get(0), segmentRowId);
        }

        @Override
        protected long addInternalAsync(List<ByteBuffer> terms, int segmentRowId)
        {
            updatesInFlight.incrementAndGet();
            compactionExecutor.submit(() -> {
                try
                {
                    long bytesAdded = addInternal(terms, segmentRowId);
                    totalBytesAllocatedConcurrent.add(bytesAdded);
                    termSizeReservoir.update(bytesAdded);
                }
                catch (Throwable th)
                {
                    asyncThrowable.compareAndExchange(null, th);
                }
                finally
                {
                    updatesInFlight.decrementAndGet();
                }
            });
            // bytes allocated will be approximated immediately as the average of recently added terms,
            // rather than waiting until the async update completes to get the exact value.  The latter could
            // result in a dangerously large discrepancy between the amount of memory actually consumed
            // and the amount the limiter knows about if the queue depth grows.
            busyWaitWhile(() -> termSizeReservoir.size() == 0 && asyncThrowable.get() == null);
            if (asyncThrowable.get() != null) {
                throw new RuntimeException("Error adding term asynchronously", asyncThrowable.get());
            }
            return (long) termSizeReservoir.getMean();
        }

        @Override
        protected void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException
        {
            var shouldFlush = graphIndex.preFlush(p -> p);
            // there are no deletes to worry about when building the index during compaction,
            // and SegmentBuilder::flush checks for the empty index case before calling flushInternal
            assert shouldFlush;
            var componentsMetadata = graphIndex.flush(components);
            metadataBuilder.setComponentsMetadata(componentsMetadata);
        }

        @Override
        public boolean supportsAsyncAdd()
        {
            return true;
        }
    }

    protected SegmentBuilder(IndexComponents.ForWrite components, long rowIdOffset, NamedMemoryLimiter limiter)
    {
        IndexContext context = Objects.requireNonNull(components.context(), "IndexContext must be set on segment builder");
        this.components = components;
        this.termComparator = context.getValidator();
        this.boundsComparator = components.version().isApache() && !ApacheTermType.of(termComparator).isReversed() ? termComparator.unwrap() : termComparator;
        this.analyzer = context.getAnalyzerFactory().create();
        this.positions = context.hasPositions() ? new HashMap<>() : null;
        this.limiter = limiter;
        this.segmentRowIdOffset = rowIdOffset;
        this.presentRows = V10PresentRows.builder(components);
        this.literalPrefixBytes = context.usesLiteralPrefix(components.version()) ? IndexContext.literalPrefixBytes() : 0;
        this.lastValidSegmentRowID = testLastValidSegmentRowId >= 0 ? testLastValidSegmentRowId : LAST_VALID_SEGMENT_ROW_ID;

        minimumFlushBytes = limiter.limitBytes() / ACTIVE_BUILDER_COUNT.getAndIncrement();
    }

    protected void initMemoryTracking(long initialBytes)
    {
        totalBytesAllocated = initialBytes;
        totalBytesAllocatedConcurrent.add(initialBytes);
    }

    public SegmentMetadata flush() throws IOException
    {
        assert !flushed;
        flushed = true;

        // a row whose analysis gives no token is counted too
        if (totalTermCount == 0)
        {
            logger.warn(components.logMessage("No rows to index during flush of SSTable {}."), components.descriptor());
            return null;
        }

        SegmentMetadataBuilder metadataBuilder = new SegmentMetadataBuilder(segmentRowIdOffset, components);
        metadataBuilder.setKeyRange(minKey, maxKey);
        metadataBuilder.setRowIdRange(minSSTableRowId, maxSSTableRowId);
        // a merge finds the range of the terms it copies
        if (minTerm != null)
            metadataBuilder.setTermRange(minTerm, maxTerm);
        // Apache Cassandra counts the terms added to the segment
        metadataBuilder.setNumRows(components.version().isApache() ? totalTermCount : getRowCount());
        metadataBuilder.setTotalTermCount(totalTermCount);

        flushInternal(metadataBuilder);
        return metadataBuilder.build();
    }

    public long analyzeAndAdd(ByteBuffer rawTerm,
                              AbstractType<?> type,
                              PrimaryKey key,
                              long sstableRowId,
                              @Nullable IndexMetrics indexMetrics)
    {
        recordPresence(key, sstableRowId);
        long totalSize = 0;
        if (TypeUtil.isLiteral(type))
        {
            // Like the memtable index (see TrieMemoryIndex#applyTransformer), index the analyzed terms within the max
            // term size, so that a value is indexed the same way in memtables and sstables.
            IndexContext context = components.context();
            if (positions != null)
                positions.clear();
            List<ByteBuffer> terms = new ArrayList<>(ByteLimitedMaterializer.materializeTokens(analyzer, rawTerm, context, key, positions, components.version()));
            boolean truncated = false;
            if (literalPrefixBytes > 0)
            {
                for (int i = 0; i < terms.size(); i++)
                {
                    ByteBuffer term = terms.get(i);
                    if (term.remaining() > literalPrefixBytes)
                    {
                        terms.set(i, IndexContext.truncateUtf8Prefix(term, literalPrefixBytes));
                        truncated = true;
                    }
                }
            }
            terms.removeIf(term -> !context.validateMaxTermSize(key.partitionKey(), term, components.version()));
            if (truncated && !terms.isEmpty())
            {
                if (truncatedRows == null)
                    truncatedRows = new BitSet();
                int prevBytes = truncatedRows.size() / Byte.SIZE;
                truncatedRows.set(Math.toIntExact(sstableRowId - segmentRowIdOffset));
                long added = truncatedRows.size() / Byte.SIZE - prevBytes;
                totalBytesAllocated += added;
                totalSize += added;
            }
            totalSize += add(terms, key, sstableRowId);
            totalTermCount += terms.size();
            if (indexMetrics != null)
                indexMetrics.compactionTermsProcessedCount.inc(terms.size());
        }
        else
        {
            List<ByteBuffer> terms = TypeUtil.isLineOrPolygon(type) ? GeoBoxes.split(rawTerm) : List.of(rawTerm);
            totalSize += add(terms, key, sstableRowId);
            totalTermCount += terms.size();
            if (indexMetrics != null)
                indexMetrics.compactionTermsProcessedCount.inc(terms.size());
        }
        return totalSize;
    }

    private long add(List<ByteBuffer> terms, PrimaryKey key, long sstableRowId)
    {
        if (terms.isEmpty())
            return 0;

        if (presentRows == null)
            updateBounds(key, sstableRowId);

        // Update term boundaries for all terms in this row
        for (ByteBuffer term : terms)
        {
            assert term != null : "term must not be null";
            minTerm = TypeUtil.min(term, minTerm, boundsComparator, components.version());
            maxTerm = TypeUtil.max(term, maxTerm, boundsComparator, components.version());
        }

        assert minTerm != null : "minTerm should not be null at this point";
        assert maxTerm != null : "maxTerm should not be null at this point";

        // segmentRowIdOffset should encode sstableRowId into Integer
        int segmentRowId = Math.toIntExact(sstableRowId - segmentRowIdOffset);

        if (segmentRowId == PostingList.END_OF_STREAM)
            throw new IllegalArgumentException("Illegal segment row id: END_OF_STREAM found");

        maxSegmentRowId = Math.max(maxSegmentRowId, segmentRowId);

        long bytesAllocated;
        if (supportsAsyncAdd())
        {
            // only vector indexing is done async and there can only be one term
            assert terms.size() == 1;
            bytesAllocated = addInternalAsync(terms, segmentRowId);
        }
        else
        {
            bytesAllocated = addInternal(terms, segmentRowId);
        }

        totalBytesAllocated += bytesAllocated;
        return bytesAllocated;
    }

    protected long addInternalAsync(List<ByteBuffer> terms, int segmentRowId)
    {
        throw new UnsupportedOperationException();
    }

    public boolean supportsAsyncAdd() {
        return false;
    }

    public Throwable getAsyncThrowable()
    {
        return asyncThrowable.get();
    }

    public void awaitAsyncAdditions()
    {
        // addTerm is only called by the compaction thread, serially, so we don't need to worry about new
        // terms being added while we're waiting -- updatesInFlight can only decrease
        busyWaitWhile(() -> updatesInFlight.get() > 0);
    }

    long totalBytesAllocated()
    {
        return totalBytesAllocated;
    }

    boolean hasReachedMinimumFlushSize()
    {
        return totalBytesAllocated >= minimumFlushBytes;
    }

    long getMinimumFlushBytes()
    {
        return minimumFlushBytes;
    }

    /**
     * This method does three things:
     *
     * 1.) It decrements active builder count and updates the global minimum flush size to reflect that.
     * 2.) It releases the builder's memory against its limiter.
     * 3.) It defensively marks the builder inactive to make sure nothing bad happens if we try to close it twice.
     *
     * @param indexContext
     *
     * @return the number of bytes currently used by the memory limiter
     */
    long release(IndexContext indexContext)
    {
        if (active)
        {
            minimumFlushBytes = limiter.limitBytes() / ACTIVE_BUILDER_COUNT.decrementAndGet();
            long used = limiter.decrement(totalBytesAllocated);
            active = false;
            return used;
        }

        logger.warn(indexContext.logMessage("Attempted to release storage attached index segment builder memory after builder marked inactive."));
        return limiter.currentBytesUsed();
    }

    public abstract boolean isEmpty();

    protected abstract long addInternal(List<ByteBuffer> terms, int segmentRowId);

    protected abstract void flushInternal(SegmentMetadataBuilder metadataBuilder) throws IOException;

    int getRowCount()
    {
        return rowCount;
    }

    void recordPresence(PrimaryKey key, long sstableRowId)
    {
        if (presentRows == null)
            return;
        int bytes = presentRows.size() / Byte.SIZE;
        presentRows.set(Math.toIntExact(sstableRowId - segmentRowIdOffset));
        recordAllocatedBytes(presentRows.size() / Byte.SIZE - bytes);
        updateBounds(key, sstableRowId);
    }

    protected void recordAllocatedBytes(long added)
    {
        if (added > 0L)
        {
            totalBytesAllocated += added;
            limiter.increment(added);
        }
    }

    private void updateBounds(PrimaryKey key, long sstableRowId)
    {
        Preconditions.checkState(!flushed, "Cannot add to flushed segment");
        Preconditions.checkArgument(sstableRowId >= maxSSTableRowId,
                                    "rowId must be greater than or equal to the last rowId added: %s < %s", sstableRowId, maxSSTableRowId);
        Preconditions.checkArgument(maxKey == null || key.compareTo(maxKey) >= 0,
                                    "Key must be greater than or equal to the last key added: %s < %s", key, maxKey);

        minSSTableRowId = minSSTableRowId < 0 ? sstableRowId : minSSTableRowId;
        maxSSTableRowId = sstableRowId;

        minKey = minKey == null ? key : minKey;
        maxKey = key;
    }

    /**
     * Counts a row that has a term in this segment. The other terms of the same row must follow without those of another.
     */
    void countRow(long sstableRowId)
    {
        if (sstableRowId == lastCountedRowId)
            return;

        lastCountedRowId = sstableRowId;
        rowCount++;
    }

    /**
     * @return true if next SSTable row ID exceeds max segment row ID
     */
    boolean exceedsSegmentLimit(long ssTableRowId)
    {
        if (totalTermCount == 0 && presentRows == null)
            return false;

        // To handle the case where there are many non-indexable rows. eg. rowId-1 and rowId-3B are indexable,
        // the rest are non-indexable. We should flush them as 2 separate segments, because rowId-3B is going
        // to cause error in on-disk index structure with 2B limitation.
        return ssTableRowId - segmentRowIdOffset > lastValidSegmentRowID;
    }

    @VisibleForTesting
    public static long updateLastValidSegmentRowId(long lastValidSegmentRowID)
    {
        long current = testLastValidSegmentRowId;
        testLastValidSegmentRowId = lastValidSegmentRowID;
        return current;
    }
}
