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

package org.apache.cassandra.index.sai.disk.vector;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Set;
import java.util.function.IntConsumer;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.disk.ByteBufferReader;
import io.github.jbellis.jvector.disk.RandomAccessReader;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.NodeQueue;
import io.github.jbellis.jvector.graph.NodesUnsorted;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.NVQ;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.graph.similarity.SearchScoreProvider;
import io.github.jbellis.jvector.quantization.CompressedVectors;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.util.ExplicitThreadLocal;
import io.github.jbellis.jvector.util.GrowableLongHeap;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.agrona.collections.IntArrayList;
import org.agrona.collections.IntHashSet;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SSTableContext;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.v1.PerIndexFiles;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v3.V3OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v5.V5VectorPostingsWriter.Structure;
import org.apache.cassandra.index.sai.disk.vector.CassandraOnHeapGraph.PQVersion;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.index.sai.utils.RowIdWithScore;
import org.apache.cassandra.index.sai.utils.SegmentRowIdOrdinalPairs;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.tracing.Tracing;
import org.apache.cassandra.utils.CloseableIterator;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_GRAPH_READ_AHEAD;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;


public class CassandraDiskAnn
{
    private static final Logger logger = LoggerFactory.getLogger(CassandraDiskAnn.class.getName());

    public static final int PQ_MAGIC = 0xB011A61C; // PQ_MAGIC, with a lot of liberties taken
    protected final PerIndexFiles indexFiles;
    private final ColumnQueryMetrics.VectorIndexMetrics columnQueryMetrics;
    protected final SegmentMetadata.ComponentMetadataMap componentMetadatas;

    private final SSTableId<?> source;
    private final FileHandle graphHandle;
    /** {@code null} if the file doesn't go through the chunk cache, or the vectors aren't beside the edges at a fixed distance. */
    @Nullable
    final VectorReads vectorReads;
    private final OnDiskOrdinalsMap ordinalsMap;
    private final Set<FeatureId> features;
    private final ImmutableGraphIndex graph;
    private final boolean usesNVQ;
    private final VectorSimilarityFunction similarityFunction;
    @Nullable
    private final CompressedVectors compressedVectors;
    @Nullable
    private final ProductQuantization pq;
    private final VectorCompression compression;
    final boolean pqUnitVectors;

    private final ExplicitThreadLocal<GraphSearcherAccessManager> searchers;

    // The values reported to columnQueryMetrics when the graph was loaded. close() subtracts exactly these, since
    // the live values can grow while the graph is open (e.g. the compressed vectors' ramBytesUsed() counts PQ
    // scoring tables once a search creates them).
    private final long metricsQuantizationBytes;
    private final long metricsOrdinalsMapBytes;
    private final long metricsVectorsLoaded;

    public CassandraDiskAnn(SSTableContext sstableContext, SegmentMetadata segmentMetadata, PerIndexFiles indexFiles, IndexContext context, OrdinalsMapFactory omFactory) throws IOException
    {
        this.source = sstableContext.sstable().getId();
        this.componentMetadatas = segmentMetadata.componentMetadatas;
        this.indexFiles = indexFiles;
        this.columnQueryMetrics = (ColumnQueryMetrics.VectorIndexMetrics) context.getColumnQueryMetrics();

        similarityFunction = context.getIndexWriterConfig().getSimilarityFunction();

        SegmentMetadata.ComponentMetadata termsMetadata = this.componentMetadatas.get(IndexComponentType.TERMS_DATA);
        graphHandle = indexFiles.termsData();
        var rawGraph = OnDiskGraphIndex.load(graphHandle::createReader, termsMetadata.offset, false);
        features = rawGraph.getFeatureSet();
        graph = rawGraph;
        usesNVQ = features.contains(FeatureId.NVQ_VECTORS);
        FeatureId vector = usesNVQ ? FeatureId.NVQ_VECTORS : FeatureId.INLINE_VECTORS;
        vectorReads = graphHandle.rebuffererFactory().chunkSize() > 0 && rawGraph.getIdUpperBound() > 1 &&
                      features.contains(vector) && !features.contains(FeatureId.PAGE_ALIGNMENT)
                      ? new VectorReads(graphHandle, rawGraph, vector) : null;

        // This is helpful for understanding what features are enabled for a given index. Features is an EnumSet
        // so the toString() method will print all the enabled features.
        logger.debug("Opened graph for {} for sstable row id offset {} with {} features", source, segmentMetadata.segmentRowIdOffset, features);

        long pqSegmentOffset = this.componentMetadatas.get(IndexComponentType.PQ).offset;
        try (var pqFile = indexFiles.pq();
             var reader = pqFile.createReader())
        {
            reader.seek(pqSegmentOffset);
            var version = PQVersion.V0;
            if (reader.readInt() == PQ_MAGIC)
            {
                version = PQVersion.values()[reader.readInt()];
                assert PQVersion.V1.compareTo(version) >= 0 : String.format("Old PQ version %s written with PQ_MAGIC!?", version);
                pqUnitVectors = reader.readBoolean();
            }
            else
            {
                // Our components without PQ_MAGIC hold unit vectors. Apache's have this layout too but compress
                // non-unit vectors, so their scores must use the index's similarity function.
                pqUnitVectors = !indexFiles.usedPerIndexComponents().version().isApache();
                reader.seek(pqSegmentOffset);
            }

            VectorCompression.CompressionType compressionType = VectorCompression.CompressionType.values()[reader.readByte()];
            if (features.contains(FeatureId.FUSED_PQ))
            {
                assert compressionType == VectorCompression.CompressionType.PRODUCT_QUANTIZATION;
                compressedVectors = null;
                // don't load full PQVectors, all we need is the metadata from the PQ at the start
                pq = ProductQuantization.load(reader);
                compression = new VectorCompression(VectorCompression.CompressionType.PRODUCT_QUANTIZATION,
                                                    graph.getDimension() * Float.BYTES,
                                                    pq.compressedVectorSize());
            }
            else
            {
                if (compressionType == VectorCompression.CompressionType.PRODUCT_QUANTIZATION)
                {
                    compressedVectors = PQVectors.load(reader, reader.getFilePointer());
                    pq = ((PQVectors) compressedVectors).getCompressor();
                    compression = new VectorCompression(compressionType,
                                                        compressedVectors.getOriginalSize(),
                                                        compressedVectors.getCompressedSize());
                }
                else
                {
                    compressedVectors = null;
                    pq = null;
                    compression = VectorCompression.NO_COMPRESSION;
                }
            }
        }

        SegmentMetadata.ComponentMetadata postingListsMetadata = this.componentMetadatas.get(IndexComponentType.POSTING_LISTS);
        ordinalsMap = omFactory.create(indexFiles.postingLists(), postingListsMetadata.offset, postingListsMetadata.length);
        if (ordinalsMap.getStructure() == Structure.ZERO_OR_ONE_TO_MANY)
            logger.warn("Index {} has structure ZERO_OR_ONE_TO_MANY, which requires on reading the on disk row id" +
                        " to ordinal mapping for each search. This will be slower.", source);

        searchers = ExplicitThreadLocal.withInitial(() -> {
            int width = SAI_VECTOR_GRAPH_READ_AHEAD.getInt();
            return new GraphSearcherAccessManager(width > 1 && vectorReads != null && compressedVectors != null
                                                  ? new DiskGraphSearcher(new GraphReadAhead(rawGraph, graphHandle.createReader(), vectorReads, width))
                                                  : new DiskGraphSearcher(rawGraph));
        });

        // Record metrics for this graph
        metricsQuantizationBytes = compressedVectors == null ? 0 : compressedVectors.ramBytesUsed();
        metricsOrdinalsMapBytes = ordinalsMap.cachedBytesUsed();
        metricsVectorsLoaded = graph.size(0);
        columnQueryMetrics.onGraphLoaded(metricsQuantizationBytes, metricsOrdinalsMapBytes, metricsVectorsLoaded);
    }

    public Structure getPostingsStructure()
    {
        return ordinalsMap.getStructure();
    }

    @FunctionalInterface
    public interface OrdinalsMapFactory {
        OnDiskOrdinalsMap create(FileHandle handle, long offset, long length);
    }

    public ProductQuantization getPQ()
    {
        assert compression.type == VectorCompression.CompressionType.PRODUCT_QUANTIZATION;
        assert pq != null;
        return pq;
    }

    public long ramBytesUsed()
    {
        return graph.ramBytesUsed() + compressedVectorBytes();
    }

    private long compressedVectorBytes()
    {
        // compressedVectors counts the pq internally, so only count pq if compressedVectors is null.
        return compressedVectors == null
               ? pq == null ? 0 : pq.ramBytesUsed()
               : compressedVectors.ramBytesUsed();
    }

    public int size()
    {
        // The base layer of the graph has all nodes.
        return graph.size(0);
    }

    /**
     * @param queryVector the query vector
     * @param limit the number of results to look for in the index (>= limit)
     * @param rerankK the number of quantized results to look for in the index (>= limit or <= 0). If rerankK is
     *                non-positive, then we will use limit as the value and will skip reranking. Rerankless search
     *                only applies when the graph has compressed vectors.
     * @param threshold the minimum similarity score to accept
     * @param usePruning whether to use pruning to speed up the search
     * @param acceptBits a Bits indicating which row IDs are acceptable, or null if no constraints
     * @param context has the timeout and the rerank floors of the query, and counts the time of the search
     * @param nodesVisitedConsumer a consumer that will be called with the number of nodes visited during the search
     * @return Iterator of Row IDs associated with the vectors near the query. If a threshold is specified, only vectors
     * with a similarity score >= threshold will be returned.
     */
    public CloseableIterator<RowIdWithScore> search(VectorFloat<?> queryVector,
                                                    int limit,
                                                    int rerankK,
                                                    float threshold,
                                                    boolean usePruning,
                                                    Bits acceptBits,
                                                    QueryContext context,
                                                    IntConsumer nodesVisitedConsumer)
    {
        VectorValidation.validateIndexable(queryVector, similarityFunction);
        // a query can search many segments before it reads the results of any of them
        context.checkpoint();
        boolean isRerankless = rerankK <= 0;
        if (isRerankless)
            rerankK = limit;

        var graphAccessManager = searchers.get();
        DiskGraphSearcher searcher = (DiskGraphSearcher) graphAccessManager.get();
        // This searcher is reused across searches. We set here every time to ensure it is configured correctly
        // for this search. Note that resume search in AutoResumingNodeScoreIterator will continue to use this setting.
        searcher.usePruning(usePruning);
        SearchScoreProvider ssp = null;
        try
        {
            // Threshold searches don't resume, so they rerank every candidate, and they score against the geo point
            // instead of the query's ANN target, so they don't share its rerank floor.
            boolean isThresholdSearch = threshold > 0;
            ssp = scoreProviderFor((ImmutableGraphIndex.ScoringView) searcher.getView(), queryVector, isRerankless, isThresholdSearch);
            // With fused PQ the floor would keep too many of the nearest rows from being reranked.
            RerankFloor floor = V3OnDiskFormat.ENABLE_RERANK_FLOOR && !isThresholdSearch && !isRerankless && compressedVectors != null
                                ? context.getAnnRerankFloor(compression, approximateSimilarityFunction() != similarityFunction)
                                : null;
            long start = nanoTime();
            SearchResult result = searcher.search(ssp, limit, rerankK, threshold, floor, context, ordinalsMap.ignoringDeleted(acceptBits));
            long elapsed = nanoTime() - start;
            Tracing.trace("DiskANN search for {}/{} rerankless={}, usePruning={} visited {} nodes, reranked {} to return {} results from {}",
                          limit, rerankK, isRerankless, usePruning, result.getVisitedCount(), result.getRerankedCount(), result.getNodes().length, source);
            columnQueryMetrics.onSearchResult(result, elapsed, false);
            context.addAnnGraphSearchLatency(elapsed);
            boolean isScoreApproximate = usesNVQ || isRerankless;
            if (threshold > 0)
            {
                // Threshold based searches are comprehensive and do not need to resume the search.
                graphAccessManager.release();
                nodesVisitedConsumer.accept(result.getVisitedCount());
                var nodeScores = CloseableIterator.wrap(Arrays.stream(result.getNodes()).iterator());
                return new NodeScoreToRowIdWithScoreIterator(nodeScores, ordinalsMap.getRowIdsView(), isScoreApproximate);
            }
            else
            {
                var nodeScores = new AutoResumingNodeScoreIterator(searcher, graphAccessManager, result, context, columnQueryMetrics, nodesVisitedConsumer, limit, rerankK, false, source.toString());
                return new NodeScoreToRowIdWithScoreIterator(nodeScores, ordinalsMap.getRowIdsView(), isScoreApproximate);
            }
        }
        catch (Throwable t)
        {
            // If we don't release it, we'll never be able to aquire it, so catch and rethrow Throwable.
            graphAccessManager.forceRelease();
            // the search may have failed before taking ownership of the score functions
            if (ssp != null)
                ssp.release();
            throw t;
        }
    }

    /**
     * The score provider for a search of {@code queryVector} on {@code view}: fused PQ, exact (no compression), or
     * PQ with an exact reranker unless the search is rerankless. A threshold search is exact, because it compares the
     * scores with the threshold before it reranks, and those of compressed vectors can be on the other side of it.
     */
    private SearchScoreProvider scoreProviderFor(ImmutableGraphIndex.ScoringView view, VectorFloat<?> queryVector, boolean isRerankless, boolean isThresholdSearch)
    {
        SearchScoreProvider ssp;
        if (isThresholdSearch)
        {
            ssp = new DefaultSearchScoreProvider(view.rerankerFor(queryVector, similarityFunction));
        }
        else if (features.contains(FeatureId.FUSED_PQ))
        {
            var rr = isRerankless ? null : view.rerankerFor(queryVector, similarityFunction);
            var asf = view.approximateScoreFunctionFor(queryVector, similarityFunction);
            ssp = new DefaultSearchScoreProvider(asf, rr);
        }
        else if (compressedVectors == null)
        {
            // no compression, so we ignore isRerankless (except for setting rerankK to limit)
            ssp = new DefaultSearchScoreProvider(view.rerankerFor(queryVector, similarityFunction));
        }
        else
        {
            var rr = isRerankless ? null : view.rerankerFor(queryVector, similarityFunction);
            var asf = compressedVectors.precomputedScoreFunctionFor(queryVector, approximateSimilarityFunction());
            ssp = new DefaultSearchScoreProvider(asf, rr);
        }
        return ssp;
    }

    private VectorSimilarityFunction approximateSimilarityFunction()
    {
        // unit vectors defined with dot product should switch to cosine similarity for compressed
        // comparisons, since the compression does not maintain unit length
        return pqUnitVectors && similarityFunction == VectorSimilarityFunction.DOT_PRODUCT
               ? VectorSimilarityFunction.COSINE
               : similarityFunction;
    }

    public VectorCompression getCompression()
    {
        return compression;
    }

    /** The part of each graph record that the final comparison reads. */
    static final class VectorReads
    {
        private final FileHandle file;
        private final long first;
        private final long stride;
        private final int size;
        private final long neighbors;
        private final boolean fixed;

        VectorReads(FileHandle file, OnDiskGraphIndex graph, FeatureId feature) throws IOException
        {
            this.file = file;
            size = graph.getFeatures().get(feature).featureSize();
            // Let jvector locate the feature without seeking a file reader, which would read the chunk.
            long[] offset = new long[1];
            ByteBufferReader position = new ByteBufferReader(ByteBuffer.allocate(Integer.BYTES))
            {
                @Override
                public void seek(long position)
                {
                    offset[0] = position;
                }
            };
            try (OnDiskGraphIndex.View view = graph.new View(position))
            {
                view.featureReaderForNode(0, feature);
                first = offset[0];
                view.featureReaderForNode(1, feature);
                stride = offset[0] - first;
                view.getNeighborsIterator(0, 0);
                neighbors = offset[0];
                fixed = view.neighborsAreFixed();
            }
        }

        void ask(int[] ordinals, QueryContext context)
        {
            if (ordinals.length < 2)
                return;
            Arrays.sort(ordinals);
            Prefetches prefetches = context.vectorPrefetches();
            for (int ordinal : ordinals)
            {
                long from = first + stride * ordinal;
                if (prefetches.ask(file, from, from + size) < from + size)
                    break;
            }
            prefetches.start();
        }
    }

    public void askForVectors(SegmentRowIdOrdinalPairs pairs, QueryContext context)
    {
        if (vectorReads == null)
            return;
        int[] ordinals = new int[pairs.size()];
        for (int i = 0; i < ordinals.length; i++)
            ordinals[i] = pairs.getOrdinal(i);
        vectorReads.ask(ordinals, context);
    }

    /**
     * Asks for the neighbor lists that the search is likely to read next, while it waits for those that aren't in the chunk cache.
     * The search visits the same nodes in the same order as without it.
     */
    static final class GraphReadAhead extends OnDiskGraphIndex.View
    {
        private final VectorReads reads;
        private final int width;
        private final int bytes;
        private final NodesUnsorted next;
        /** The nodes that were scored since the search began to wait, {@code null} while the graph is in memory. A resumed search can need any of them. */
        @Nullable
        private NodeQueue candidates;
        private IntHashSet asked;
        private IntHashSet expanded;
        /** Of the search that runs or can be resumed. */
        @Nullable
        private QueryContext context;
        private NodeQueue results;
        private int limit;
        /** How many lists in a row were in the cache, or how many are left until the next look at it. */
        private int hits;
        /** Grows to the width, as the first nodes are often followed by much better ones. */
        private int window;

        GraphReadAhead(OnDiskGraphIndex graph, RandomAccessReader reader, VectorReads reads, int width)
        {
            graph.super(reader);
            this.reads = reads;
            this.width = Math.min(width, graph.getIdUpperBound());
            bytes = (1 + graph.getDegree(0)) * Integer.BYTES;
            next = new NodesUnsorted(Math.min(this.width, graph.getDegree(0)));
        }

        @Override
        public boolean neighborsAreFixed()
        {
            // The disk view checks its exact class. Reading ahead doesn't change its neighbors.
            return reads.fixed;
        }

        void begin(QueryContext context, NodeQueue results, int limit)
        {
            this.context = context;
            this.results = results;
            this.limit = limit;
        }

        void end()
        {
            context = null;
            results = null;
            hits = 0;
            candidates = null;
            asked = null;
            expanded = null;
        }

        @Override
        public void processNeighbors(int level, int node, ScoreFunction scores, ImmutableGraphIndex.IntMarker visited,
                                     ImmutableGraphIndex.NeighborProcessor processor)
        {
            if (level != 0 || !lookAhead(node))
            {
                super.processNeighbors(level, node, scores, visited, processor);
                return;
            }

            // A miss can start prediction partway through the search, with earlier candidates still to expand.
            expanded.add(node);
            super.processNeighbors(level, node, scores, visited, (neighbor, score) -> {
                processor.process(neighbor, score);
                candidates.push(neighbor, score);
            });

            if (window < width)
                window++;
            float cutoff = results.size() < limit ? Float.NEGATIVE_INFINITY : results.topScore();
            Prefetches prefetches = context.vectorPrefetches();
            next.clear();
            while (next.size() < window && candidates.size() > 0 && candidates.topScore() >= cutoff)
            {
                float score = candidates.topScore();
                int candidate = candidates.pop();
                if (expanded.contains(candidate))
                    continue;
                next.add(candidate, score);
                if (!asked.add(candidate))
                    continue;
                long from = reads.neighbors + reads.stride * candidate;
                long to = from + bytes;
                if (reads.file.rebuffererFactory().firstMissingChunk(from, to) == to)
                    continue;
                hits = 0;
                if (prefetches.ask(reads.file, from, to) < to)
                {
                    asked.remove(candidate);
                    break;
                }
            }
            prefetches.start();
            next.foreach(candidates::push);
        }

        private boolean isLoaded(int node)
        {
            long from = reads.neighbors + reads.stride * node;
            // a list can lie in two chunks
            return reads.file.rebuffererFactory().isLoaded(from) && reads.file.rebuffererFactory().isLoaded(from + bytes - 1);
        }

        private boolean lookAhead(int node)
        {
            // Sample one node per window while the graph is in memory.
            if (candidates == null && hits > 0)
            {
                hits--;
                return false;
            }
            if (!isLoaded(node))
            {
                hits = 0;
                if (candidates == null)
                {
                    window = 0;
                    candidates = new NodeQueue(new GrowableLongHeap(Math.min(width, limit)), NodeQueue.Order.MAX_HEAP);
                    asked = new IntHashSet();
                    expanded = new IntHashSet();
                }
            }
            else if (candidates == null || ++hits >= width)
            {
                candidates = null;
                asked = null;
                expanded = null;
                hits = width - 1;
            }
            return candidates != null;
        }
    }

    private class DiskGraphSearcher extends GraphSearcher
    {
        /** Of the search that runs or can be resumed. */
        @Nullable
        private QueryContext context;
        @Nullable
        private IntHashSet reranked;
        @Nullable
        private RerankFloor floor;

        @Nullable
        private final GraphReadAhead ahead;

        private DiskGraphSearcher(ImmutableGraphIndex graph)
        {
            super(graph);
            ahead = null;
        }

        private DiskGraphSearcher(GraphReadAhead ahead)
        {
            super(ahead);
            this.ahead = ahead;
        }

        private SearchResult search(SearchScoreProvider scores, int limit, int rerankK, float threshold,
                                    @Nullable RerankFloor floor, QueryContext context, Bits acceptBits)
        {
            this.context = context;
            this.floor = floor;
            try
            {
                return super.search(scores, limit, rerankK, threshold, floor == null ? Float.NEGATIVE_INFINITY : floor.get(), acceptBits);
            }
            finally
            {
                this.floor = null;
            }
        }

        @Override
        public void endSearch()
        {
            context = null;
            reranked = null;
            if (ahead != null)
                ahead.end();
            super.endSearch();
        }

        @Override
        public void searchOneLayer(SearchScoreProvider scores, int rerankK, float threshold, int level, Bits acceptBits)
        {
            if (ahead != null && level == 0)
                ahead.begin(context, approximateResults(), rerankK);
            super.searchOneLayer(scores, rerankK, threshold, level, acceptBits);
            if (level != 0 || vectorReads == null || scores.reranker() == null)
                return;
            float cutoff = floor == null ? Float.NEGATIVE_INFINITY : floor.get();
            // On resume jvector keeps the scores even if the chunks have been evicted.
            if (reranked == null)
                reranked = new IntHashSet(approximateResults().size());
            IntArrayList ordinals = new IntArrayList(approximateResults().size(), -1);
            approximateResults().foreach((node, score) -> {
                if (score >= cutoff && reranked.add(node))
                    ordinals.addInt(node);
            });
            vectorReads.ask(ordinals.toIntArray(), context);
        }

        @Override
        protected void internalSearch(SearchScoreProvider scores, ImmutableGraphIndex.NodeAtLevel entry,
                                      int limit, int rerankK, float threshold, Bits acceptBits)
        {
            super.internalSearch(scores, entry, limit, rerankK, threshold, acceptBits);
            // JVector already has the cutoff for this search and clears the queue after reranking.
            // Resumes don't go through internalSearch.
            if (floor != null)
                floor.add(approximateResults());
        }
    }

    public CompressedVectors getCompressedVectors()
    {
        return compressedVectors;
    }

    public void close() throws IOException
    {
        FileUtils.close(ordinalsMap, searchers, graph, graphHandle);
        columnQueryMetrics.onGraphClosed(metricsQuantizationBytes, metricsOrdinalsMapBytes, metricsVectorsLoaded);
    }

    public OrdinalsView getOrdinalsView()
    {
        return ordinalsMap.getOrdinalsView();
    }

    public ImmutableGraphIndex.ScoringView getView()
    {
        return (ImmutableGraphIndex.ScoringView) graph.getView();
    }

    public boolean usesNVQ()
    {
        return usesNVQ;
    }

    public boolean containsUnitVectors()
    {
        return pqUnitVectors;
    }

    /** The mean the segment's NVQ vectors are centered on. */
    @VisibleForTesting
    public VectorFloat<?> nvqMean()
    {
        if (!usesNVQ)
            throw new UnsupportedOperationException("This segment has no NVQ vectors");
        return ((NVQ) ((OnDiskGraphIndex) graph).getFeatures().get(FeatureId.NVQ_VECTORS)).getNVQuantization().globalMean;
    }

    public int maxDegree()
    {
        return graph.maxDegree();
    }
}
