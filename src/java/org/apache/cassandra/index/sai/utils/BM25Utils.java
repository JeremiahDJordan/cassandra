/*
 * Copyright DataStax, Inc.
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

package org.apache.cassandra.index.sai.utils;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.annotation.Nullable;

import io.github.jbellis.jvector.graph.NodeQueue;
import io.github.jbellis.jvector.util.GrowableLongHeap;
import io.github.jbellis.jvector.util.NumericUtils;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.analyzer.AbstractAnalyzer;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.AbstractIterator;
import org.apache.cassandra.utils.CloseableIterator;

public class BM25Utils
{
    private static final float K1 = 1.2f;  // BM25 term frequency saturation parameter
    private static final float B = 0.75f;  // BM25 length normalization parameter

    /** How often the query timeout is checked while scoring the documents. Must be a power of two. */
    private static final int DOCUMENTS_PER_CHECKPOINT = 1024;

    /**
     * Term frequencies within a single document.  All instances of a term are counted. Allows us to optimize for
     * the sstable use case, which is able to skip some reads from disk as well as some memory allocations.
     */
    public interface DocTF
    {
        int getTermFrequency(ByteBuffer term);
        int termCount();
        PrimaryKeyWithSortKey primaryKey(IndexContext context, Memtable source, float score);
        PrimaryKeyWithSortKey primaryKey(IndexContext context, SSTableId<?> source, float score);
    }

    /**
     * Term frequencies within a single document.  All instances of a term are counted. It is eager in that the
     * PrimaryKey is already created.
     */
    public static class EagerDocTF implements DocTF
    {
        private final PrimaryKey pk;
        private final Map<ByteBuffer, Integer> frequencies;
        private final int termCount;

        public EagerDocTF(PrimaryKey pk, int termCount, Map<ByteBuffer, Integer> frequencies)
        {
            this.pk = pk;
            this.frequencies = frequencies;
            this.termCount = termCount;
        }

        public int getTermFrequency(ByteBuffer term)
        {
            return frequencies.getOrDefault(term, 0);
        }

        public int termCount()
        {
            return termCount;
        }

        public PrimaryKeyWithSortKey primaryKey(IndexContext context, Memtable source, float score)
        {
            return new PrimaryKeyWithScore(context, source, pk, score);
        }

        public PrimaryKeyWithSortKey primaryKey(IndexContext context, SSTableId<?> source, float score)
        {
            // BM25 scores are exact.
            return new PrimaryKeyWithScore(context, source, pk, score, false);
        }

        @Nullable
        public static DocTF createFromDocument(PrimaryKey pk,
                                               Cell<?> cell,
                                               AbstractAnalyzer docAnalyzer,
                                               Collection<ByteBuffer> queryTerms)
        {
            if (cell == null)
                return null;

            int count = 0;
            Map<ByteBuffer, Integer> frequencies = new HashMap<>();
            docAnalyzer.reset(cell.buffer());
            try
            {
                while (docAnalyzer.hasNext())
                {
                    ByteBuffer term = docAnalyzer.next();
                    count++;
                    if (queryTerms.contains(term))
                        frequencies.merge(term, 1, Integer::sum);
                }
            }
            finally
            {
                docAnalyzer.end();
            }

            // Every query term must be present in the document
            if (queryTerms.size() > frequencies.size())
                return null;

            return new EagerDocTF(pk, count, frequencies);
        }
    }

    public static CloseableIterator<PrimaryKeyWithSortKey> computeScores(QueryContext queryContext,
                                                                         CloseableIterator<DocTF> docIterator,
                                                                         List<ByteBuffer> queryTerms,
                                                                         DocBm25Stats docStats,
                                                                         IndexContext indexContext,
                                                                         Object source)
    {
        assert source instanceof Memtable || source instanceof SSTableId : "Invalid source " + source.getClass();

        // Score each document as it is read, so that only its key and score are kept
        ArrayList<PrimaryKeyWithSortKey> keys = new ArrayList<>();
        var nodeQueue = new NodeQueue(new GrowableLongHeap(16), NodeQueue.Order.MAX_HEAP);
        double[] idf = idf(docStats, queryTerms);
        try
        {
            while (docIterator.hasNext())
            {
                if ((keys.size() & (DOCUMENTS_PER_CHECKPOINT - 1)) == 0)
                    queryContext.checkpoint();
                var doc = docIterator.next();
                float score = score(doc, idf, docStats.getAvgDocLength(), queryTerms);
                nodeQueue.push(keys.size(), score);
                keys.add(source instanceof Memtable ? doc.primaryKey(indexContext, (Memtable) source, score)
                                                    : doc.primaryKey(indexContext, (SSTableId<?>) source, score));
            }
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(docIterator);
            throw t;
        }

        if (keys.isEmpty())
        {
            FileUtils.closeQuietly(docIterator);
            return CloseableIterator.emptyIterator();
        }

        return new NodeQueueDocTFIterator(nodeQueue, keys, docIterator);
    }

    /**
     * @return the inverse document frequency of each query term, in the order of the query terms
     */
    public static double[] idf(DocBm25Stats docStats, List<ByteBuffer> queryTerms)
    {
        long docCount = docStats.getDocCount();
        double[] idf = new double[queryTerms.size()];
        for (int i = 0; i < idf.length; i++)
        {
            Long df = docStats.getFrequencies().get(queryTerms.get(i));
            // we shouldn't have more hits for a term than we counted total documents
            assert df <= docCount : String.format("df=%d, totalDocs=%d", df, docCount);
            idf[i] = Math.log(1 + (docCount - df + 0.5) / (df + 0.5));
        }
        return idf;
    }

    /**
     * Scores one document with the query-wide statistics, as {@link #computeScores} does.
     *
     * @param idf the inverse document frequencies from {@link #idf}
     */
    public static float score(DocTF doc, double[] idf, double avgDocLength, List<ByteBuffer> queryTerms)
    {
        double score = 0.0;
        for (int i = 0; i < idf.length; i++)
            score += termScore(doc.getTermFrequency(queryTerms.get(i)), doc.termCount(), idf[i], avgDocLength);
        return (float) score;
    }

    /**
     * @param termFrequencies the frequency of each query term in the document, in the order of the query terms
     * @param idf the inverse document frequencies from {@link #idf}
     */
    public static float score(int[] termFrequencies, int termCount, double[] idf, double avgDocLength)
    {
        double score = 0.0;
        for (int i = 0; i < idf.length; i++)
            score += termScore(termFrequencies[i], termCount, idf[i], avgDocLength);
        return (float) score;
    }

    private static double termScore(int tf, int termCount, double idf, double avgDocLength)
    {
        double normalizedTf = tf / (tf + K1 * (1 - B + B * termCount / avgDocLength));
        double deltaScore = normalizedTf * idf;
        assert deltaScore >= 0 : String.format("BM25 score for tf=%d, tc=%d, idf=%f is %f",
                                               tf, termCount, idf, deltaScore);
        return deltaScore;
    }

    /**
     * Encodes a score and a document ordinal in a long that sorts as the documents are returned in descending order:
     * by score, then by ascending ordinal, as a {@link NodeQueue} in {@link NodeQueue.Order#MAX_HEAP} order pops them.
     */
    public static long encode(float score, int ordinal)
    {
        return ((long) NumericUtils.floatToSortableInt(score) << 32) | (~ordinal & 0xFFFFFFFFL);
    }

    public static float decodeScore(long encoded)
    {
        return NumericUtils.sortableIntToFloat((int) (encoded >> 32));
    }

    public static int decodeOrdinal(long encoded)
    {
        return ~(int) encoded;
    }

    private static class NodeQueueDocTFIterator extends AbstractIterator<PrimaryKeyWithSortKey>
    {
        private final NodeQueue nodeQueue;
        private final List<PrimaryKeyWithSortKey> keys;
        private final CloseableIterator<DocTF> docIterator;

        NodeQueueDocTFIterator(NodeQueue nodeQueue, List<PrimaryKeyWithSortKey> keys, CloseableIterator<DocTF> docIterator)
        {
            this.nodeQueue = nodeQueue;
            this.keys = keys;
            this.docIterator = docIterator;
        }

        @Override
        protected PrimaryKeyWithSortKey computeNext()
        {
            if (nodeQueue.size() == 0)
                return endOfData();

            return keys.get(nodeQueue.pop());
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(docIterator);
        }
    }
}
