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

package org.apache.cassandra.index.sai.disk.vector;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.github.jbellis.jvector.disk.IndexWriter;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.CompressedVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.util.ScratchBuffers;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorUtil;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.RandomAccessReader;

import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * The PQ vectors of a segment, read from their (memory mapped) file whenever they are scored, with only the codebooks on heap.
 * The file has the format of {@link io.github.jbellis.jvector.quantization.PQVectors}.
 */
public class OnDiskPQVectors implements CompressedVectors, Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(OnDiskPQVectors.class);
    private static final VectorTypeSupport vts = VectorizationProvider.getInstance().getVectorTypeSupport();
    private static final int READ_AHEAD_BUFFER_SIZE = 1 << 16;

    private final FileHandle file;
    private final ProductQuantization pq;
    private final int count;
    private final int compressedSize;
    private final long offset;
    /** The squared magnitude of each centroid, for cosine similarity only. */
    private volatile VectorFloat<?> centroidMagnitudes;
    private final ReadAhead readAhead;

    /**
     * @param file is closed with this instance
     * @param pqOffset where the codebooks start
     * @param endOffset the end of what the segment has in the file
     */
    public OnDiskPQVectors(FileHandle file, long pqOffset, long endOffset) throws IOException
    {
        this.file = file;
        try (RandomAccessReader reader = file.createReader())
        {
            reader.seek(pqOffset);
            pq = ProductQuantization.load(reader);
            count = reader.readInt();
            compressedSize = reader.readInt();
            if (count < 0 || compressedSize != pq.compressedVectorSize())
                throw new IOException(String.format("Invalid PQ vectors in %s: %d vectors of %d bytes with codebooks for %d bytes",
                                                    file.file(), count, compressedSize, pq.compressedVectorSize()));
            offset = reader.getFilePointer();
            long end = Math.min(endOffset, file.dataLength());
            if (offset + bytesOnDisk() > end)
                throw new IOException(String.format("PQ vectors in %s are incomplete: %d vectors of %d bytes from %d on don't end before %d",
                                                    file.file(), count, compressedSize, offset, end));
            readAhead = new ReadAhead(file, offset, bytesOnDisk());
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(file);
            throw t;
        }
    }

    /**
     * Brings the vectors into the page cache in the background, one segment after the other, as a graph search reads them in random order.
     */
    void readAhead()
    {
        try
        {
            ReadAhead.EXECUTOR.execute(readAhead);
        }
        catch (RuntimeException e)
        {
            logger.warn("Failed to start reading the PQ vectors in {} ahead", file.file(), e);
        }
    }

    /**
     * Has no reference to the segment, which can be closed long before its turn.
     */
    private static class ReadAhead implements Runnable
    {
        private static final ExecutorPlus EXECUTOR = executorFactory().sequential("VectorReadAhead");

        private final long offset;
        private final long length;
        /** null once the segment is closed */
        private volatile FileHandle file;

        private ReadAhead(FileHandle file, long offset, long length)
        {
            this.file = file;
            this.offset = offset;
            this.length = length;
        }

        private synchronized void stop()
        {
            file = null;
        }

        private synchronized FileHandle copyOfFile()
        {
            return file == null ? null : file.sharedCopy();
        }

        @Override
        public void run()
        {
            try (FileHandle copy = copyOfFile())
            {
                if (copy != null)
                    read(copy);
            }
        }

        private void read(FileHandle copy)
        {
            try (RandomAccessReader reader = copy.createReader())
            {
                reader.seek(offset);
                byte[] buffer = new byte[READ_AHEAD_BUFFER_SIZE];
                for (long remaining = length; remaining > 0 && file != null; remaining -= buffer.length)
                    reader.readFully(buffer, 0, (int) Math.min(remaining, buffer.length));
            }
            catch (IOException | RuntimeException e)
            {
                logger.warn("Failed to read the PQ vectors in {} ahead", copy.file(), e);
            }
        }
    }

    /**
     * @return the size of the vectors in the file, without the codebooks
     */
    public long bytesOnDisk()
    {
        return (long) count * compressedSize;
    }

    @Override
    public int count()
    {
        return count;
    }

    @Override
    public int getOriginalSize()
    {
        return pq.getOriginalDimension() * Float.BYTES;
    }

    @Override
    public int getCompressedSize()
    {
        return compressedSize;
    }

    @Override
    public ProductQuantization getCompressor()
    {
        return pq;
    }

    /**
     * The result must be used by one thread at a time, and released before this instance is closed.
     */
    @Override
    public ScoreFunction.ApproximateScoreFunction precomputedScoreFunctionFor(VectorFloat<?> query, VectorSimilarityFunction similarityFunction)
    {
        return new PQScoreFunction(query, similarityFunction);
    }

    @Override
    public ScoreFunction.ApproximateScoreFunction scoreFunctionFor(VectorFloat<?> query, VectorSimilarityFunction similarityFunction)
    {
        return precomputedScoreFunctionFor(query, similarityFunction);
    }

    @Override
    public ScoreFunction.ApproximateScoreFunction diversityFunctionFor(int ordinal, VectorSimilarityFunction similarityFunction)
    {
        throw new UnsupportedOperationException("Only used to build graphs");
    }

    @Override
    public void write(IndexWriter out, int version)
    {
        throw new UnsupportedOperationException("These vectors are already on disk");
    }

    @Override
    public long ramBytesUsed()
    {
        VectorFloat<?> magnitudes = centroidMagnitudes;
        return pq.ramBytesUsed() + (magnitudes == null ? 0 : magnitudes.ramBytesUsed());
    }

    @Override
    public void close()
    {
        readAhead.stop();
        file.close();
    }

    private VectorFloat<?> centroidMagnitudes()
    {
        VectorFloat<?> magnitudes = centroidMagnitudes;
        if (magnitudes != null)
            return magnitudes;

        int clusters = pq.getClusterCount();
        magnitudes = vts.createFloatVector(pq.getSubspaceCount() * clusters);
        for (int m = 0; m < pq.getSubspaceCount(); m++)
        {
            VectorFloat<?> codebook = pq.getCodebookVector(m);
            int size = codebook.length() / clusters;
            for (int c = 0; c < clusters; c++)
                magnitudes.set(m * clusters + c, VectorUtil.dotProduct(codebook, c * size, codebook, c * size, size));
        }
        centroidMagnitudes = magnitudes;
        return magnitudes;
    }

    private class PQScoreFunction implements ScoreFunction.ApproximateScoreFunction
    {
        private final RandomAccessReader reader;
        private final VectorFloat<?> query;
        private final VectorSimilarityFunction similarityFunction;
        private final float queryMagnitude;
        private final Thread owner = Thread.currentThread();

        // borrowed from the thread, as one search has a score function for each segment; null when released
        private ByteSequence<?> compressed = ScratchBuffers.borrowBytes(compressedSize);
        private VectorFloat<?> partialSums = ScratchBuffers.borrowFloats(pq.getSubspaceCount() * pq.getClusterCount());
        private int[] gatherScratch = ScratchBuffers.borrowInts(VectorUtil.gatherScratchLength());

        private PQScoreFunction(VectorFloat<?> query, VectorSimilarityFunction similarityFunction)
        {
            this.query = query;
            this.similarityFunction = similarityFunction;
            boolean isCosine = similarityFunction == VectorSimilarityFunction.COSINE;
            pq.calculateCenteredPartialSums(query, isCosine ? VectorSimilarityFunction.DOT_PRODUCT : similarityFunction, partialSums);
            queryMagnitude = isCosine ? squaredDistanceToCenter() : 0;
            reader = file.createReader();
        }

        private float squaredDistanceToCenter()
        {
            VectorFloat<?> center = pq.getGlobalCentroid();
            return center == null ? VectorUtil.dotProduct(query, query) : VectorUtil.squareL2Distance(query, center);
        }

        @Override
        public float similarityTo(int ordinal)
        {
            if (ordinal < 0 || ordinal >= count)
                throw new IndexOutOfBoundsException("Ordinal " + ordinal + " out of bounds for vector count " + count);

            try
            {
                reader.seek(offset + (long) ordinal * compressedSize);
                vts.readByteSequence(reader, compressed);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }

            switch (similarityFunction)
            {
                case DOT_PRODUCT:
                    return (1 + sumOfParts()) / 2;
                case EUCLIDEAN:
                    return 1 / (1 + sumOfParts());
                case COSINE:
                    return (1 + VectorUtil.pqDecodedCosineSimilarity(compressed, 0, compressedSize, pq.getClusterCount(), partialSums, centroidMagnitudes(), queryMagnitude, gatherScratch)) / 2;
                default:
                    throw new IllegalArgumentException("Unsupported similarity function " + similarityFunction);
            }
        }

        private float sumOfParts()
        {
            return VectorUtil.assembleAndSum(partialSums, pq.getClusterCount(), compressed, 0, compressedSize, gatherScratch);
        }

        @Override
        public float dotProductBound()
        {
            return (float) Math.sqrt(squaredDistanceToCenter()) * pq.maxEncodedNorm();
        }

        @Override
        public void release()
        {
            if (isReleased())
                return;
            FileUtils.closeQuietly(reader);
            // only the thread that borrowed them can give them back
            if (Thread.currentThread() == owner)
            {
                ScratchBuffers.giveBack(compressed);
                ScratchBuffers.giveBack(partialSums);
                ScratchBuffers.giveBack(gatherScratch);
            }
            compressed = null;
            partialSums = null;
            gatherScratch = null;
        }

        @Override
        public boolean isReleased()
        {
            return partialSums == null;
        }
    }
}
