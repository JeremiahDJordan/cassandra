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

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ForkJoinPool;

import org.junit.Test;

import io.github.jbellis.jvector.graph.ListRandomAccessVectorValues;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.apache.cassandra.index.sai.cql.VectorTester;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.SequentialWriter;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

public class OnDiskPQVectorsTest extends VectorTester
{
    private static final int DIMENSION = 25;
    private static final int COUNT = 1500;
    /** What stands before the vectors of a segment. */
    private static final int OFFSET = 13;
    private static final int AFTER = 100;

    private static VectorFloat<?> randomFloats()
    {
        return VectorizationProvider.getInstance().getVectorTypeSupport().createFloatVector(randomVector(DIMENSION));
    }

    private static PQVectors quantize(boolean center)
    {
        List<VectorFloat<?>> vectors = new ArrayList<>(COUNT);
        for (int i = 0; i < COUNT; i++)
            vectors.add(randomFloats());
        ListRandomAccessVectorValues values = new ListRandomAccessVectorValues(vectors, DIMENSION);
        // the subspaces don't all have the same number of dimensions
        return ProductQuantization.compute(values, 8, 256, center).encodeAll(values, ForkJoinPool.commonPool());
    }

    private static File write(PQVectors vectors) throws IOException
    {
        File file = FileUtils.createDeletableTempFile("vectors", ".pq");
        try (SequentialWriter writer = new SequentialWriter(file))
        {
            writer.write(new byte[OFFSET]);
            vectors.write(writer, Version.LATEST.onDiskFormat().jvectorFileFormatVersion());
            // the next segment
            writer.write(new byte[AFTER]);
            writer.finish();
        }
        return file;
    }

    private static OnDiskPQVectors open(File file) throws IOException
    {
        return open(file, file.length() - AFTER);
    }

    private static OnDiskPQVectors open(File file, long endOffset) throws IOException
    {
        return new OnDiskPQVectors(new FileHandle.Builder(file).mmapped(true).complete(), OFFSET, endOffset);
    }

    @Test
    public void testSameScoresAsOnHeap() throws IOException
    {
        for (boolean center : new boolean[]{ false, true })
        {
            PQVectors onHeap = quantize(center);
            try (OnDiskPQVectors onDisk = open(write(onHeap)))
            {
                onDisk.readAhead();
                assertEquals(COUNT, onDisk.count());
                assertEquals(onHeap.getCompressedSize(), onDisk.getCompressedSize());
                assertEquals(onHeap.getOriginalSize(), onDisk.getOriginalSize());
                assertEquals((long) COUNT * onHeap.getCompressedSize(), onDisk.bytesOnDisk());
                for (VectorSimilarityFunction similarityFunction : VectorSimilarityFunction.values())
                {
                    VectorFloat<?> query = randomFloats();
                    ScoreFunction expected = onHeap.precomputedScoreFunctionFor(query, similarityFunction);
                    ScoreFunction actual = onDisk.precomputedScoreFunctionFor(query, similarityFunction);
                    for (int i = COUNT - 1; i >= 0; i--)
                        assertEquals(similarityFunction + " of " + i, expected.similarityTo(i), actual.similarityTo(i), 1e-5f);
                    assertThatThrownBy(() -> actual.similarityTo(COUNT)).isInstanceOf(IndexOutOfBoundsException.class);
                    expected.release();
                    actual.release();
                }
            }
        }
    }

    /**
     * A search has a score function for each segment at the same time, and the next one gets their buffers.
     */
    @Test
    public void testSeveralScoreFunctionsOfAThread() throws IOException
    {
        PQVectors onHeap = quantize(false);
        try (OnDiskPQVectors onDisk = open(write(onHeap)))
        {
            for (int round = 0; round < 3; round++)
            {
                List<ScoreFunction> expected = new ArrayList<>();
                List<ScoreFunction> actual = new ArrayList<>();
                for (int i = 0; i < 6; i++)
                {
                    VectorSimilarityFunction similarityFunction = VectorSimilarityFunction.values()[i % 3];
                    VectorFloat<?> query = randomFloats();
                    expected.add(onHeap.precomputedScoreFunctionFor(query, similarityFunction));
                    actual.add(onDisk.precomputedScoreFunctionFor(query, similarityFunction));
                }
                for (int ordinal = 0; ordinal < COUNT; ordinal += 7)
                {
                    for (int i = 0; i < 6; i++)
                        assertEquals(expected.get(i).similarityTo(ordinal), actual.get(i).similarityTo(ordinal), 1e-5f);
                }
                expected.forEach(ScoreFunction::release);
                for (ScoreFunction function : actual)
                {
                    function.release();
                    function.release();
                }
            }
        }
    }

    @Test
    public void testIncompleteVectors() throws IOException
    {
        File file = write(quantize(false));
        assertThatThrownBy(() -> open(file, file.length() - AFTER - 1)).isInstanceOf(IOException.class).hasMessageContaining("incomplete");
    }

    @Test
    public void testCutOffFile() throws IOException
    {
        File file = write(quantize(false));
        long endOffset = file.length() - AFTER;
        try (FileChannel channel = FileChannel.open(file.toPath(), StandardOpenOption.WRITE))
        {
            channel.truncate(endOffset - 1);
        }
        assertThatThrownBy(() -> open(file, endOffset)).isInstanceOf(IOException.class).hasMessageContaining("incomplete");
    }
}
