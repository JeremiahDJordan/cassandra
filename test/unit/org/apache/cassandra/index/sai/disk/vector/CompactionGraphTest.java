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
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.Test;

import io.github.jbellis.jvector.graph.ListRandomAccessVectorValues;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v5.V5OnDiskOrdinalsMap;
import org.apache.cassandra.index.sai.disk.v5.V5VectorPostingsWriter;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.io.util.File;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class CompactionGraphTest extends SAITester
{
    @Test
    public void testEmptyGraphRegistersNoGraphComponent() throws Exception
    {
        int dim = 16;
        Path tmpDir = Files.createTempDirectory("CompactionGraphTest");
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 16>)");
        IndexDescriptor indexDescriptor = IndexDescriptor.empty(new Descriptor(new File(tmpDir.toFile()), KEYSPACE, currentTable(), new SequenceBasedSSTableId(1)));
        var cfs = getCurrentColumnFamilyStore();
        var context = SAITester.createIndexContext("index", VectorType.getInstance(FloatType.instance, dim), cfs);
        IndexComponents.ForWrite components = indexDescriptor.newPerIndexComponentsForWrite(context);

        var pq = trainPQ(dim);

        // a compaction whose vectors are all invalid adds none to its graph, so it writes no graph
        try (var graph = new CompactionGraph(components, pq, false, 100, true))
        {
            assertTrue(graph.isEmpty());
        }
        components.markComplete();
        for (var component : components.all())
            assertTrue("component " + component + " has no file", component.file().exists());
    }

    private static ProductQuantization trainPQ(int dim)
    {
        var vts = VectorizationProvider.getInstance().getVectorTypeSupport();
        Random random = new Random(1);
        List<VectorFloat<?>> vectors = new ArrayList<>();
        for (int i = 0; i < 300; i++)
        {
            float[] v = new float[dim];
            for (int d = 0; d < dim; d++)
                v[d] = random.nextFloat();
            vectors.add(vts.createFloatVector(v));
        }
        return ProductQuantization.compute(new ListRandomAccessVectorValues(vectors, dim), 4, 256, false);
    }

    @Test
    public void testGenericPostingsOnFlushAndCompaction() throws Exception
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v vector<float, 16>)");
        var type = VectorType.getInstance(FloatType.instance, 16);
        var context = SAITester.createIndexContext("index", type, getCurrentColumnFamilyStore());
        var pq = trainPQ(16);
        float[] first = new float[16];
        first[0] = 1;
        float[] second = new float[16];
        second[1] = 1;
        float[] deleted = new float[16];
        deleted[2] = 1;
        ByteBuffer[] rows = { type.decomposeAsFloat(first), type.decomposeAsFloat(deleted), type.decomposeAsFloat(first),
                              type.decomposeAsFloat(second), type.decomposeAsFloat(second) };

        for (Version version : List.of(Version.DC, Version.GA, Version.JA))
        {
            var components = newComponents(context, version);
            var heap = new CassandraOnHeapGraph<Integer>(context, true, null, version);
            for (int row = 0; row < rows.length; row++)
                heap.add(rows[row].duplicate(), row);
            assertTrue(heap.preFlush(row -> row == 1 ? -1 : row));
            checkPostings(components, heap.flush(components));

            for (boolean allRowsHaveVectors : new boolean[]{ true, false })
            {
                components = newComponents(context, version);
                try (var graph = new CompactionGraph(components, pq, false, rows.length, allRowsHaveVectors))
                {
                    for (int row : new int[]{ 0, 2, 3, 4 })
                    {
                        var result = graph.maybeAddVector(rows[row].duplicate(), row);
                        if (result.ordinal != null)
                            graph.addGraphNode(result);
                    }
                    checkPostings(components, graph.flush());
                }
            }
        }
    }

    private IndexComponents.ForWrite newComponents(IndexContext context, Version version) throws IOException
    {
        var dir = new File(Files.createTempDirectory("CompactionGraphTest").toFile());
        var descriptor = new Descriptor(dir, KEYSPACE, currentTable(), new SequenceBasedSSTableId(1));
        return IndexDescriptor.empty(descriptor, new ClusteringComparator(), version).newPerIndexComponentsForWrite(context);
    }

    private static void checkPostings(IndexComponents.ForWrite components, SegmentMetadata.ComponentMetadataMap metadata) throws IOException
    {
        var component = components.get(IndexComponentType.POSTING_LISTS);
        var segment = metadata.get(IndexComponentType.POSTING_LISTS);
        for (boolean mmap : new boolean[]{ false, true })
        {
            var builder = StorageProvider.instance.fileHandleBuilderFor(component).order(component.byteOrder()).mmapped(mmap);
            if (!mmap)
                builder.withChunkCache(ChunkCache.instance);
            var handle = builder.complete();
            try (var map = new V5OnDiskOrdinalsMap(handle, segment.offset, segment.length);
                 var reader = handle.createReader();
                 var ordinals = map.getOrdinalsView();
                 var rows = map.getRowIdsView())
            {
                assertEquals(V5VectorPostingsWriter.Structure.ZERO_OR_ONE_TO_MANY, map.getStructure());
                long trailer = segment.offset + segment.length - Long.BYTES;
                reader.seek(trailer);
                long table = reader.readLong();
                boolean dense = components.version() == Version.JA;
                assertEquals(dense ? 20 : 40, trailer - table);
                reader.seek(table);
                int[] expected = { 0, -1, 0, 1, 1 };
                for (int row = 0; row < expected.length; row++)
                {
                    if (!dense)
                        assertEquals(row, reader.readInt());
                    assertEquals(expected[row], reader.readInt());
                    assertEquals(expected[row], ordinals.getOrdinalForRowId(row));
                }
                assertEquals(-1, ordinals.getOrdinalForRowId(-1));
                assertEquals(-1, ordinals.getOrdinalForRowId(5));
                assertEquals(-1, ordinals.getOrdinalForRowId(Integer.MAX_VALUE));

                List<Integer> matches = new ArrayList<>();
                OrdinalsView.OrdinalConsumer collect = (row, ordinal) -> {
                    assertEquals(expected[row], ordinal);
                    matches.add(row);
                };
                ordinals.forEachOrdinalInRange(-3, -1, collect);
                ordinals.forEachOrdinalInRange(5, Integer.MAX_VALUE, collect);
                assertTrue(matches.isEmpty());
                ordinals.forEachOrdinalInRange(-3, Integer.MAX_VALUE, collect);
                assertEquals(List.of(0, 2, 3, 4), matches);
                matches.clear();
                ordinals.forEachOrdinalInRange(1, 3, collect);
                assertEquals(List.of(2, 3), matches);

                matches.clear();
                rows.getSegmentRowIdsMatching(1).forEachRemaining((int row) -> matches.add(row));
                assertEquals(List.of(3, 4), matches);
            }
        }
    }
}
