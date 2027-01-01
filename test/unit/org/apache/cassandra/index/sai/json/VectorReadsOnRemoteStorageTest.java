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
package org.apache.cassandra.index.sai.json;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.io.filesystem.NetworkFileSystem;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.storage.NetworkStorageProvider;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_VECTOR_GRAPH_READ_AHEAD;
import static org.apache.cassandra.io.storage.NetworkStorageProvider.fileSystem;
import static org.apache.cassandra.io.storage.NetworkStorageProvider.readsOf;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@RunWith(NetworkStorageProvider.Runner.class)
public class VectorReadsOnRemoteStorageTest
{
    public static class WithServer extends JsonCQLTester
    {
        private static final int CHUNK = 4096;
        private static final String GRAPH = "SAI TermsData.db";
        private int original;
        private String index;
        private String query;
        private ColumnQueryMetrics.VectorIndexMetrics metrics;

        @Before
        public void setChunkSize()
        {
            original = fileSystem().chunkBytes();
            fileSystem().setChunkBytes(CHUNK);
        }

        @After
        public void restoreStorage()
        {
            fileSystem().failReadsWhen(null);
            fileSystem().setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            fileSystem().setChunkBytes(original);
        }

        @After
        @Override
        public void checkNoChunksAreInUse()
        {
            dropTable("DROP TABLE IF EXISTS %s");
            super.checkNoChunksAreInUse();
        }

        private void createVectors(int rows)
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, tenant int, doc text, embedding vector<float, 2048>)");
            index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "'");
            String name = createIndex("CREATE CUSTOM INDEX ON %s (embedding) USING 'StorageAttachedIndex'");
            StorageAttachedIndex vectors = (StorageAttachedIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(name);
            metrics = (ColumnQueryMetrics.VectorIndexMetrics) vectors.getIndexContext().getColumnQueryMetrics();
            Random random = new Random(8121);
            float[] values = new float[2048];
            for (int i = 0; i < rows; i++)
            {
                for (int j = 0; j < values.length; j++)
                    values[j] = random.nextFloat();
                execute("INSERT INTO %s (id, tenant, doc, embedding) VALUES (?, ?, ?, ?)", i, i % 2, "{\"tenant\":" + i % 20 + "}", vector(values));
            }
            query = Arrays.toString(values);
            flush();
        }

        private String json(boolean listed)
        {
            String filter = listed ? "\"filter\":{\"tenant\":1}," : "";
            return "SELECT id FROM %s WHERE expr(" + index + ", '{" + filter + "\"sort\":{\"$vector\":" + query + "}}') LIMIT 10" +
                   (listed ? " WITH optimizer_options = {'hybrid_sort_order': 'filter_then_sort'}" : "");
        }

        @Test
        public void testGraph() throws Exception
        {
            createVectors(1200);
            checkReads(json(false), false);
        }

        @Test
        public void testListedRows() throws Exception
        {
            createVectors(600);
            checkReads(json(true), true);
        }

        @Test
        public void testListedRowsWithCompressedVectors() throws Exception
        {
            createVectors(2200);
            checkReads(json(true), true);
            assertThat(metrics.bruteForceNodesReranked.getCount()).isLessThan(110);
        }

        @Test
        public void testOrderByAnn() throws Exception
        {
            createVectors(1200);
            checkReads("SELECT id FROM %s ORDER BY embedding ANN OF " + query + " LIMIT 10 WITH ann_options = {'rerank_k': 300}", false);
        }

        private void checkReads(String cql, boolean listed) throws Exception
        {
            var comparisons = listed ? metrics.bruteForceNodesReranked : metrics.annNodesReranked;
            long before = comparisons.getCount();
            // the threads that load begin before the search can read all by itself
            fileSystem().setReadTime(NetworkFileSystem.Layer.SLOW, 3, TimeUnit.MILLISECONDS);
            StorageReads.Recording reads = readsOf(() -> assertThat(execute(cql)).hasSize(10));
            long count = comparisons.getCount() - before;
            assertThat(count).isPositive();
            List<StorageReads.Read> graph = reads.reads().stream().filter(read -> GRAPH.equals(read.kind)).collect(Collectors.toList());
            // The full vectors alone occupy two chunks per comparison.
            assertThat(graph).isNotEmpty();
            assertThat(StorageReads.inSequence(graph)).as("waits for %s comparisons, %s", count, reads).isLessThan((int) (2 * count));
            assertThat(graph.size()).as("reads for %s comparisons, %s", count, reads).isLessThan((int) (2 * count));
        }

        private String ann(int limit)
        {
            return ann(limit, 0);
        }

        private String ann(int limit, int rerankK)
        {
            return "SELECT id FROM %s ORDER BY embedding ANN OF " + query + " LIMIT " + limit + " WITH ann_options = {'rerank_k': " + rerankK + '}';
        }

        private List<Integer> ids(String cql)
        {
            List<Integer> ids = new ArrayList<>();
            for (var row : execute(cql))
                ids.add(row.getInt("id"));
            return ids;
        }

        private int waits(StorageReads.Recording reads)
        {
            return StorageReads.inSequence(reads.reads().stream().filter(read -> GRAPH.equals(read.kind)).collect(Collectors.toList()));
        }

        private int waitsSaved(String cql, boolean continued) throws Exception
        {
            // reads overlap only if they take some time
            fileSystem().setReadTime(NetworkFileSystem.Layer.SLOW, 3, TimeUnit.MILLISECONDS);
            long visited = metrics.annNodesVisited.getCount();
            long expanded = metrics.annNodesExpanded.getCount();
            long resumes = metrics.annGraphResumes.getCount();
            List<Integer> expected = new ArrayList<>();
            // Each thread opens its own searcher with the setting in force at the time.
            FutureTask<StorageReads.Recording> control = new FutureTask<>(() -> readsOf(() -> expected.addAll(ids(cql))));
            int serialWaits;
            try (WithProperties properties = new WithProperties().set(SAI_VECTOR_GRAPH_READ_AHEAD, 1))
            {
                new Thread(control).start();
                serialWaits = waits(control.get());
            }
            assertThat(expected).isNotEmpty();
            visited = metrics.annNodesVisited.getCount() - visited;
            expanded = metrics.annNodesExpanded.getCount() - expanded;
            resumes = metrics.annGraphResumes.getCount() - resumes;
            assertThat(expanded).isPositive();
            if (continued)
                assertThat(resumes).isPositive();

            long beforeVisited = metrics.annNodesVisited.getCount();
            long beforeExpanded = metrics.annNodesExpanded.getCount();
            long beforeResumes = metrics.annGraphResumes.getCount();
            try (WithProperties properties = new WithProperties().set(SAI_VECTOR_GRAPH_READ_AHEAD, 8))
            {
                StorageReads.Recording reads = readsOf(() -> assertThat(ids(cql)).isEqualTo(expected));
                assertThat(metrics.annNodesVisited.getCount() - beforeVisited).isEqualTo(visited);
                assertThat(metrics.annNodesExpanded.getCount() - beforeExpanded).isEqualTo(expanded);
                assertThat(metrics.annGraphResumes.getCount() - beforeResumes).isEqualTo(resumes);

                fileSystem().reads.start();
                try
                {
                    assertThat(ids(cql)).isEqualTo(expected);
                }
                finally
                {
                    // the threads that read ahead can come after the search and load a chunk again
                    StorageReads.Recording cached = fileSystem().reads.stop();
                    assertThat(cached.unusedBytes()).as(cached.toString()).isEqualTo(cached.loadedBytes());
                }
                return serialWaits - waits(reads);
            }
        }

        @Test
        public void testGraphReadAhead() throws Exception
        {
            createVectors(1200);
            // alone, and before the vectors of the candidates are read
            for (int rerankK : new int[]{ 0, 300 })
                assertThat(waitsSaved(ann(300, rerankK), false)).as("rerank_k %s", rerankK).isPositive();
        }

        @Test
        public void testFilteredGraphReadAhead() throws Exception
        {
            createVectors(1200);
            createIndex("CREATE CUSTOM INDEX ON %s (tenant) USING 'StorageAttachedIndex'");
            // The query vector belongs to the other tenant.
            String select = "SELECT id FROM %s WHERE tenant = 0 ORDER BY embedding ANN OF " + query + " LIMIT 200 ";
            int original = V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS;
            try
            {
                V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = 0;
                int saved = 0;
                for (String order : List.of("filter_then_sort", "sort_then_filter"))
                    saved += waitsSaved(select + "WITH optimizer_options = {'hybrid_sort_order': '" + order + "'} AND ann_options = {'rerank_k': 0}", false);
                assertThat(saved).isPositive();
            }
            finally
            {
                V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = original;
            }
        }

        @Test
        public void testReadAheadAfterDeletingNearestRows() throws Exception
        {
            createVectors(1200);
            FutureTask<List<Integer>> nearest = new FutureTask<>(() -> ids(ann(300)));
            new Thread(nearest).start();
            for (int id : nearest.get())
                execute("DELETE FROM %s WHERE id = ?", id);
            assertThat(waitsSaved(ann(100), true)).isPositive();
        }

        @Test
        public void testFailureDuringGraphReadAhead() throws Exception
        {
            createVectors(1200);
            try (WithProperties properties = new WithProperties().set(SAI_VECTOR_GRAPH_READ_AHEAD, 8))
            {
                Thread reader = Thread.currentThread();
                CountDownLatch isFailing = new CountDownLatch(1);
                fileSystem().failReadsWhen((kind, bytes) -> {
                    if (!GRAPH.equals(kind))
                        return false;
                    if (Thread.currentThread() == reader)
                        return Uninterruptibles.awaitUninterruptibly(isFailing, 100, TimeUnit.MILLISECONDS);
                    isFailing.countDown();
                    return true;
                });
                assertThatThrownBy(() -> readsOf(() -> execute(ann(100)))).hasStackTraceContaining("Storage read failed");
                fileSystem().failReadsWhen(null);
                assertThat(execute(ann(100))).hasSize(100);
            }
        }

        @Test
        public void testFailureDuringBatch() throws Exception
        {
            createVectors(600);
            AtomicInteger groups = new AtomicInteger();
            fileSystem().failReadsWhen((kind, bytes) -> GRAPH.equals(kind) && (bytes > CHUNK ? groups.incrementAndGet() : groups.get()) >= 2);
            assertThatThrownBy(() -> readsOf(() -> execute(json(true)))).hasStackTraceContaining("Storage read failed");
            fileSystem().failReadsWhen(null);
            assertThat(execute(json(true))).hasSize(10);
        }
    }
}
