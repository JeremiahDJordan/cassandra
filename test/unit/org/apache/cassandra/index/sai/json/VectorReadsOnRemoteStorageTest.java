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

import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.storage.NetworkStorageProvider;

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
            fileSystem().setReadTime(0, TimeUnit.MILLISECONDS);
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
            createTable("CREATE TABLE %s (id int PRIMARY KEY, doc text, embedding vector<float, 2048>)");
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
                execute("INSERT INTO %s (id, doc, embedding) VALUES (?, ?, ?)", i, "{\"tenant\":" + i % 2 + "}", vector(values));
            }
            query = Arrays.toString(values);
            flush();
        }

        private String json(boolean listed)
        {
            String filter = listed ? "\"filter\":{\"tenant\":1}," : "";
            return "SELECT id FROM %s WHERE expr(" + index + ", '{" + filter + "\"sort\":{\"$vector\":" + query + "}}') LIMIT 10";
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
            assertThat(metrics.bruteForceNodesReranked.getCount()).isLessThan(1100);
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
            fileSystem().setReadTime(3, TimeUnit.MILLISECONDS);
            StorageReads.Recording reads = readsOf(() -> assertThat(execute(cql)).hasSize(10));
            long count = comparisons.getCount() - before;
            assertThat(count).isPositive();
            List<StorageReads.Read> graph = reads.reads().stream().filter(read -> GRAPH.equals(read.kind)).collect(Collectors.toList());
            // The full vectors alone occupy two chunks per comparison.
            assertThat(graph).isNotEmpty();
            assertThat(StorageReads.inSequence(graph)).as("waits for %s comparisons, %s", count, reads).isLessThan((int) (2 * count));
            assertThat(graph.size()).as("reads for %s comparisons, %s", count, reads).isLessThan((int) (2 * count));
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
