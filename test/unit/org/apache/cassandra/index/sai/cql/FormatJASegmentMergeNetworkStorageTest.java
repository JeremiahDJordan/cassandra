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

package org.apache.cassandra.index.sai.cql;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.PrefetchingRebufferer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link FormatJASegmentMergeTest} on index files that are read through the chunk cache.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class FormatJASegmentMergeNetworkStorageTest
{
    public static class WithServer extends FormatJASegmentMergeTest
    {
        @BeforeClass
        public static void setUpClass()
        {
            CassandraRelevantProperties.READ_PREFETCHING_SIZE_KB.setInt(64);
            SAITester.setUpClass();
        }
        @Override
        protected SSTableFormat<?, ?> otherFormat()
        {
            return DatabaseDescriptor.getSelectedSSTableFormat();
        }

        @Override
        protected Path backingPath(File file)
        {
            return NetworkStorageProvider.fileSystem().local(file.toPath());
        }

        @Test
        public void testCompactionSegmentReadsBypassChunkCacheWithPrefetching() throws Throwable
        {
            assertThat(PrefetchingRebufferer.metrics).isNotNull();

            createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text) WITH " + NO_COMPACTION);
            String bodyIdx = createIndex("CREATE INDEX ON %s (body)" + ANALYZED);

            int rowsPerSSTable = V10PostingsWriter.MAX_INLINE_ROWS + 100;
            int totalRows = rowsPerSSTable * 2;
            int expectedRed = 0;
            for (int i = 0; i < totalRows; i++)
            {
                if (i % 5 == 0)
                    execute("INSERT INTO %s (pk) VALUES (?)", i);
                else
                {
                    execute("INSERT INTO %s (pk, body) VALUES (?, ?)", i, "red blue tok" + i);
                    expectedRed++;
                }
                if (i == rowsPerSSTable - 1 || i == totalRows - 1)
                    flush();
            }

            List<SSTableIndex> inputs = new ArrayList<>();
            for (SSTableIndex index : getIndexContext(bodyIdx).getView().getIndexes())
            {
                assertThat(index.reference()).isTrue();
                inputs.add(index);
            }
            assertThat(inputs).hasSize(2);
            try
            {
                ChunkCache.instance.clear();
                assertThat(compactTable()).isZero();

                for (SSTableIndex input : inputs)
                {
                    for (Segment segment : input.getSegments())
                    {
                        assertThat(segment.indexFiles.getFile(IndexComponentType.TERMS_DATA).rebuffererFactory().isLoaded(0)).isFalse();
                        assertThat(segment.indexFiles.getFile(IndexComponentType.POSTING_LISTS).rebuffererFactory().isLoaded(0)).isFalse();
                        assertThat(segment.indexFiles.getFile(IndexComponentType.DOC_LENGTHS).rebuffererFactory().isLoaded(0)).isFalse();
                    }
                }
            }
            finally
            {
                for (SSTableIndex input : inputs)
                    input.release();
            }

            assertThat(execute("SELECT pk FROM %s WHERE body : 'red'").size()).isEqualTo(expectedRed);
        }
    }
}
