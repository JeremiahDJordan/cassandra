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

import java.util.concurrent.TimeUnit;

import com.datastax.driver.core.exceptions.ReadTimeoutException;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.filesystem.NetworkFileSystem;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.storage.NetworkStorageProvider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link FormatJAFilteredOrderByTest} on index files read through {@link NetworkStorageProvider}
 * and the chunk cache, plus cold-read and slow-storage cancellation checks.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class FormatJAFilteredOrderByNetworkStorageTest
{
    public static class WithServer extends FormatJAFilteredOrderByTest
    {
        @Test
        public void testColdDataDbReadsAvoidPerCandidateCellReads() throws Throwable
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, votes int, title text, payload text)");
            createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
            createIndex("CREATE INDEX ON %s(votes) USING 'sai'");
            createIndex("CREATE INDEX ON %s(title) USING 'sai'");

            // Use a 4 KiB payload so candidate rows spread across distinct Data.db pages.
            String pad = "p".repeat(4096);
            int total = 1000;
            for (int i = 0; i < total; i++)
            {
                String tag = "t" + (i % 10);
                execute("INSERT INTO %s (pk, tag, votes, title, payload) VALUES (?, ?, ?, ?, ?)",
                        i, tag, i, String.format("title_%05d", i), pad);
            }
            flush();
            FormatJAParityTest.compactWithMode(this, savedMode);

            // 100 candidate rows match tag = 't0'; filtered ordered postings should read Data.db only for top 5.
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            StorageReads.Recording numericReads = NetworkStorageProvider.readsOf(() -> {
                assertRows(execute("SELECT pk FROM %s WHERE tag = 't0' ORDER BY votes DESC LIMIT 5"),
                           row(990), row(980), row(970), row(960), row(950));
                return null;
            });
            long numericDataReads = numericReads.reads().stream().filter(r -> "Data.db".equals(r.kind)).count();
            assertThat(numericDataReads).isLessThan(25L);

            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            StorageReads.Recording literalReads = NetworkStorageProvider.readsOf(() -> {
                assertRows(execute("SELECT pk FROM %s WHERE tag = 't0' ORDER BY title DESC LIMIT 5"),
                           row(990), row(980), row(970), row(960), row(950));
                return null;
            });
            long literalDataReads = literalReads.reads().stream().filter(r -> "Data.db".equals(r.kind)).count();
            assertThat(literalDataReads).isLessThan(25L);
        }

        @Test
        public void testFilteredOrderByStopsReadingAfterTimeout() throws Throwable
        {
            createTable("CREATE TABLE %s (id int PRIMARY KEY, tag text, title text)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
            createIndex("CREATE INDEX ON %s(title) USING 'sai'");

            // Place the 100 matching rows at the lowest titles and pad each title to ~3 KiB so a DESC walk
            // crosses many dictionary pages before reaching the first match.
            String pad = "z".repeat(3000);
            for (int i = 0; i < 400; i++)
            {
                String tag = i < 100 ? "hot" : "cold";
                execute("INSERT INTO %s (id, tag, title) VALUES (?, ?, ?)", i, tag, String.format("%04d_%s", i, pad));
            }
            flush();

            String query = "SELECT id FROM %s WHERE tag = 'hot' ORDER BY title DESC LIMIT 5" + FILTER_THEN_SORT;
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            long readTimeout = DatabaseDescriptor.getReadRpcTimeout(TimeUnit.MILLISECONDS);
            long rangeTimeout = DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.MILLISECONDS);

            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            int all = NetworkStorageProvider.readsOf(() -> executeNet(query)).reads().size();
            try
            {
                if (ChunkCache.instance != null)
                    ChunkCache.instance.clear();
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 50, TimeUnit.MILLISECONDS);
                DatabaseDescriptor.setReadRpcTimeout(200);
                DatabaseDescriptor.setRangeRpcTimeout(200);
                int aborted = NetworkStorageProvider.readsOf(() -> {
                    assertThatThrownBy(() -> executeNet(query)).isInstanceOf(ReadTimeoutException.class);
                    waitForAssert(() -> assertThat(Stage.READ.executor().getActiveTaskCount()).isZero());
                    return null;
                }).reads().size();
                assertThat(aborted).isLessThan(all / 2);
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
                DatabaseDescriptor.setReadRpcTimeout(readTimeout);
                DatabaseDescriptor.setRangeRpcTimeout(rangeTimeout);
            }
        }
    }
}
