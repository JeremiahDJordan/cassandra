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

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.io.filesystem.NetworkFileSystem;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The planner reads the terms distributions of the segments from index files on a slow storage.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class TermsDistributionNetworkStorageTest
{
    public static class WithServer extends SAITester
    {
        private static final int SSTABLES = 6;

        private StorageCompatibilityMode savedMode;

        @Before
        public void setupJA()
        {
            savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            SAIUtil.setCurrentVersion(Version.JA);
        }

        @After
        public void restoreVersion()
        {
            SAIUtil.resetCurrentVersion();
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        }

        @Test
        public void testPlanWaitsOnceForAllSegments() throws Throwable
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, a int, b text)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (a) USING 'sai'");
            createIndex("CREATE INDEX ON %s (b) USING 'sai'");
            // The statistics of long terms take many chunks
            String suffix = "x".repeat(500);
            for (int sstable = 0; sstable < SSTABLES; sstable++)
            {
                for (int i = 0; i < 200; i++)
                    execute("INSERT INTO %s (pk, a, b) VALUES (?, ?, ?)", sstable * 200 + i, i, i % 100 + suffix);
                flush();
            }

            String query = "SELECT pk FROM %s WHERE a < 10 AND b = '7" + suffix + "'";
            assertThat(execute(query).size()).isEqualTo(SSTABLES);

            StorageReads.Recording reads = readsOfPlan(query, true);
            assertThat(reads.countBy(read -> read.kind)).as(reads.toString()).containsOnlyKeys("SAI Meta.db");
            assertThat(reads.reads().size()).isGreaterThanOrEqualTo(2 * SSTABLES);
            assertThat(reads.inSequence()).as(reads.toString()).isLessThan(SSTABLES / 2);

            assertThat(readsOfPlan(query, false).countBy(read -> read.kind)).doesNotContainKey("SAI Meta.db");

            // the statistics have the first and the last term, so the index doesn't count values outside of these
            assertThat(readsOfPlan("SELECT pk FROM %s WHERE a = 1000", true).countBy(read -> read.kind)).containsOnlyKeys("SAI Meta.db");
        }

        /**
         * The start of a word is estimated with the histograms, also without {@code use_term_statistics}.
         */
        @Test
        public void testPlanOfWordStartWaitsOnceForAllSegments() throws Throwable
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
            disableCompaction();
            createIndex("CREATE INDEX ON %s (body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            for (int sstable = 0; sstable < SSTABLES; sstable++)
            {
                for (int i = 0; i < 50; i++)
                    execute("INSERT INTO %s (pk, body) VALUES (?, ?)", sstable * 50 + i, "word" + i);
                flush();
            }

            String query = "SELECT pk FROM %s ORDER BY body BM25 OF 'word1' LIMIT 5 WITH bm25_options = {'prefix': 'true'} AND optimizer_options = {'use_term_statistics': 'false'}";
            assertThat(execute(query).size()).isEqualTo(5);

            StorageReads.Recording reads = readsOfPlan(query);
            List<StorageReads.Read> ofMetadata = reads.reads().stream().filter(read -> read.kind.equals("SAI Meta.db")).collect(Collectors.toList());
            assertThat(ofMetadata).as(reads.toString()).hasSizeGreaterThanOrEqualTo(SSTABLES);
            assertThat(StorageReads.inSequence(ofMetadata)).as(reads.toString()).isLessThan(SSTABLES / 2);
        }

        @Test
        public void testFailingRead() throws Throwable
        {
            expectEstimateFailures = true;
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, a int, b text)");
            createIndex("CREATE INDEX ON %s (a) USING 'sai'");
            createIndex("CREATE INDEX ON %s (b) USING 'sai'");
            for (int i = 0; i < 100; i++)
                execute("INSERT INTO %s (pk, a, b) VALUES (?, ?, ?)", i, i, "b" + i);
            flush();

            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            ChunkCache.instance.clear();
            storage.failReadsWhen((kind, bytes) -> "SAI Meta.db".equals(kind));
            try
            {
                assertThat(execute("SELECT pk FROM %s WHERE a < 10").size()).isEqualTo(10);
                long failures = estimateFailures(getCurrentColumnFamilyStore());
                assertThat(failures).isPositive();
                assertThat(execute("SELECT pk FROM %s WHERE b IN ('b1', 'b2', 'b3')").size()).isEqualTo(3);
                assertThat(estimateFailures(getCurrentColumnFamilyStore())).isGreaterThan(failures);
            }
            finally
            {
                storage.failReadsWhen(null);
            }
        }

        private StorageReads.Recording readsOfPlan(String query, boolean useTermStatistics) throws Exception
        {
            return readsOfPlan(query + " WITH optimizer_options = {'use_term_statistics': '" + useTermStatistics + "'}");
        }

        private StorageReads.Recording readsOfPlan(String query) throws Exception
        {
            return readsOfPlan(parseReadCommand(query));
        }

        static StorageReads.Recording readsOfPlan(ReadCommand command) throws Exception
        {
            StorageAttachedIndexQueryPlan plan = (StorageAttachedIndexQueryPlan) command.indexQueryPlan();
            return slowReadsOf(() -> {
                StorageAttachedIndexSearcher searcher = plan.searcherFor(command);
                try
                {
                    return searcher.buildPlan();
                }
                finally
                {
                    searcher.abort();
                }
            });
        }

        /**
         * @return the reads of a search, which take so long that those which wait for each other can be told from others
         */
        static StorageReads.Recording slowReadsOf(Callable<?> search) throws Exception
        {
            NetworkFileSystem storage = NetworkStorageProvider.fileSystem();
            storage.setReadTime(NetworkFileSystem.Layer.SLOW, 100, TimeUnit.MILLISECONDS);
            try
            {
                return NetworkStorageProvider.readsOf(search);
            }
            finally
            {
                storage.setReadTime(NetworkFileSystem.Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            }
        }
    }
}
