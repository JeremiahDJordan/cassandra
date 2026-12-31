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

import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexQueryPlan;
import org.apache.cassandra.index.sai.plan.StorageAttachedIndexSearcher;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.storage.NetworkStorageProvider;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link FormatJALikeParityTest} on index files that are read through the chunk cache.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class FormatJALikeParityNetworkStorageTest
{
    public static class WithServer extends FormatJALikeParityTest
    {
        @Test
        public void testLikeContainsAvoidsFullDictionaryScanDuringPlanningAndDroppedExecution() throws Throwable
        {
            SAIUtil.setCurrentVersion(Version.JA);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, title text)");
            createIndex("CREATE CUSTOM INDEX tag_idx ON %s(tag) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX title_idx ON %s(title) USING 'StorageAttachedIndex'");

            String pad = "p".repeat(120);
            for (int i = 0; i < 2400; i++)
            {
                String tag = (i < 5) ? "rare_tag" : "tag_" + (i % 40);
                String title = (i % 4 == 0)
                               ? String.format("entry_%05d_commonword_%s", i, pad)
                               : String.format("entry_%05d_other_%s", i, pad);
                execute("INSERT INTO %s (pk, tag, title) VALUES (?, ?, ?)", i, tag, title);
            }
            flush();

            // Measure full dictionary TermsData reads for a single-predicate LIKE scan as a baseline.
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            StorageReads.Recording fullScanReads = NetworkStorageProvider.readsOf(() -> {
                execute("SELECT pk FROM %s WHERE title LIKE '%%commonword%%' " +
                        "WITH optimizer_options = {'use_term_statistics': 'false'}");
                return null;
            });
            long fullTermsReads = fullScanReads.reads().stream()
                                               .filter(r -> "SAI TermsData.db".equals(r.kind))
                                               .count();
            assertThat(fullTermsReads).isGreaterThan(20L);

            // Planning a single-leaf prefixless LIKE query must perform zero TermsData reads.
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            ReadCommand singleCmd = parseReadCommand("SELECT pk FROM %s WHERE title LIKE '%%commonword%%' LIMIT 20 " +
                                                     "WITH optimizer_options = {'use_term_statistics': 'false'}");
            StorageAttachedIndexQueryPlan queryPlan = (StorageAttachedIndexQueryPlan) singleCmd.indexQueryPlan();
            assertThat(queryPlan).isNotNull();
            StorageReads.Recording planOnlyReads = NetworkStorageProvider.readsOf(() -> {
                StorageAttachedIndexSearcher searcher = queryPlan.searcherFor(singleCmd);
                try
                {
                    assertThat(searcher.buildPlan()).isNotNull();
                }
                finally
                {
                    searcher.abort();
                }
                return null;
            });
            long planOnlyTermsReads = planOnlyReads.reads().stream()
                                                   .filter(r -> "SAI TermsData.db".equals(r.kind))
                                                   .count();
            assertThat(planOnlyTermsReads).isZero();

            // Multi-predicate query with a selective sibling samples only a few blocks during planning,
            // drops title_idx, and completes with far fewer TermsData reads than a full dictionary scan.
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            StorageReads.Recording selectiveReads = NetworkStorageProvider.readsOf(() -> {
                assertRowsIgnoringOrder(execute("SELECT pk FROM %s WHERE tag = 'rare_tag' AND title LIKE '%%commonword%%' LIMIT 20 " +
                                                "WITH optimizer_options = {'use_term_statistics': 'false'}"),
                                        row(0), row(4));
                return null;
            });
            long selectiveTermsReads = selectiveReads.reads().stream()
                                                     .filter(r -> "SAI TermsData.db".equals(r.kind))
                                                     .count();
            assertThat(selectiveTermsReads).isLessThan(fullTermsReads / 2);

            // With use_term_statistics=true, planning uses the histograms and does not read TermsData.
            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            ReadCommand statsCmd = parseReadCommand("SELECT pk FROM %s WHERE tag = 'rare_tag' AND title LIKE '%%commonword%%' LIMIT 20 " +
                                                    "WITH optimizer_options = {'use_term_statistics': 'true'}");
            StorageAttachedIndexQueryPlan statsPlan = (StorageAttachedIndexQueryPlan) statsCmd.indexQueryPlan();
            assertThat(statsPlan).isNotNull();
            StorageReads.Recording statsPlanReads = NetworkStorageProvider.readsOf(() -> {
                StorageAttachedIndexSearcher searcher = statsPlan.searcherFor(statsCmd);
                try
                {
                    assertThat(searcher.buildPlan()).isNotNull();
                }
                finally
                {
                    searcher.abort();
                }
                return null;
            });
            long statsTermsReads = statsPlanReads.reads().stream()
                                                 .filter(r -> "SAI TermsData.db".equals(r.kind))
                                                 .count();
            assertThat(statsTermsReads).isZero();
        }

        @Test
        public void testGaAndMixedPlanningReadsOnlyTermsDistributions() throws Throwable
        {
            SAIUtil.setCurrentVersion(Version.GA);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, title text)");
            disableCompaction();
            createIndex("CREATE CUSTOM INDEX tag_idx ON %s(tag) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX title_idx ON %s(title) USING 'StorageAttachedIndex'");

            for (int i = 0; i < 200; i++)
                execute("INSERT INTO %s (pk, tag, title) VALUES (?, ?, ?)", i, i < 3 ? "rare_tag" : "tag_" + (i % 10), "ga_title_" + i);
            flush();

            SAIUtil.setCurrentVersion(Version.JA);
            for (int i = 200; i < 400; i++)
                execute("INSERT INTO %s (pk, tag, title) VALUES (?, ?, ?)", i, "tag_" + (i % 10), "ja_title_" + i);
            flush();

            if (ChunkCache.instance != null)
                ChunkCache.instance.clear();
            ReadCommand cmd = parseReadCommand("SELECT pk FROM %s WHERE tag = 'rare_tag' AND title LIKE '%%title%%' LIMIT 20 " +
                                               "WITH optimizer_options = {'use_term_statistics': 'true'}");
            StorageAttachedIndexQueryPlan queryPlan = (StorageAttachedIndexQueryPlan) cmd.indexQueryPlan();
            assertThat(queryPlan).isNotNull();
            StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> {
                StorageAttachedIndexSearcher searcher = queryPlan.searcherFor(cmd);
                try
                {
                    assertThat(searcher.buildPlan()).isNotNull();
                }
                finally
                {
                    searcher.abort();
                }
                return null;
            });
            assertThat(reads.countBy(read -> read.kind)).containsOnlyKeys("SAI Meta.db");
            assertThat(reads.requests(StorageReads.Request.LENGTH)).isZero();
            assertThat(reads.requests(StorageReads.Request.EXISTS)).isZero();
        }
    }
}
