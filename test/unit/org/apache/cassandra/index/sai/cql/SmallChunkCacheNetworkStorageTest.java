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
import java.util.Random;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v10.dict.V10StringLeafBlock;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Searches of indexes that are larger than the chunk cache.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class SmallChunkCacheNetworkStorageTest
{
    public static class WithServer extends SAITester
    {
        private StorageCompatibilityMode savedMode;

        @BeforeClass
        public static void setUpClass()
        {
            DatabaseDescriptor.daemonInitialization();
            DatabaseDescriptor.getRawConfig().file_cache_size = new DataStorageSpec.IntMebibytesBound(ChunkCache.RESERVED_POOL_SPACE_IN_MiB + 2);
            SAITester.setUpClass();
        }

        @Before
        public void setupJA()
        {
            savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
            DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
            SAIUtil.setCurrentVersion(Version.JA);
        }

        @After
        public void restoreDefaults()
        {
            SAIUtil.resetCurrentVersion();
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        }

        @Test
        public void testPagesLoadedAheadAreReadBeforeTheyAreEvicted() throws Throwable
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
            createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            Random random = new Random(11);
            for (int i = 0; i < 30000; i++)
            {
                StringBuilder value = new StringBuilder();
                for (int length = 0; length < 150; length++)
                    value.append((char) ('a' + random.nextInt(20)));
                execute("INSERT INTO %s (pk, v) VALUES (?, ?)", i, value.toString());
            }
            flush();

            // the storage is faster than the search
            Injections.inject(Injections.newCustom("slow_search")
                                        .add(newInvokePoint().onClass(V10StringLeafBlock.class).onMethod("scanLiteralContains").atEntry())
                                        .add(newActionBuilder().actions().doAction("Thread.sleep(1L)"))
                                        .build());
            ChunkCache.instance.clear();
            StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> execute("SELECT pk FROM %s WHERE v LIKE '%%zz%%'"));
            assertThat(reads.loadedBytes()).isGreaterThan(ChunkCache.instance.capacity());
            List<StorageReads.Read> termsReads = reads.reads().stream().filter(read -> "SAI TermsData.db".equals(read.kind)).collect(Collectors.toList());
            long termsBytes = termsReads.stream().mapToLong(read -> read.bytes).sum();
            // the search reads a page itself if its load hasn't begun yet, so a few are read twice
            assertThat(termsBytes).isLessThan(reads.loadedBytes() * 5 / 4);
            // the loading ahead goes on to the end, with several pages in a read
            assertThat(termsReads.size()).isLessThan((int) (termsBytes / PageAware.PAGE_SIZE / 2));
        }
    }
}
