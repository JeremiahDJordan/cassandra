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

package org.apache.cassandra.index.sai.geo;

import java.util.Random;
import java.util.concurrent.TimeUnit;

import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.filesystem.NetworkFileSystem.Layer;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PrefetchPoolUsage;
import org.apache.cassandra.io.util.Prefetches;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Runs {@link GeoIndexTest} on storage that is read through the chunk cache without mmap.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class GeoIndexNetworkStorageTest
{
    public static class WithServer extends GeoIndexTest
    {
        private static final String CIRCLE = "SELECT k FROM %s WHERE GEO_DISTANCE(loc, 'POINT(4.5 52.5)') < 25000 LIMIT 1";

        @Test
        public void testLoadsPagesTogether() throws Throwable
        {
            createPlaces();
            NetworkStorageProvider.fileSystem().setReadTime(Layer.SLOW, 5, TimeUnit.MILLISECONDS);
            try
            {
                StorageReads.Recording reads = NetworkStorageProvider.readsOf(() -> {
                    assertThat(execute(CIRCLE).size()).isEqualTo(1);
                    return null;
                });
                assertThat(reads.loadedBytes()).as(reads.toString()).isGreaterThan(20 * PageAware.PAGE_SIZE);
                // with those of the row
                assertThat(reads.inSequence()).as(reads.toString()).isLessThan(15);
            }
            finally
            {
                NetworkStorageProvider.fileSystem().setReadTime(Layer.SLOW, 0, TimeUnit.MILLISECONDS);
            }
        }

        @Test
        public void testFailedSearchGivesBackWhatItAskedFor() throws Throwable
        {
            createPlaces();
            Injections.inject(newFailureOnEntry("fail_start", Prefetches.class, "start", RuntimeException.class));
            try
            {
                assertThatThrownBy(() -> execute(CIRCLE)).isInstanceOf(ReadFailureException.class);
            }
            finally
            {
                Injections.deleteAll();
            }
            waitForAssert(() -> assertThat(PrefetchPoolUsage.inFlight()).isZero());
        }

        private void createPlaces() throws Throwable
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType')");
            disableCompaction();
            createGeoIndex("");
            Random random = new Random(4);
            for (int i = 0; i < 20_000; i++)
                execute("INSERT INTO %s (k, loc) VALUES (?, ?)", i, GeoUtils.toPoint(4 + random.nextDouble(), 52 + random.nextDouble()));
            flush();
        }
    }
}
