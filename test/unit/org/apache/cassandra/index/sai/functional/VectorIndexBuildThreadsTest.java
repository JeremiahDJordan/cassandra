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

package org.apache.cassandra.index.sai.functional;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.service.StorageService;

import static org.apache.cassandra.index.sai.functional.IndexBuildThreadsTest.runningIndexBuilds;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class VectorIndexBuildThreadsTest extends SAITester
{
    private static final String CREATE_INDEX = "CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'";

    @After
    public void removeThroughputLimit()
    {
        StorageService.instance.setIndexBuildThroughputMebibytesPerSec(0);
    }

    @Test
    public void testParallelBuilds()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>, data blob) WITH compression = {'enabled': false}");
        disableCompaction();
        for (int k = 0; k < 512; k++)
        {
            execute("INSERT INTO %s (k, v, data) VALUES (?, ?, ?)", k, vector(new float[]{ 1, k }), ByteBuffer.allocate(16 << 10));
            if (k % 128 == 127)
                flush();
        }

        // more builders by default don't build a vector index with more than 2 threads
        assertTrue(StorageService.instance.getConcurrentIndexBuilders() >= 4);
        assertRunningBuilds(2);

        StorageService.instance.setConcurrentIndexBuilders(4);
        assertRunningBuilds(4);
    }

    private void assertRunningBuilds(int expected)
    {
        // the limit keeps the builds running while they are counted
        StorageService.instance.setIndexBuildThroughputMebibytesPerSec(1);
        String index = createIndexAsync(CREATE_INDEX);
        waitForAssert(() -> assertEquals(expected, runningIndexBuilds()));
        Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);
        assertEquals(expected, runningIndexBuilds());

        StorageService.instance.setIndexBuildThroughputMebibytesPerSec(0);
        waitForIndexQueryable(index);
        dropIndex("DROP INDEX %s." + index);
    }
}
