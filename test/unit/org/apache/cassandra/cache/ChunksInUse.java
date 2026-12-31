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

package org.apache.cassandra.cache;

import org.apache.cassandra.utils.memory.BufferPools;
import org.awaitility.Awaitility;

import static org.junit.Assert.assertEquals;

public final class ChunksInUse
{
    private ChunksInUse()
    {
    }

    /**
     * Whoever has read a chunk through the cache has given it back.
     */
    public static void assertNone()
    {
        if (ChunkCache.instance == null)
            return;
        Awaitility.await().untilAsserted(() -> {
            // a load that has begun can still put its chunk there
            ChunkCache.instance.clear();
            assertEquals(0, BufferPools.forChunkCache().usedSizeInBytes());
        });
    }
}
