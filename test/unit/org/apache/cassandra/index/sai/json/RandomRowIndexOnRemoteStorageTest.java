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

import java.util.Random;

import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.io.storage.NetworkStorageProvider;

/**
 * As {@link JsonIndexOnRemoteStorageTest}. The other test maps its files, so it never waits for a page.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class RandomRowIndexOnRemoteStorageTest
{
    public static class WithServer extends RandomRowIndexTest
    {
        @Override
        protected void prepareSearch(Random random)
        {
            // few rows need few pages, which would all be there after the first search
            if (random.nextInt(3) == 0)
                ChunkCache.instance.clear();
        }
    }
}
