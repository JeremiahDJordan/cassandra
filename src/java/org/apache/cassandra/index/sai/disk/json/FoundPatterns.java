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

package org.apache.cassandra.index.sai.disk.json;

import java.nio.ByteBuffer;
import java.util.Objects;
import javax.annotation.Nullable;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import org.apache.cassandra.index.json.pattern.StringPattern;

/**
 * What walks over the keys of segments have found. A query looks for the same pattern again for each of its pages and token ranges.
 */
final class FoundPatterns
{
    private static final long MAX_BYTES = Runtime.getRuntime().maxMemory() / 256;
    private static final int BYTES_OF_ENTRY = 256;

    private static final Cache<Key, PatternMatches.Found> FOUND = Caffeine.newBuilder()
                                                                          .maximumWeight(MAX_BYTES)
                                                                          .<Key, PatternMatches.Found>weigher((key, found) -> (int) Math.min(Integer.MAX_VALUE, BYTES_OF_ENTRY + found.bytes()))
                                                                          .build();

    private FoundPatterns()
    {
    }

    @Nullable
    static PatternMatches.Found get(SegmentReader segment, StringPattern pattern, byte[] prefix)
    {
        return FOUND.getIfPresent(new Key(segment.id(), pattern, prefix));
    }

    static void put(SegmentReader segment, StringPattern pattern, byte[] prefix, PatternMatches.Found found)
    {
        FOUND.put(new Key(segment.id(), pattern, prefix), found);
    }

    private static final class Key
    {
        private final long segment;
        private final StringPattern pattern;
        private final ByteBuffer prefix;

        private Key(long segment, StringPattern pattern, byte[] prefix)
        {
            this.segment = segment;
            this.pattern = pattern;
            this.prefix = ByteBuffer.wrap(prefix);
        }

        @Override
        public boolean equals(Object o)
        {
            if (!(o instanceof Key))
                return false;
            Key other = (Key) o;
            return segment == other.segment && pattern.equals(other.pattern) && prefix.equals(other.prefix);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(segment, pattern, prefix);
        }
    }
}
