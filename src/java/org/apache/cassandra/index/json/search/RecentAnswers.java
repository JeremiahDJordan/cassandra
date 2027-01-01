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

package org.apache.cassandra.index.json.search;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import org.apache.cassandra.concurrent.ImmediateExecutor;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.search.StatisticsRequest.Question;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableId;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * What the nodes have answered to a coordinator a few seconds ago, so that a search that many clients make doesn't ask for
 * its counts each time. An old answer can change the order of the rows a little. It hides none, unless only some of the
 * words that match a pattern were chosen.
 */
final class RecentAnswers
{
    static final RecentAnswers instance = new RecentAnswers();

    /** Of an answer without words, with its key. */
    private static final int BYTES_OF_ENTRY = 500;

    static final class Key
    {
        private final TableId table;
        private final IndexMetadata index;
        private final Question question;
        /** What the answer depends on: the consistency level, and the query, or the token range and the filter, or the weights. */
        private final ByteBuffer content;

        Key(TableId table, IndexMetadata index, Question question, ByteBuffer content)
        {
            this.table = table;
            this.index = index;
            this.question = question;
            this.content = content;
        }

        @Override
        public boolean equals(Object other)
        {
            if (!(other instanceof Key))
                return false;
            Key that = (Key) other;
            return question == that.question && table.equals(that.table) && index.equals(that.index) && content.equals(that.content);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(table, index.name, question, content);
        }
    }

    private static final class Entry
    {
        private final StatisticsAnswer answer;
        private final long createdAt = approxTime.now();

        private Entry(StatisticsAnswer answer)
        {
            this.answer = answer;
        }
    }

    private final Cache<Key, Entry> entries = Caffeine.newBuilder()
                                                      .expireAfterWrite(1, TimeUnit.MINUTES)
                                                      .maximumWeight(DatabaseDescriptor.getJsonIndexWordCountsCacheSizeInMiB() << 20)
                                                      .weigher(RecentAnswers::bytes)
                                                      .executor(ImmediateExecutor.INSTANCE)
                                                      .build();

    private static int bytes(Key key, Entry entry)
    {
        long bytes = BYTES_OF_ENTRY + key.content.remaining();
        if (entry.answer.statistics != null)
            bytes += entry.answer.statistics.bytesOnHeap();
        if (entry.answer.words != null)
            bytes += entry.answer.words.bytesOnHeap();
        return (int) Math.min(Integer.MAX_VALUE, bytes);
    }

    static long validityNanos()
    {
        return TimeUnit.MILLISECONDS.toNanos(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS.getLong());
    }

    @Nullable
    StatisticsAnswer get(Key key)
    {
        Entry entry = entries.getIfPresent(key);
        return entry == null || approxTime.now() - entry.createdAt >= validityNanos() ? null : entry.answer;
    }

    /**
     * @param answer that isn't changed any more
     */
    void put(Key key, StatisticsAnswer answer)
    {
        if (validityNanos() > 0)
            entries.put(key, new Entry(answer));
    }
}
