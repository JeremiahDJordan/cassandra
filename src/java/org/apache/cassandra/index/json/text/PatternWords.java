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

package org.apache.cassandra.index.json.text;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.pattern.Words;

/**
 * The words that match the patterns of a search, found in several segments at the same time before the statistics go through them in their order.
 */
public final class PatternWords
{
    /** That are held for all segments together. The statistics look for the others themselves. */
    @VisibleForTesting
    static volatile int maxWords = 1 << 16;
    private static final int STEPS_AT_ONCE = 1 << 12;

    private final Map<List<Object>, Walk> walks = new HashMap<>();
    private final AtomicInteger words = new AtomicInteger();

    private PatternWords()
    {
    }

    /**
     * @param limit that several threads can use
     */
    public static PatternWords find(TextQuery query, List<TextSegment> segments, SearchLimit limit) throws IOException
    {
        PatternWords found = new PatternWords();
        for (TextQuery.Word word : query.words())
        {
            StringPattern pattern = word.pattern();
            if (pattern == null || pattern.isPrefix() || pattern.isOneString() || pattern.liveTable() == null)
                continue;
            for (int i = 0; i < query.pathCount(); i++)
            {
                for (int j = 0; word.isAt(i) && j < segments.size(); j++)
                    found.walks.put(key(segments.get(j), query.path(i), pattern), found.new Walk(segments.get(j), query.path(i), pattern));
            }
        }
        List<Walk> longestFirst = new ArrayList<>(found.walks.values());
        longestFirst.sort(Comparator.comparingInt(walk -> -walk.segment.rows()));
        SharedWalk.startOnWords(longestFirst, limit);
        return found;
    }

    private static List<Object> key(TextIndex index, int path, StringPattern pattern)
    {
        return List.of(index, path, pattern);
    }

    /**
     * @return all words at the path, or only those that match if these are known
     */
    Words wordList(TextIndex index, int path, StringPattern pattern) throws IOException
    {
        Walk walk = walks.get(key(index, path, pattern));
        return walk == null || walk.found == null ? index.wordList(path) : new FoundWords(walk.found);
    }

    private static final class Found
    {
        private byte[] bytes = new byte[256];
        private int[] ends = new int[16];
        private long[] documents = new long[16];
        /** Of the walk to each of the words from the one before, and from the last one to the end. */
        private long[] steps = new long[17];
        private int size;

        private void add(ByteBuffer word, long documentsOfWord, long stepsToWord)
        {
            if (size == ends.length)
            {
                ends = Arrays.copyOf(ends, 2 * size);
                documents = Arrays.copyOf(documents, 2 * size);
                steps = Arrays.copyOf(steps, 2 * size + 1);
            }
            int start = start(size);
            int end = start + word.remaining();
            if (end > bytes.length)
                bytes = Arrays.copyOf(bytes, Math.max(end, 2 * bytes.length));
            word.duplicate().get(bytes, start, word.remaining());
            ends[size] = end;
            documents[size] = documentsOfWord;
            steps[size++] = stepsToWord;
        }

        private int start(int i)
        {
            return i == 0 ? 0 : ends[i - 1];
        }
    }

    private final class Walk implements SharedWalk.Part
    {
        private final TextSegment segment;
        private final int path;
        private final StringPattern pattern;
        @Nullable
        private volatile Found found;

        private Walk(TextSegment segment, int path, StringPattern pattern)
        {
            this.segment = segment;
            this.path = path;
            this.pattern = pattern;
        }

        @Override
        public boolean isKnown()
        {
            return found != null;
        }

        @Override
        public void walk(SearchLimit limit) throws IOException
        {
            Found all = new Found();
            LimitedWords.Steps steps = new LimitedWords.Steps(limit, false);
            long[] sinceLast = new long[1];
            IntPredicate spendSteps = more -> {
                sinceLast[0] += more;
                steps.add(more);
                return true;
            };
            if (words.get() >= maxWords)
                return;
            Words list = segment.wordList(path);
            for (boolean hasMatch = list.startMatching(pattern, spendSteps); hasMatch; hasMatch = list.nextMatch(spendSteps))
            {
                if (words.incrementAndGet() > maxWords)
                    return;
                all.add(list.word(), list.documents(), sinceLast[0]);
                sinceLast[0] = 0;
            }
            all.steps[all.size] = sinceLast[0];
            steps.spend();
            found = all;
        }
    }

    /**
     * Goes through the words that were found and spends the steps of the walk.
     */
    private static final class FoundWords implements Words
    {
        private final Found found;
        private int next;

        private FoundWords(Found found)
        {
            this.found = found;
        }

        @Override
        public boolean supportsPatternWalk(StringPattern pattern)
        {
            return true;
        }

        @Override
        public boolean startMatching(StringPattern pattern, IntPredicate spendSteps)
        {
            next = 0;
            return nextMatch(spendSteps);
        }

        @Override
        public boolean nextMatch(IntPredicate spendSteps)
        {
            for (long left = found.steps[next]; left > 0; left -= STEPS_AT_ONCE)
            {
                if (!spendSteps.test((int) Math.min(left, STEPS_AT_ONCE)))
                    return false;
            }
            return next++ < found.size;
        }

        @Override
        public ByteBuffer word()
        {
            return ByteBuffer.wrap(found.bytes, found.start(next - 1), found.ends[next - 1] - found.start(next - 1));
        }

        @Override
        public long documents()
        {
            return found.documents[next - 1];
        }

        @Override
        public boolean seek(ByteBuffer from)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean next()
        {
            throw new UnsupportedOperationException();
        }
    }
}
