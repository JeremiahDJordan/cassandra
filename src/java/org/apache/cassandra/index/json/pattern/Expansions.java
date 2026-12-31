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

package org.apache.cassandra.index.json.pattern;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.function.IntPredicate;

import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.LucenePriorityQueue;

/**
 * The words that match a pattern, the best ones first: those with the fewest edits, then those that most documents have, then in the order of their bytes.
 */
public final class Expansions
{
    public static final class Expansion implements Comparable<Expansion>
    {
        /** In UTF-8. */
        public final byte[] word;
        /** The number of edits, 0 for a pattern with wildcards. */
        public final int distance;
        /** In all sources. */
        public final long documents;

        public Expansion(byte[] word, int distance, long documents)
        {
            this.word = word;
            this.distance = distance;
            this.documents = documents;
        }

        @Override
        public int compareTo(Expansion other)
        {
            return compare(word, distance, documents, other);
        }
    }

    /** So many words are read one after the other before a search for the next one that can match. */
    private static final int WORDS_BEFORE_SEEK = 8;

    private Expansions()
    {
    }

    /**
     * Looks at all words that match, so the result is the same however the documents are spread over the sources.
     *
     * @param limit how many words to return at most, each with the documents that {@link Words#documentsCounted count}, and none without any
     */
    public static List<Expansion> best(StringPattern pattern, List<? extends Words> sources, int limit) throws IOException
    {
        if (limit <= 0)
            return Collections.emptyList();

        PriorityQueue<Matches> queue = new PriorityQueue<>(Math.max(1, sources.size()));
        for (Words source : sources)
        {
            Matches matches = new Matches(pattern, source);
            if (matches.start())
                queue.add(matches);
        }

        boolean unbounded = limit == Integer.MAX_VALUE;
        List<Expansion> all = unbounded ? new ArrayList<>() : null;
        // worst first so top() is the bound to beat
        LucenePriorityQueue<Expansion> best = unbounded ? null : new LucenePriorityQueue<>(limit, Comparator.reverseOrder());
        List<Matches> withWord = new ArrayList<>(sources.size());
        while (!queue.isEmpty())
        {
            byte[] word = queue.peek().word;
            int distance = pattern.distance(word);
            long most = 0;
            withWord.clear();
            while (!queue.isEmpty() && Arrays.equals(queue.peek().word, word))
            {
                Matches matches = queue.poll();
                most += matches.words.documents();
                withWord.add(matches);
            }
            if (unbounded || best.size() < limit || compare(word, distance, most, best.top()) < 0)
            {
                for (Matches matches : withWord)
                    matches.words.askForCount();
                long documents = 0;
                for (Matches matches : withWord)
                    documents += matches.words.documentsCounted();
                if (documents > 0)
                {
                    Expansion expansion = new Expansion(word, distance, documents);
                    if (unbounded)
                        all.add(expansion);
                    else
                        best.insertWithOverflow(expansion);
                }
            }
            for (Matches matches : withWord)
            {
                if (matches.next())
                    queue.add(matches);
            }
        }
        if (unbounded)
        {
            Collections.sort(all);
            return all;
        }
        int size = best.size();
        Expansion[] result = new Expansion[size];
        for (int i = size - 1; i >= 0; i--)
            result[i] = best.pop();
        return Arrays.asList(result);
    }

    private static int compare(byte[] word, int distance, long documents, Expansion other)
    {
        if (distance != other.distance)
            return Integer.compare(distance, other.distance);
        if (documents != other.documents)
            return Long.compare(other.documents, documents);
        return Arrays.compareUnsigned(word, other.word);
    }

    /**
     * @return the documents of all words that match together, more than once for one that has several of them
     */
    public static long documents(StringPattern pattern, Words source) throws IOException
    {
        long[] documents = new long[1];
        forEach(pattern, source, () -> {
            documents[0] += source.documents();
            return true;
        });
        return documents[0];
    }

    public interface Visitor
    {
        /**
         * @return whether to go on to the next word
         */
        boolean visit() throws IOException;
    }

    /**
     * Moves the source to each word that matches, one after the other.
     */
    public static void forEach(StringPattern pattern, Words source, Visitor visitor) throws IOException
    {
        Matches matches = new Matches(pattern, source);
        for (boolean hasMatch = matches.start(); hasMatch && visitor.visit(); hasMatch = matches.next());
    }

    /**
     * The words of one source that match.
     */
    private static final class Matches implements Comparable<Matches>
    {
        private static final IntPredicate ALWAYS_CONTINUE = steps -> true;

        private final StringPattern pattern;
        private final Words words;
        private final boolean directWalk;
        private byte[] word;
        private byte[] scratch = new byte[64];

        private Matches(StringPattern pattern, Words words)
        {
            this.pattern = pattern;
            this.words = words;
            this.directWalk = words.supportsPatternWalk(pattern);
        }

        private boolean start() throws IOException
        {
            if (directWalk)
            {
                if (!words.startMatching(pattern, ALWAYS_CONTINUE))
                    return false;
                word = ByteBufferUtil.getArray(words.word());
                return true;
            }
            return words.seek(ByteBuffer.wrap(pattern.prefix())) && findMatch();
        }

        private boolean next() throws IOException
        {
            if (directWalk)
            {
                if (!words.nextMatch(ALWAYS_CONTINUE))
                    return false;
                word = ByteBufferUtil.getArray(words.word());
                return true;
            }
            return words.next() && findMatch();
        }

        private boolean findMatch() throws IOException
        {
            while (true)
            {
                ByteBuffer current = words.word();
                int pos = current.position();
                int length = current.remaining();
                int state = pattern.start();
                for (int i = 0; i < length && state != StringPattern.NONE; i++)
                    state = pattern.step(state, current.get(pos + i));
                if (state == StringPattern.NONE)
                {
                    if (scratch.length < length)
                        scratch = new byte[length];
                    for (int i = 0; i < length; i++)
                        scratch[i] = current.get(pos + i);
                    byte[] next = pattern.next(scratch, length);
                    if (next == null || !moveTo(ByteBuffer.wrap(next)))
                        return false;
                }
                else if (pattern.isMatch(state))
                {
                    word = ByteBufferUtil.getArray(current);
                    return true;
                }
                else if (!words.next())
                    return false;
            }
        }

        private boolean moveTo(ByteBuffer from) throws IOException
        {
            for (int i = 0; i < WORDS_BEFORE_SEEK; i++)
            {
                if (!words.next())
                    return false;
                if (ByteBufferUtil.compareUnsigned(words.word(), from) >= 0)
                    return true;
            }
            return words.seek(from);
        }

        @Override
        public int compareTo(Matches other)
        {
            return Arrays.compareUnsigned(word, other.word);
        }
    }
}
