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
import java.util.function.IntPredicate;
import javax.annotation.Nullable;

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

        Queue queue = new Queue(sources.size());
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
            byte[] word = queue.first().word;
            int distance = pattern.distance(word);
            long most = 0;
            withWord.clear();
            queue.addFirst(withWord);
            for (Matches matches : withWord)
                most += matches.words.documents();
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
            queue.moveFirst(withWord);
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
     * The sources in the order of their words. Most words are in one source, which then only moves to its new place.
     */
    private static final class Queue
    {
        private final Matches[] heap;
        private int size;

        private Queue(int sources)
        {
            heap = new Matches[sources];
        }

        private boolean isEmpty()
        {
            return size == 0;
        }

        private Matches first()
        {
            return heap[0];
        }

        private void add(Matches matches)
        {
            int place = size++;
            while (place > 0 && matches.compareTo(heap[(place - 1) / 2]) < 0)
            {
                heap[place] = heap[(place - 1) / 2];
                place = (place - 1) / 2;
            }
            heap[place] = matches;
        }

        /**
         * @param all gets every source with the first word. All but one of them are taken out
         */
        private void addFirst(List<Matches> all)
        {
            Matches first = heap[0];
            all.add(first);
            while (hasFirstWord(1) || hasFirstWord(2))
            {
                int place = hasFirstWord(1) ? 1 : 2;
                all.add(heap[place]);
                Matches last = heap[--size];
                if (place < size)
                    moveDown(place, last);
            }
        }

        private boolean hasFirstWord(int place)
        {
            return place < size && heap[place].compareTo(heap[0]) == 0;
        }

        /**
         * Moves each source to its next word.
         */
        private void moveFirst(List<Matches> all) throws IOException
        {
            Matches first = all.get(0);
            if (first.next())
                moveDown(0, first);
            else if (--size > 0)
                moveDown(0, heap[size]);
            for (int i = 1; i < all.size(); i++)
            {
                if (all.get(i).next())
                    add(all.get(i));
            }
        }

        private void moveDown(int place, Matches matches)
        {
            for (int child = 2 * place + 1; child < size; child = 2 * place + 1)
            {
                if (child + 1 < size && heap[child + 1].compareTo(heap[child]) < 0)
                    child++;
                if (matches.compareTo(heap[child]) <= 0)
                    break;
                heap[place] = heap[child];
                place = child;
            }
            heap[place] = matches;
        }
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
        /** With which all words that match begin, and no others, or {@code null}. */
        @Nullable
        private final byte[] prefix;
        private byte[] word;
        /** Its first bytes, which tell the order of most words. */
        private long start;
        private byte[] scratch = new byte[64];

        private Matches(StringPattern pattern, Words words)
        {
            this.pattern = pattern;
            this.words = words;
            this.directWalk = words.supportsPatternWalk(pattern);
            this.prefix = pattern.isPrefix() ? pattern.prefix() : null;
        }

        private boolean start() throws IOException
        {
            if (directWalk)
            {
                if (!words.startMatching(pattern, ALWAYS_CONTINUE))
                    return false;
                setWord(words.word());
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
                setWord(words.word());
                return true;
            }
            return words.next() && findMatch();
        }

        private boolean findMatch() throws IOException
        {
            if (prefix != null)
            {
                // the words are in order and the first one isn't before the prefix
                ByteBuffer current = words.word();
                if (!beginsWithPrefix(current))
                    return false;
                setWord(current);
                return true;
            }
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
                    setWord(current);
                    return true;
                }
                else if (!words.next())
                    return false;
            }
        }

        private boolean beginsWithPrefix(ByteBuffer current)
        {
            if (current.remaining() < prefix.length)
                return false;
            for (int i = 0; i < prefix.length; i++)
            {
                if (current.get(current.position() + i) != prefix[i])
                    return false;
            }
            return true;
        }

        private void setWord(ByteBuffer current)
        {
            word = ByteBufferUtil.getArray(current);
            long bytes = 0;
            for (int i = 0; i < Long.BYTES; i++)
                bytes = bytes << Byte.SIZE | (i < word.length ? word[i] & 0xFF : 0);
            start = bytes;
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
            return start != other.start ? Long.compareUnsigned(start, other.start) : Arrays.compareUnsigned(word, other.word);
        }
    }
}
