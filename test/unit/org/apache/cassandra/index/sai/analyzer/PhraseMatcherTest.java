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

package org.apache.cassandra.index.sai.analyzer;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class PhraseMatcherTest
{
    @Test
    public void testRandomPositions()
    {
        Random random = new Random(173);
        for (int trial = 0; trial < 5000; trial++)
        {
            List<String> words = new ArrayList<>();
            for (int i = 1 + random.nextInt(10); i > 0; i--)
                words.add(String.valueOf((char) ('a' + random.nextInt(3))));
            List<String> phrase = new ArrayList<>();
            for (int i = 2 + random.nextInt(4); i > 0; i--)
            {
                if (!phrase.isEmpty() && random.nextBoolean())
                    phrase.add(null);
                phrase.add(words.get(random.nextInt(words.size())));
            }

            List<String> terms = new ArrayList<>();
            for (String word : phrase)
                if (word != null && !terms.contains(word))
                    terms.add(word);
            int[][] positions = new int[terms.size()][];
            int[][] oversized = new int[terms.size()][];
            int[] counts = new int[terms.size()];
            for (int i = 0; i < terms.size(); i++)
            {
                String term = terms.get(i);
                positions[i] = IntStream.range(0, words.size()).filter(j -> term.equals(words.get(j))).toArray();
                counts[i] = positions[i].length;
                oversized[i] = Arrays.copyOf(positions[i], positions[i].length + 5);
                Arrays.fill(oversized[i], positions[i].length, oversized[i].length, 0);
            }
            for (int slop = 0; slop <= 3; slop++)
            {
                PhraseMatcher matcher = new PhraseMatcher(slop);
                for (int i = 0; i < phrase.size(); i++)
                    if (phrase.get(i) != null)
                        matcher.add(terms.indexOf(phrase.get(i)), i);
                boolean expected = PhraseModel.contains(words, phrase, slop);
                assertEquals(phrase + " with slop " + slop + " in " + words, expected, matcher.matches(positions));
                assertEquals(phrase + " reusable buffer with slop " + slop + " in " + words, expected, matcher.matches(oversized, counts));
            }
        }
    }

    @Test
    public void testReusableBufferZeroCount()
    {
        PhraseMatcher matcher = new PhraseMatcher(1);
        matcher.add(0, 0);
        matcher.add(1, 1);
        assertFalse(matcher.matches(new int[][]{ { 1, 2 }, { 2, 3 } }, new int[]{ 2, 0 }));
        assertFalse(matcher.matches(new int[][]{ { 1, 2 }, { 2, 3 } }, new int[]{ 0, 2 }));
        assertTrue(matcher.matches(new int[][]{ { 1, 99, 100 }, { 2, 0, 0 } }, new int[]{ 1, 1 }));
    }

    @Test
    public void testMultiValueGap256Boundary()
    {
        // Adjacent elements separated by gap 256 (elem0 ends at position 10, elem1 starts at 266).
        int[][] acrossBoundary = new int[][]{ { 10 }, { 10 + PhraseMatcher.MULTI_VALUE_POSITION_GAP } };

        // phraseSpan = 1 and slop = 254 gives 255 < 256 so it cannot cross the boundary.
        PhraseMatcher below = new PhraseMatcher(254);
        below.add(0, 0);
        below.add(1, 1);
        assertEquals(1, below.phraseSpan());
        assertFalse(below.exceedsMultiValueGap());
        assertFalse(below.matches(acrossBoundary));

        // phraseSpan = 1 and slop = 255 gives 256 >= 256 so it crosses the boundary and needs fallback.
        PhraseMatcher atBoundary = new PhraseMatcher(255);
        atBoundary.add(0, 0);
        atBoundary.add(1, 1);
        assertTrue(atBoundary.exceedsMultiValueGap());
        assertTrue(atBoundary.matches(acrossBoundary));

        // Wider phrase span (phraseSpan = 5) with slop = 250 (< 256) vs slop = 251 (>= 256).
        PhraseMatcher wideBelow = new PhraseMatcher(250);
        wideBelow.add(0, 0);
        wideBelow.add(1, 5);
        assertEquals(5, wideBelow.phraseSpan());
        assertFalse(wideBelow.exceedsMultiValueGap());
        assertFalse(wideBelow.matches(acrossBoundary));

        PhraseMatcher wideAt = new PhraseMatcher(251);
        wideAt.add(0, 0);
        wideAt.add(1, 5);
        assertTrue(wideAt.exceedsMultiValueGap());
        assertTrue(wideAt.matches(acrossBoundary));
    }
}
