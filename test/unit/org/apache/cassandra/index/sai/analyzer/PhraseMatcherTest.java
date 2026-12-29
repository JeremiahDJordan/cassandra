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
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

import org.junit.Test;

import static org.junit.Assert.assertEquals;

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
            for (int i = 0; i < terms.size(); i++)
            {
                String term = terms.get(i);
                positions[i] = IntStream.range(0, words.size()).filter(j -> term.equals(words.get(j))).toArray();
            }
            for (int slop = 0; slop <= 3; slop++)
            {
                PhraseMatcher matcher = new PhraseMatcher(slop);
                for (int i = 0; i < phrase.size(); i++)
                    if (phrase.get(i) != null)
                        matcher.add(terms.indexOf(phrase.get(i)), i);
                assertEquals(phrase + " with slop " + slop + " in " + words, PhraseModel.contains(words, phrase, slop), matcher.matches(positions));
            }
        }
    }
}
