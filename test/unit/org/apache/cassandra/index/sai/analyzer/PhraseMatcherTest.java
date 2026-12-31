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

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInvertState;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.CollectionStatistics;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.PhraseQuery;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermStatistics;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.store.ByteBuffersDirectory;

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
    public void testFrequencyAgainstLucene() throws Exception
    {
        Random random = new Random(326);
        List<String> vocabulary = List.of("river", "walk", "park");
        List<List<String>> texts = new ArrayList<>();
        try (ByteBuffersDirectory directory = new ByteBuffersDirectory();
             StandardAnalyzer analyzer = new StandardAnalyzer();
             IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig(analyzer)))
        {
            for (int i = 0; i < 100; i++)
            {
                List<String> words = new ArrayList<>();
                for (int n = 1 + random.nextInt(15); n > 0; n--)
                    words.add(vocabulary.get(random.nextInt(vocabulary.size())));
                texts.add(words);
                Document document = new Document();
                document.add(new TextField("text", String.join(" ", words), Field.Store.NO));
                writer.addDocument(document);
            }
            try (DirectoryReader reader = DirectoryReader.open(writer))
            {
                IndexSearcher searcher = new IndexSearcher(reader);
                searcher.setSimilarity(new Frequency());
                for (int trial = 0; trial < 200; trial++)
                {
                    int slop = random.nextInt(5);
                    PhraseMatcher matcher = new PhraseMatcher(slop);
                    PhraseQuery.Builder builder = new PhraseQuery.Builder().setSlop(slop);
                    List<String> terms = new ArrayList<>();
                    int offset = 0;
                    for (int n = 2 + random.nextInt(4); n > 0; n--)
                    {
                        String word = vocabulary.get(random.nextInt(vocabulary.size()));
                        if (!terms.contains(word))
                            terms.add(word);
                        matcher.add(terms.indexOf(word), offset);
                        builder.add(new Term("text", word), offset);
                        offset += 1 + random.nextInt(2);
                    }
                    PhraseQuery query = builder.build();
                    float[] expected = new float[texts.size()];
                    for (ScoreDoc hit : searcher.search(query, texts.size()).scoreDocs)
                        expected[hit.doc] = hit.score;
                    for (int i = 0; i < texts.size(); i++)
                    {
                        List<String> words = texts.get(i);
                        int[][] positions = new int[terms.size()][];
                        int[] counts = new int[terms.size()];
                        for (int j = 0; j < terms.size(); j++)
                        {
                            String term = terms.get(j);
                            positions[j] = IntStream.range(0, words.size()).filter(k -> term.equals(words.get(k))).toArray();
                            counts[j] = positions[j].length;
                        }
                        assertEquals(query + " in " + words, expected[i], matcher.frequency(positions, counts, false), 1e-6f);
                    }
                }
            }
        }
    }

    private static class Frequency extends Similarity
    {
        public long computeNorm(FieldInvertState state)
        {
            return 1;
        }

        public SimScorer scorer(float boost, CollectionStatistics collection, TermStatistics... terms)
        {
            return new SimScorer()
            {
                public float score(float frequency, long norm)
                {
                    return frequency;
                }
            };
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
