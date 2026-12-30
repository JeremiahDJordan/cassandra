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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.IntStream;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.assertj.core.api.Assertions.assertThat;

public class PartialTextTest
{
    private static final SearchLimit UNLIMITED = steps -> {};
    private static final TextPaths PATHS = Texts.paths("whitespace", "title", "body");

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.clientInitialization();
    }

    /**
     * The counts are those of the chosen rows alone, on disk and in memory, however they are spread over the segments.
     */
    @Test
    public void testCountsOfSomeRows() throws Exception
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int i = 0; i < 20; i++)
        {
            List<PartialText> parts = new ArrayList<>();
            List<TextDocument> chosen = new ArrayList<>();
            List<TextSegment> opened = new ArrayList<>();
            int words = random.nextBoolean() ? 60 : 3000;
            try
            {
                for (int segment = random.nextInt(4); segment >= 0; segment--)
                {
                    int rows = 1 + random.nextInt(random.nextBoolean() ? 100 : 3000);
                    List<TextDocument> documents = new ArrayList<>();
                    for (int row = 0; row < rows; row++)
                        documents.add(random.nextInt(10) == 0 ? null : Texts.document(PATHS, document(random, words)));
                    int[] some = someRows(random, rows);
                    IntStream.of(some).forEach(row -> chosen.add(documents.get(row)));
                    parts.add(new PartialText(random.nextBoolean() ? onDisk(documents, opened) : inMemory(documents), some, UNLIMITED));
                }
                for (String text : List.of("w1", "w1 w22 none", "w", "w2", "nothing"))
                {
                    for (int maxEdits = 0; maxEdits < 2; maxEdits++)
                    {
                        Integer maxExpansions = random.nextBoolean() ? null : 1 + random.nextInt(50);
                        TextQuery query = PATHS.query(text, Map.of("title", 2f, "body", 1f), new TextQuery.Options(false, maxEdits, 0, true, maxExpansions));
                        TextStatistics expected = TextStatistics.of(query, List.of(new Texts.CountedWords(chosen)), UNLIMITED);
                        assertThat(counts(query, TextStatistics.of(query, parts, UNLIMITED))).as("seed " + seed + ", round " + i + ", " + text + ", " + maxEdits + " edits")
                                                                                             .isEqualTo(counts(query, expected));
                    }
                }
            }
            finally
            {
                for (TextSegment segment : opened)
                    segment.close();
            }
        }
    }

    /**
     * The best words of one path are looked up at the other one, whose own best words are others. The lookups and the rows that are counted for them have the limits of the walk.
     */
    @Test
    public void testLimitsOfLookupsAtOtherPaths() throws Exception
    {
        List<TextDocument> documents = new ArrayList<>();
        for (int row = 0; row < 3000; row++)
        {
            String inTitle = " coa" + row % 80;
            documents.add(Texts.document(PATHS, "{\"title\": \"x" + inTitle + "\", \"body\": \"cob" + row % 81 + (row % 2 == 0 ? inTitle : "") + "\"}"));
        }
        List<TextSegment> opened = new ArrayList<>();
        try
        {
            for (RowText text : List.of(onDisk(documents, opened), inMemory(documents)))
            {
                List<PartialText> parts = List.of(new PartialText(text, IntStream.range(0, documents.size()).toArray(), UNLIMITED));
                TextQuery query = query(false);
                Limits ofWalk = new Limits(Long.MAX_VALUE, Long.MAX_VALUE);
                assertThat(TextStatistics.of(query(true), parts, ofWalk).isStopped(0)).isFalse();
                Limits ofAll = new Limits(Long.MAX_VALUE, Long.MAX_VALUE);
                assertThat(TextStatistics.of(query, parts, ofAll).isStopped(0)).isFalse();

                assertThat(TextStatistics.of(query, parts, new Limits(ofAll.onWords, ofAll.onCounts)).isStopped(0)).isFalse();
                assertThat(TextStatistics.of(query, parts, new Limits(ofWalk.onWords, ofAll.onCounts)).isStopped(0)).isTrue();
                assertThat(TextStatistics.of(query, parts, new Limits(ofAll.onWords, ofWalk.onCounts)).isStopped(0)).isTrue();
            }
        }
        finally
        {
            for (TextSegment segment : opened)
                segment.close();
        }
    }

    private static TextQuery query(boolean isCrossFields) throws Exception
    {
        return PATHS.query("co", Map.of("title", 1f, "body", 1f), new TextQuery.Options(false, 0, 0, false, true, 1, isCrossFields, 0, false));
    }

    private static final class Limits implements SearchLimit
    {
        private final long maxOnWords;
        private final long maxOnCounts;
        private long onWords;
        private long onCounts;

        private Limits(long maxOnWords, long maxOnCounts)
        {
            this.maxOnWords = maxOnWords;
            this.maxOnCounts = maxOnCounts;
        }

        @Override
        public void spend(int steps)
        {
        }

        @Override
        public boolean spendOnWords(int steps, int matching)
        {
            onWords += steps;
            return onWords <= maxOnWords;
        }

        @Override
        public boolean spendOnCounts(int steps)
        {
            onCounts += steps;
            return onCounts <= maxOnCounts;
        }
    }

    /**
     * A walk that ends before the last word that can match shows it, on disk and in memory.
     */
    @Test
    public void testLimitOfTheWalkForAFuzzyWord() throws Exception
    {
        List<TextDocument> documents = new ArrayList<>();
        for (int row = 0; row < 26 * 26 * 4; row++)
            documents.add(Texts.document(PATHS, "{\"title\": \"co" + (char) ('a' + row / 26 % 26) + (char) ('a' + row % 26) + "c" + (char) ('a' + row / 676) + "\"}"));
        List<TextSegment> opened = new ArrayList<>();
        try
        {
            for (RowText text : List.of(onDisk(documents, opened), inMemory(documents)))
            {
                TextQuery query = PATHS.query("coabcd", Map.of("title", 1f), new TextQuery.Options(false, 2, 0, false, false, 50, false, 0, false));
                Limits all = new Limits(Long.MAX_VALUE, Long.MAX_VALUE);
                assertThat(TextStatistics.of(query, List.of(text), all).isStopped(0)).isFalse();
                for (int share = 2; share < 10; share++)
                    assertThat(TextStatistics.of(query, List.of(text), new Limits(all.onWords / share, Long.MAX_VALUE)).isStopped(0)).as("1/%d of %d steps", share, all.onWords).isTrue();
            }
        }
        finally
        {
            for (TextSegment segment : opened)
                segment.close();
        }
    }

    /**
     * @return all but the number of words, which is by segment
     */
    private static List<String> counts(TextQuery query, TextStatistics statistics)
    {
        List<String> counts = new ArrayList<>();
        for (int path = 0; path < query.pathCount(); path++)
            counts.add(statistics.documents(path) + " rows with " + statistics.length(path) + " words");
        for (int word = 0; word < query.words().size(); word++)
        {
            counts.add("word " + word + (statistics.isCut(word) ? " with others" : ""));
            statistics.terms(word).forEach((term, documents) -> counts.add(new String(term, StandardCharsets.UTF_8) + Arrays.toString(documents)));
        }
        return counts;
    }

    private static String document(Random random, int words)
    {
        StringBuilder text = new StringBuilder();
        for (int i = random.nextInt(12); i >= 0; i--)
            text.append('w').append((int) Math.pow(words, random.nextDouble())).append(' ');
        return "{\"" + (random.nextBoolean() ? "title" : "body") + "\": \"" + text + "\"}";
    }

    /**
     * @return some that are beside each other, and others
     */
    private static int[] someRows(Random random, int rows)
    {
        int share = 1 + random.nextInt(100);
        int first = random.nextInt(rows);
        int end = first + random.nextInt(rows - first + 1);
        return IntStream.range(0, rows).filter(row -> row >= first && row < end || random.nextInt(share) == 0).toArray();
    }

    private static RowText onDisk(List<TextDocument> documents, List<TextSegment> opened) throws IOException
    {
        TextBatch batch = new TextBatch(PATHS);
        for (int row = 0; row < documents.size(); row++)
        {
            if (documents.get(row) != null)
                batch.add(row, documents.get(row));
        }
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, PATHS, documents.size(), CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
        TextSegment segment = TextSegment.open(files, PATHS);
        opened.add(segment);
        return segment;
    }

    private static RowText inMemory(List<TextDocument> documents)
    {
        MemoryText text = new MemoryText(PATHS);
        documents.forEach(text::add);
        return text;
    }
}
