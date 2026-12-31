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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.net.MessagingService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class WordsAheadTest
{
    private static final SearchLimit UNLIMITED = steps -> {};
    private static final int SEGMENTS = 6;
    private static final int ROWS = 40_000;
    private static final int SHORT_LIST = WordsAhead.bytesOfShortList;

    private static final TextPaths PATHS = new TextPaths(List.of(new TextPaths.Definition("title", null, null), new TextPaths.Definition("body", null, null)));
    private static final List<MemoryFiles> files = new ArrayList<>();
    private static final List<TextSegment> segments = new ArrayList<>();

    private final long seed = System.nanoTime();
    private final Random random = new Random(seed);

    @BeforeClass
    public static void write() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();
        Random random = new Random(1);
        for (int segment = 0; segment < SEGMENTS; segment++)
        {
            TextBatch batch = new TextBatch(PATHS);
            for (int row = 0; row < ROWS; row++)
            {
                StringBuilder body = new StringBuilder("every");
                for (int i = random.nextInt(8); i >= 0; i--)
                    body.append(" w").append((int) Math.pow(2, 15 * random.nextDouble()));
                batch.add(row, Texts.document(PATHS, (row % 3 == 0 ? "{" : "{\"title\": \"row" + row + " w" + row % 7 + "\", ") + "\"body\": \"" + body + "\"}"));
            }
            MemoryFiles ofSegment = new MemoryFiles();
            files.add(ofSegment);
            TextSegmentWriter.write(ofSegment, PATHS, ROWS, CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
            segments.add(TextSegment.open(ofSegment, PATHS));
        }
    }

    @AfterClass
    public static void close() throws IOException
    {
        WordsAhead.bytesOfShortList = SHORT_LIST;
        for (TextSegment segment : segments)
            segment.close();
    }

    private int waits()
    {
        return files.stream().mapToInt(MemoryFiles::waits).sum();
    }

    private static List<String> search(List<TextSegment> segments, TextQuery query, WordsAhead.Runs runs, boolean isTogether) throws Exception
    {
        return search(segments, query, runs, isTogether, UNLIMITED);
    }

    private static List<String> search(List<TextSegment> segments, TextQuery query, WordsAhead.Runs runs, boolean isTogether, SearchLimit limit) throws Exception
    {
        RepeatableWork work = new RepeatableWork(limit);
        try (WordsAhead ahead = new WordsAhead(segments, null, work))
        {
            WordsAhead.Read<TextStatistics> count = () -> TextStatistics.of(query, segments, work);
            return search(segments, RankedText.of(query, isTogether ? ahead.readWords(query, count) : count.read(), false), runs, isTogether, work);
        }
    }

    private static List<String> search(List<TextSegment> segments, RankedText ranked, WordsAhead.Runs runs, boolean isTogether, RepeatableWork work) throws Exception
    {
        List<String> found = new ArrayList<>();
        WorstScore worst = new WorstScore();
        try (WordsAhead ahead = new WordsAhead(segments, null, work))
        {
            for (int i = 0; i < segments.size(); i++)
            {
                int segment = i;
                WordsAhead.Read<List<String>> search = () -> {
                    List<String> ofSegment = new ArrayList<>();
                    int[] wanted = runs.of(segment);
                    try (ScoredRows rows = segments.get(segment).ranked(ranked, null, new SearchArrays()).best(20, new Runs(wanted), null, worst, work))
                    {
                        while (rows.next())
                            ofSegment.add(segment + ":" + rows.row() + '=' + rows.score());
                    }
                    return ofSegment;
                };
                found.addAll(isTogether ? ahead.readRows(segment, ranked, runs, search) : search.read());
            }
        }
        return found;
    }

    /**
     * The searches read the same, but wait for a few steps and not for each word in each segment.
     */
    @Test
    public void testSearchesInAllSegments() throws Exception
    {
        for (int i = 0; i < 60; i++)
        {
            WordsAhead.bytesOfShortList = random.nextBoolean() ? 1000 : SHORT_LIST;
            StringBuilder text = new StringBuilder(i % 3 == 0 ? "every" : "w2");
            for (int j = random.nextInt(4); j >= 0; j--)
                text.append(" w").append((int) Math.pow(2, 15 * random.nextDouble()));
            // a third of all words begin like one of these
            boolean hasPrefix = i % 4 == 0;
            TextQuery query = PATHS.query(text.toString(), Map.of("body", 1f), new TextQuery.Options(i % 5 == 0, 0, 0, hasPrefix, null));
            int[][] wanted = new int[SEGMENTS][];
            for (int segment = 0; segment < SEGMENTS; segment++)
                wanted[segment] = i % 2 == 0 ? new int[]{ 0, ROWS } : anyRuns();
            WordsAhead.Runs runs = segment -> wanted[segment];
            String message = "seed " + seed + ", " + text;

            files.forEach(ofSegment -> ofSegment.setCached(true, files));
            List<String> expected = search(segments, query, runs, false);
            int waitsAlone = waits();
            files.forEach(ofSegment -> ofSegment.setCached(true, files));
            assertThat(search(segments, query, runs, true)).as(message).isEqualTo(expected);
            assertThat(waits()).as(message + ", alone " + waitsAlone).isLessThanOrEqualTo(Math.max(12, hasPrefix ? waitsAlone : waitsAlone / 3));
            // all is there now
            int before = waits();
            assertThat(search(segments, query, runs, true)).as(message).isEqualTo(expected);
            assertThat(waits()).as(message).isEqualTo(before);

            files.forEach(ofSegment -> ofSegment.setCached(false, files));
            assertThat(search(segments, query, runs, true)).as(message).isEqualTo(expected);
            files.forEach(MemoryFiles::setMapped);
            assertThat(search(segments, query, runs, true)).as(message).isEqualTo(expected);
        }
    }

    /**
     * The words that begin with what was typed are in one row each at one path, and in many at the other. The lengths of both are asked for with the lists.
     */
    @Test
    public void testStartedWord() throws Exception
    {
        WordsAhead.bytesOfShortList = SHORT_LIST;
        WordsAhead.Runs runs = segment -> new int[]{ 0, ROWS };
        // the first one has only words that are more than two letters longer
        for (String text : List.of("r", "row1", "w1"))
        {
            for (Map<String, Float> weights : List.of(Map.of("title", 1f), Map.of("title", 1f, "body", 1f)))
            {
                TextQuery query = PATHS.query(text, weights, new TextQuery.Options(true, 0, 0, true, null));
                TextStatistics statistics = TextStatistics.of(query, segments, UNLIMITED);
                RankedText ranked = RankedText.of(query, statistics, query.countsAllWords(statistics, Long.MAX_VALUE));
                assertThat(ranked.isOfAllStartedWords()).isTrue();
                List<List<String>> found = new ArrayList<>();
                int[] waits = new int[2];
                for (int i = 0; i < 2; i++)
                {
                    files.forEach(ofSegment -> ofSegment.setCached(true, files));
                    // the words are there after they were counted
                    TextStatistics.of(query, segments, UNLIMITED);
                    int before = waits();
                    found.add(search(segments, ranked, runs, i == 1, new RepeatableWork(UNLIMITED)));
                    waits[i] = waits() - before;
                }
                assertThat(found.get(1)).isEqualTo(found.get(0));
                assertThat(waits[1]).as("%s, %s, alone %d", text, weights, waits[0]).isLessThan(waits[0] / 4);
            }
        }
    }

    /**
     * A limit that is just enough when all is in memory is enough for a search that has to wait, and it finds the same words.
     */
    @Test
    public void testLimitOfSearchesThatWait() throws Exception
    {
        WordsAhead.Runs runs = segment -> new int[]{ 0, ROWS };
        for (boolean hasPrefix : new boolean[]{ false, true })
        {
            TextQuery query = PATHS.query("every w2 w1", Map.of("body", 1f), new TextQuery.Options(false, 0, 0, hasPrefix, null));
            files.forEach(ofSegment -> ofSegment.setCached(true, files));
            List<String> expected = search(segments, query, runs, true);
            AtomicLong steps = new AtomicLong();
            AtomicLong stepsOnWords = new AtomicLong();
            search(segments, query, runs, true, new SearchLimit()
            {
                @Override
                public void spend(int more)
                {
                    steps.addAndGet(more);
                }

                @Override
                public boolean spendOnWords(int more, int matching)
                {
                    stepsOnWords.addAndGet(more);
                    spend(more);
                    return true;
                }
            });
            // a tenth is for the words
            long limit = Math.max(steps.get(), 10 * stepsOnWords.get());
            for (boolean isCold : new boolean[]{ false, true })
            {
                if (isCold)
                    files.forEach(ofSegment -> ofSegment.setCached(true, files));
                int before = waits();
                try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, limit))
                {
                    assertThat(search(segments, query, runs, true, new PageLimit(Long.MAX_VALUE, 0))).as("prefix: " + hasPrefix + ", cold: " + isCold).isEqualTo(expected);
                }
                assertThat(waits() > before).isEqualTo(isCold);
            }
            // else it takes fewer words
            if (hasPrefix)
                continue;
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, steps.get() - 1))
            {
                assertThatThrownBy(() -> search(segments, query, runs, true, new PageLimit(Long.MAX_VALUE, 0))).isInstanceOf(SearchTooExpensiveException.class);
            }
        }
    }

    private int[] anyRuns()
    {
        if (random.nextInt(10) == 0)
            return new int[0];
        return random.ints(20, 0, ROWS / 200).distinct().sorted().flatMap(run -> IntStream.of(run * 200, run * 200 + 1 + random.nextInt(199))).toArray();
    }

    /**
     * The lists of the words are read when they are counted in some rows, and all segments wait for theirs together.
     */
    @Test
    public void testCountsInSomeRows() throws Exception
    {
        int[] runs = { 5000, 7000, 30_000, 30_100 };
        int[] rows = IntStream.concat(IntStream.range(5000, 7000), IntStream.range(30_000, 30_100)).toArray();
        for (int bytesOfShortList : new int[]{ 1000, SHORT_LIST })
        {
            WordsAhead.bytesOfShortList = bytesOfShortList;
            // the lists of thousands of words that start with w2 are found one after the other
            for (String text : new String[]{ "every w2 w17", "every w2 w*", "every w2*" })
            {
                boolean hasPrefix = text.endsWith("*");
                TextQuery query = PATHS.query(text.replace("*", ""), Map.of("title", 1f, "body", 1f), new TextQuery.Options(false, 0, 0, hasPrefix, null));
                byte[][] counts = new byte[2][];
                int[] waits = new int[2];
                for (int i = 0; i < 2; i++)
                {
                    files.forEach(ofSegment -> ofSegment.setCached(true, files));
                    int before = waits();
                    try (WordsAhead ahead = new WordsAhead(segments, null, new RepeatableWork(UNLIMITED)))
                    {
                        List<PartialText> all = new ArrayList<>();
                        for (TextSegment segment : segments)
                            all.add(new PartialText(segment, rows, UNLIMITED, i == 0 ? null : ahead.loads()));
                        WordsAhead.Read<TextStatistics> count = () -> TextStatistics.of(query, all, UNLIMITED);
                        TextStatistics statistics = i == 0 ? count.read() : ahead.readWords(query, segment -> runs, count);
                        try (DataOutputBuffer out = new DataOutputBuffer())
                        {
                            TextStatistics.serializer.serialize(statistics, out, MessagingService.current_version);
                            counts[i] = out.toByteArray();
                        }
                    }
                    waits[i] = waits() - before;
                }
                String message = text + ", alone " + waits[0];
                assertThat(counts[1]).as(message).isEqualTo(counts[0]);
                // w* spans all words of body, beyond the single prefix prefetch
                assertThat(waits[1]).as(message).isLessThan(text.equals("every w2 w*") ? waits[0] * 2 / 3 : waits[0] / 3);
                // some for each step of all segments together, not for each list or page of a segment
                if (!hasPrefix)
                    assertThat(waits[1]).as(message).isLessThan(4 * SEGMENTS);
            }
        }
    }

    @Test
    public void testMappedFiles() throws Exception
    {
        TextQuery query = PATHS.query("every w2 w20", Map.of("body", 1f), new TextQuery.Options(false, 0, 0, false, null));
        RankedText ranked = RankedText.of(query, TextStatistics.of(query, segments, UNLIMITED), false);
        long slowReadNanos = TextAhead.slowReadNanos;
        TextAhead.slowReadNanos = -1;
        files.forEach(MemoryFiles::setMapped);
        files.forEach(MemoryFiles::forgetPages);
        try (WordsAhead ahead = new WordsAhead(segments, null, new RepeatableWork(UNLIMITED)))
        {
            ahead.readRows(0, ranked, segment -> new int[]{ 0, ROWS }, () -> segments.get(0).ranked(ranked, null, new SearchArrays()).best(20, null, null, new WorstScore(), UNLIMITED));
            assertThat(files.get(0).asked(TextFiles.ROWS)).isPositive();
            for (MemoryFiles other : files.subList(1, SEGMENTS))
                assertThat(other.asked(TextFiles.ROWS)).isZero();
        }
        finally
        {
            TextAhead.slowReadNanos = slowReadNanos;
        }
    }

    /**
     * The rows of all words are asked for, however long the look-ups before them take. The words can be missing in the cache if another node has counted them.
     */
    @Test
    public void testSlowLoads() throws Exception
    {
        TextQuery query = PATHS.query("every w2 w20 w200 w2000", Map.of("body", 1f), new TextQuery.Options(false, 0, 0, false, null));
        RankedText ranked = RankedText.of(query, TextStatistics.of(query, segments, UNLIMITED), false);
        WordsAhead.Runs runs = segment -> new int[]{ 0, ROWS };
        int[] pages = new int[2];
        List<List<String>> found = new ArrayList<>();
        try
        {
            for (int i = 0; i < 2; i++)
            {
                files.forEach(ofSegment -> ofSegment.setCached(true, files));
                files.forEach(ofSegment -> ofSegment.setSlow(true));
                files.forEach(MemoryFiles::forgetPages);
                found.add(search(segments, ranked, runs, i == 1, new RepeatableWork(UNLIMITED)));
                pages[i] = files.stream().mapToInt(ofSegment -> ofSegment.readBefore(TextFiles.ROWS)).sum();
            }
        }
        finally
        {
            files.forEach(ofSegment -> ofSegment.setSlow(false));
        }
        assertThat(found.get(1)).isEqualTo(found.get(0));
        // the one that the search stops at
        assertThat(pages[1]).as("alone " + pages[0]).isLessThanOrEqualTo(1).isLessThan(pages[0]);
    }

    /**
     * A search that has to stop doesn't look for its other words in the other segments first.
     */
    @Test
    public void testStopBetweenReads() throws Exception
    {
        TextQuery query = PATHS.query("every w2 w20 w200 w2000", Map.of("body", 1f), new TextQuery.Options(false, 0, 0, false, null));
        files.forEach(ofSegment -> ofSegment.setCached(true, files));
        files.forEach(ofSegment -> ofSegment.setSlow(true));
        int before = waits();
        try
        {
            assertThatThrownBy(() -> search(segments, query, segment -> new int[]{ 0, ROWS }, true, steps -> {
                if (waits() >= before + 2)
                    throw new AbortedOperationException();
            })).isInstanceOf(AbortedOperationException.class);
        }
        finally
        {
            files.forEach(ofSegment -> ofSegment.setSlow(false));
        }
        assertThat(waits()).isEqualTo(before + 2);
    }

    /**
     * The tree of so many words has many pages, and a look-up needs some in its middle.
     */
    @Test
    public void testLargeTrees() throws Exception
    {
        int rows = 60_000;
        List<MemoryFiles> ofSegments = new ArrayList<>();
        List<TextSegment> large = new ArrayList<>();
        List<String> words = new ArrayList<>();
        try
        {
            for (int segment = 0; segment < 2; segment++)
            {
                TextBatch batch = new TextBatch(PATHS);
                for (int row = 0; row < rows; row++)
                {
                    // of 14 letters, so that there are enough words for a block with each three of them
                    String text = random.ints(64, 'a', 'a' + 14).mapToObj(Character::toString).collect(Collectors.joining()).replaceAll(".{8}", "$0 ");
                    batch.add(row, Texts.document(PATHS, "{\"body\": \"" + text + "\"}"));
                    if (row % 10_000 == 0)
                        words.add(text.substring(0, 8));
                }
                MemoryFiles ofSegment = new MemoryFiles();
                ofSegments.add(ofSegment);
                TextSegmentWriter.write(ofSegment, PATHS, rows, CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
                large.add(TextSegment.open(ofSegment, PATHS));
                assertThat(ofSegment.bytes(TextProbe.TREE).length).isGreaterThan(4 * 4096);
            }
            TextQuery query = PATHS.query(String.join(" ", words), Map.of("body", 1f), new TextQuery.Options(false, 0, 0, false, null));
            ofSegments.forEach(ofSegment -> ofSegment.setCached(true, ofSegments));
            List<String> found = search(large, query, segment -> new int[]{ 0, rows }, true);
            int waits = ofSegments.stream().mapToInt(MemoryFiles::waits).sum();
            assertThat(waits).as("seed " + seed).isLessThan(15);
            // another row can have one of the words by chance
            assertThat(found).as("seed " + seed).hasSizeGreaterThanOrEqualTo(words.size()).isEqualTo(search(large, query, segment -> new int[]{ 0, rows }, false));
        }
        finally
        {
            for (TextSegment segment : large)
                segment.close();
        }
    }

    /**
     * Of a long list only the parts are asked for that have the rows.
     */
    @Test
    public void testPartsOfLists() throws Exception
    {
        int rows = 300_000;
        MemoryFiles ofSegment = new MemoryFiles();
        TextBatch batch = new TextBatch(PATHS);
        for (int row = 0; row < rows; row++)
            batch.add(row, Texts.document(PATHS, random.nextBoolean() ? "{\"body\": \"often\"}" : "{}"));
        TextSegmentWriter.write(ofSegment, PATHS, rows, CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
        WordsAhead.bytesOfShortList = 1000;
        TextQuery query = PATHS.query("often", Map.of("body", 1f), new TextQuery.Options(false, 0, 0, false, null));
        try (TextSegment segment = TextSegment.open(ofSegment, PATHS))
        {
            int[] pages = new int[2];
            for (int i = 0; i < 2; i++)
            {
                int[] wanted = i == 0 ? new int[]{ 0, rows } : new int[]{ 10_000, 10_100, 200_000, 200_100 };
                ofSegment.setCached(true, List.of(ofSegment));
                ofSegment.forgetPages();
                assertThat(search(List.of(segment), query, ignored -> wanted, true)).hasSize(20);
                pages[i] = ofSegment.asked(TextFiles.ROWS);
            }
            assertThat(pages[1]).isLessThan(pages[0] / 2);
        }
    }

    private static final class Runs implements RowFilter
    {
        private final int[] runs;

        private Runs(int[] runs)
        {
            this.runs = runs;
        }

        @Override
        public int firstRow()
        {
            return runs.length == 0 ? 0 : runs[0];
        }

        @Override
        public int endRow()
        {
            return runs.length == 0 ? 0 : runs[runs.length - 1];
        }

        @Override
        public long costOfRows()
        {
            long rows = 0;
            for (int i = 0; i < runs.length; i += 2)
                rows += runs[i + 1] - runs[i];
            return rows;
        }

        @Override
        public RowIterator rows()
        {
            return new RowIterator()
            {
                private int next;

                @Override
                public int next()
                {
                    return advance(next);
                }

                @Override
                public int advance(int row)
                {
                    while (row < endRow() && !matches(row))
                        row++;
                    next = row + 1;
                    return row < endRow() ? row : END;
                }
            };
        }

        @Override
        public boolean isCheapToStartAgain()
        {
            return true;
        }

        @Override
        public void startAgain()
        {
        }

        @Override
        public boolean matches(int row)
        {
            for (int i = 0; i < runs.length; i += 2)
            {
                if (row >= runs[i] && row < runs[i + 1])
                    return true;
            }
            return false;
        }
    }
}
