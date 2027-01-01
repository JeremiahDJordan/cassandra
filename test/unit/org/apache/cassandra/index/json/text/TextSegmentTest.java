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
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.IntFunction;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import java.util.zip.CRC32;
import javax.annotation.Nullable;

import com.google.common.base.Strings;
import org.assertj.core.api.ThrowableAssert;
import org.junit.Test;

import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Pair;
import org.apache.lucene.util.BytesRef;

import static org.apache.cassandra.index.json.text.Texts.paths;
import static org.apache.cassandra.index.json.text.Texts.typingPaths;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Segments that random compactions write are compared with the texts of their rows, and searches with the scores of all
 * texts, one after the other. Another number of seeds can be given as {@code -Dcassandra.test.json.texts.seeds}.
 */
public class TextSegmentTest
{
    private static final int SEEDS = property("cassandra.test.json.texts.seeds", 60);
    private static final int FIRST_SEED = property("cassandra.test.json.texts.first_seed", 1);
    private static final String[] PATHS = { "a", "b" };
    private static final SearchLimit UNLIMITED = steps -> {};
    private static final SearchLimit ONE_OPEN_LIST = new SearchLimit()
    {
        @Override
        public void spend(int steps)
        {
        }

        @Override
        public int maxOpenLists()
        {
            return 1;
        }
    };
    private static final SearchLimit ONE_LIST_BESIDE_WINDOWS = new SearchLimit()
    {
        @Override
        public void spend(int steps)
        {
        }

        @Override
        public long maxBytesOfOpenLists()
        {
            return 0;
        }
    };
    private static final long SLOW_READ_NANOS = TextAhead.slowReadNanos;

    private final TextPaths paths = paths("whitespace", PATHS);
    private final SearchArrays arrays = new SearchArrays();

    private static int property(String name, int defaultValue)
    {
        return Integer.getInteger(name, defaultValue); // checkstyle: suppress nearby 'blockSystemPropertyUsage'
    }

    @Test
    public void testFilesOfSeveralOutputs() throws Exception
    {
        Random random = new Random(217);
        TextPaths paths = typingPaths("whitespace", List.of("a", "b"), PATHS);
        MemoryText first = new MemoryText(paths);
        MemoryText second = new MemoryText(paths);
        int rows = 12_000;
        for (int row = 0; row < rows; row++)
        {
            String text = "one one w" + random.nextInt(500) + " unique" + row;
            (row % 2 == 0 ? first : second).add(Texts.document(paths, "{\"a\": \"" + text + "\", \"b\": \"w" + random.nextInt(20) + "\"}"));
        }
        try (TextSegment left = write(paths, first.rows(), List.of(first), List.of(row -> row));
             TextSegment right = write(paths, second.rows(), List.of(second), List.of(row -> row)))
        {
            List<Integer> order = IntStream.range(0, rows).boxed().collect(Collectors.toList());
            for (boolean ascending : List.of(true, false))
            {
                if (!ascending)
                    Collections.shuffle(order, random);
                List<TextSource> sources = ascending ? List.of(left, right) : List.of(first, second);
                CheckedSources checked = CheckedSources.of(sources, UNLIMITED);
                List<RowMap> maps = new ArrayList<>();
                for (int i = 0; i < 2; i++)
                {
                    int source = i;
                    maps.add(new RowMap()
                    {
                        @Override
                        public int outputRow(int row)
                        {
                            return row % 7 == 0 ? DROPPED : order.get(2 * row + source);
                        }

                        @Override
                        public boolean isAscending()
                        {
                            return ascending;
                        }
                    });
                }

                for (int count : List.of(1, 4, 8))
                {
                    int[] bounds = IntStream.rangeClosed(0, count).map(i -> rows * i / count).toArray();
                    if (count > 1)
                        bounds[2] = bounds[1];
                    MemoryFiles[] together = IntStream.range(0, count).mapToObj(i -> new MemoryFiles()).toArray(MemoryFiles[]::new);
                    TextSegmentWriter.write(together, paths, bounds, checked, maps, UNLIMITED);
                    for (int i = 0; i < count; i++)
                    {
                        int from = bounds[i];
                        int to = bounds[i + 1];
                        List<RowMap> local = new ArrayList<>();
                        for (RowMap map : maps)
                        {
                            local.add(new RowMap()
                            {
                                @Override
                                public int outputRow(int row)
                                {
                                    int number = map.outputRow(row);
                                    return number >= from && number < to ? number - from : DROPPED;
                                }

                                @Override
                                public boolean isAscending()
                                {
                                    return ascending;
                                }
                            });
                        }
                        MemoryFiles alone = new MemoryFiles();
                        TextSegmentWriter.write(alone, paths, to - from, checked, local, UNLIMITED);
                        assertThat(together[i].synced()).isEqualTo(TextFiles.names(paths));
                        for (String name : TextFiles.names(paths))
                            assertThat(together[i].bytes(name)).as("ascending %s, output %d of %d, %s", ascending, i, count, name).isEqualTo(alone.bytes(name));
                    }
                }
            }
        }
    }

    @Test
    public void testRandomCompactions() throws Exception
    {
        for (int seed = FIRST_SEED; seed < FIRST_SEED + SEEDS; seed++)
        {
            try
            {
                // the first values of seeds that follow each other are alike
                new Compaction(new Random(seed * 0x9E3779B97F4A7C15L)).check();
            }
            catch (Throwable e)
            {
                throw new AssertionError("Seed " + seed, e);
            }
        }
    }

    /**
     * The many short lists of a word don't stay open, also beside those of another word.
     */
    @Test
    public void testManyShortListsOfOneOfTwoWords() throws Exception
    {
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < 20_000; row++)
            batch.add(row, Texts.document(paths, "{\"a\": \"red w" + (10_000 + row % 3000) + "\"}"));
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, batch.rows(), CheckedSources.of(List.of(batch), steps -> {}), List.of(row -> row), steps -> {});
        TextQuery query = paths.query("red w1", Map.of("a", 1f), Texts.options(true, 0, true));
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(segment), steps -> {}), true);
            long[] spent = new long[2];
            List<List<Integer>> found = new ArrayList<>();
            for (int i = 0; i < 2; i++)
            {
                int limit = i == 0 ? Integer.MAX_VALUE : 10;
                long[] steps = new long[1];
                SearchLimit work = new SearchLimit()
                {
                    @Override
                    public void spend(int more)
                    {
                        steps[0] += more;
                    }

                    @Override
                    public int maxOpenLists()
                    {
                        return limit;
                    }
                };
                List<Integer> rows = new ArrayList<>();
                try (ScoredRows best = segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), work))
                {
                    while (best.next())
                        rows.add(best.row());
                }
                spent[i] = steps[0];
                found.add(rows);
            }
            assertThat(found.get(0)).hasSize(10).isEqualTo(found.get(1));
            assertThat(spent[1]).isEqualTo(spent[0]);
        }
    }

    /**
     * Some sources with texts, and outputs that have some of their rows.
     */
    private final class Compaction
    {
        private final Random random;
        private final TextPaths paths;
        private final int words;
        private final int longest;
        private final List<TextSource> sources = new ArrayList<>();
        /** By source and row. */
        private final List<TextDocument[]> documents = new ArrayList<>();

        private Compaction(Random random)
        {
            this.random = random;
            this.paths = random.nextBoolean() ? TextSegmentTest.this.paths : typingPaths("whitespace", random.nextBoolean() ? List.of("a") : List.of("a", "b"), PATHS);
            this.words = 1 + random.nextInt(random.nextBoolean() ? 8 : 300);
            this.longest = random.nextInt(8) == 0 ? 300 : 1 + random.nextInt(20);
        }

        /** Words with a low number are more frequent. */
        private String word()
        {
            return "w" + (int) (words * Math.pow(random.nextDouble(), 3));
        }

        @Nullable
        private TextDocument document()
        {
            String json = Stream.of(PATHS)
                                .filter(path -> random.nextInt(4) > 0)
                                .map(path -> '"' + path + "\": \"" + Stream.generate(this::word).limit(random.nextInt(1 + longest)).collect(Collectors.joining(" ")) + '"')
                                .collect(Collectors.joining(", ", "{", "}"));
            return Texts.document(paths, json);
        }

        private void check() throws Exception
        {
            // some lists of rows have several blocks, and some several levels to skip on
            int rows = random.nextInt(6) == 0 ? 5000 : 1 + random.nextInt(400);
            int sourceCount = 1 + random.nextInt(5);
            for (int i = 0; i < sourceCount; i++)
            {
                TextDocument[] ofSource = IntStream.range(0, 1 + random.nextInt(rows)).mapToObj(row -> document()).toArray(TextDocument[]::new);
                documents.add(ofSource);
                TextBatch batch = new TextBatch(paths);
                for (int row = 0; row < ofSource.length; row++)
                {
                    if (ofSource[row] != null || random.nextBoolean())
                        batch.add(row, ofSource[row]);
                }
                sources.add(random.nextBoolean() ? batch : write(paths, ofSource.length, List.of(batch), List.of(row -> row)));
            }

            // each row of an output is one of a source, or has no text
            List<int[]> all = new ArrayList<>();
            for (int i = 0; i < sourceCount; i++)
            {
                for (int row = 0; row < documents.get(i).length; row++)
                {
                    if (random.nextInt(5) > 0)
                        all.add(new int[]{ i, row });
                }
            }
            for (int i = random.nextInt(20); i > 0; i--)
                all.add(null);
            boolean isAscending = random.nextInt(3) > 0;
            Collections.shuffle(all, random);
            if (isAscending)
                all = ascending(all, sourceCount);

            int outputs = 1 + random.nextInt(3);
            for (int output = 0; output < outputs; output++)
            {
                List<int[]> kept = all.subList(all.size() * output / outputs, all.size() * (output + 1) / outputs);
                int[][] targets = new int[sourceCount][];
                for (int i = 0; i < sourceCount; i++)
                {
                    targets[i] = new int[documents.get(i).length];
                    Arrays.fill(targets[i], RowMap.DROPPED);
                }
                TextDocument[] expected = new TextDocument[kept.size()];
                for (int row = 0; row < expected.length; row++)
                {
                    if (kept.get(row) == null)
                        continue;
                    targets[kept.get(row)[0]][kept.get(row)[1]] = row;
                    expected[row] = documents.get(kept.get(row)[0])[kept.get(row)[1]];
                }
                List<RowMap> maps = Stream.of(targets).map(target -> map(target, isAscending)).collect(Collectors.toList());
                try (TextSegment segment = write(paths, expected.length, sources, maps))
                {
                    assertThat(segment.rows()).isEqualTo(expected.length);
                    for (int path = 0; path < paths.size(); path++)
                        assertContents(segment, path, expected);
                    segment.validate(UNLIMITED);
                    for (int i = 0; i < 6; i++)
                        checkSearch(segment, expected);
                }
            }
            for (TextSource source : sources)
            {
                if (source instanceof TextSegment)
                    ((TextSegment) source).close();
            }
        }

        /**
         * @return the rows with those of each source in their order
         */
        private List<int[]> ascending(List<int[]> all, int sourceCount)
        {
            int[] next = new int[sourceCount];
            List<List<int[]>> bySource = new ArrayList<>();
            for (int i = 0; i < sourceCount; i++)
            {
                int source = i;
                bySource.add(all.stream().filter(row -> row != null && row[0] == source).sorted((x, y) -> x[1] - y[1]).collect(Collectors.toList()));
            }
            return all.stream().map(row -> row == null ? null : bySource.get(row[0]).get(next[row[0]]++)).collect(Collectors.toList());
        }

        private RowMap map(int[] target, boolean isAscending)
        {
            return new RowMap()
            {
                @Override
                public int outputRow(int row)
                {
                    return target[row];
                }

                @Override
                public boolean isAscending()
                {
                    return isAscending;
                }
            };
        }

        private void checkSearch(TextSegment segment, TextDocument[] rows) throws Exception
        {
            Map<String, Float> weights = new LinkedHashMap<>();
            for (String path : PATHS)
            {
                if (weights.isEmpty() || random.nextBoolean())
                    weights.put(path, 0.5f + random.nextInt(4));
            }
            String text = Stream.generate(this::word).limit(1 + random.nextInt(5)).collect(Collectors.joining(" "));
            boolean isAll = random.nextInt(3) == 0;
            int minWords = random.nextInt(5);
            // the words have digits, so only the last one can stand for others
            TextQuery query = paths.query(text, weights, new TextQuery.Options(isAll, minWords < 2 ? null : words -> minWords, 0, 1, false, random.nextInt(3) == 0, 1 + random.nextInt(50), false, 0, false));
            String description = text + (query.isAll() ? ", all" : ", at least " + query.minWords());

            TextStatistics statistics = TextStatistics.of(query, List.of(segment), UNLIMITED);
            RankedText ranked = RankedText.of(query, statistics, random.nextBoolean());
            if (random.nextInt(4) == 0)
            {
                RankedText next = Texts.copy(ranked, RankedText.stateSerializer);
                ranked = next.withWords(ChosenWords.of(next, List.of(segment), UNLIMITED));
            }
            checkRanking(segment, rows, ranked, description);
            int[] matching = IntStream.range(0, rows.length).filter(row -> query.matches(rows[row])).toArray();
            assertThat(rows(segment.rows(query, UNLIMITED), random)).as(description).isSubsetOf(boxed(matching));
            assertThat(allRows(segment.rows(query, UNLIMITED))).as(description).isEqualTo(boxed(matching));
            assertThat(markedRows(segment.rows(query, UNLIMITED), random)).as(description).isEqualTo(boxed(matching));
            TextMatches matches = segment.matches(query, UNLIMITED);
            if (matches.isCountExact())
                assertThat(matches.expectedRows(rows.length)).as(description).isEqualTo(matching.length);
            int target = random.nextInt(rows.length);
            assertThat(segment.rows(query, UNLIMITED).advance(target)).as(description).isEqualTo(IntStream.of(matching).filter(row -> row >= target).findFirst().orElse(RowIterator.END));
            assertThat(segment.expectedRows(query, UNLIMITED)).as(description).isBetween((long) matching.length, (long) rows.length);
        }

        private void checkRanking(TextSegment segment, TextDocument[] rows, RankedText ranked, String description) throws Exception
        {
            TextScorer scorer = new TextScorer(ranked);
            for (int i = 0; i < 4; i++)
            {
                int first = random.nextBoolean() ? 0 : random.nextInt(rows.length + 1);
                int end = random.nextBoolean() ? rows.length : first + random.nextInt(rows.length - first + 1);
                double share = random.nextInt(3) == 0 ? 0.003 : random.nextDouble();
                int[] kept = IntStream.range(first, end).filter(row -> random.nextDouble() < share).toArray();
                Filter filter = random.nextInt(4) == 0 ? null : new Filter(first, end, kept, random);
                int limit = 1 + random.nextInt(random.nextBoolean() ? 5 : 300);
                List<Hit> all = IntStream.range(0, rows.length)
                                         .filter(row -> filter == null || Arrays.binarySearch(kept, row) >= 0)
                                         .mapToObj(row -> new Hit(row, scorer.score(rows[row])))
                                         .filter(hit -> !Float.isNaN(hit.score))
                                         .sorted()
                                         .collect(Collectors.toList());
                // the pages one after the other
                Hit last = null;
                for (int page = 0; page < 3; page++)
                {
                    Hit from = last;
                    List<Hit> expected = all.stream().filter(hit -> from == null || hit.compareTo(from) > 0).limit(limit).collect(Collectors.toList());
                    if (filter != null)
                        filter.restart();
                    // another segment can have reached the score of the last row
                    WorstScore worst = new WorstScore();
                    if (expected.size() == limit && random.nextBoolean())
                        worst.raise(expected.get(limit - 1).score);
                    List<Hit> found = hits(segment.ranked(ranked, null, arrays).best(limit, filter, from, worst, random.nextInt(4) == 0 ? ONE_OPEN_LIST : UNLIMITED));
                    assertThat(found).as(description + ", the best " + limit + " after " + from + " of " + filter).isEqualTo(expected);
                    if (expected.size() < limit)
                        break;
                    last = expected.get(limit - 1);
                }
            }
        }
    }

    private TextBatch batch(Stream<String> texts)
    {
        TextBatch batch = new TextBatch(paths);
        texts.forEach(text -> batch.add(batch.rows(), Texts.document(paths, "{\"a\": \"" + text + "\"}")));
        return batch;
    }

    private TextSegment segment(Stream<String> texts) throws IOException
    {
        TextBatch batch = batch(texts);
        return write(batch.rows(), List.of(batch), List.of(row -> row));
    }

    private RankedText ranked(TextQuery query, boolean isNarrow, TextIndex... segments) throws Exception
    {
        return RankedText.of(query, TextStatistics.of(query, List.of(segments), UNLIMITED), isNarrow);
    }

    private TextQuery query(String text, boolean isAll, boolean hasPrefix) throws Exception
    {
        return paths.query(text, Map.of("a", 1f), Texts.options(isAll, 0, hasPrefix));
    }

    @Test
    public void testPagesOfAdjacentWords() throws Exception
    {
        TextBatch batch = batch(IntStream.range(10_000, 20_000).mapToObj(row -> "w" + row));
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, batch.rows(), CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
        TextQuery query = query("w11000 w11001 w11002 w11003 w11004 w11005 w11006 w11007 w11008 w11009", false, false);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            files.forgetPages();
            assertThat(segment.expectedRows(query, UNLIMITED)).isEqualTo(10);
            assertThat(files.pagesRead()).isLessThan(query.words().size());

            int[] rows = IntStream.range(0, 5000).toArray();
            long[] spent = new long[1];
            for (TextIndex index : List.of(segment, new PartialText(segment, rows, steps -> spent[0] += steps)))
            {
                files.forgetPages();
                TextStatistics counts = TextStatistics.of(query, List.of(index), UNLIMITED);
                for (int i = 0; i < query.words().size(); i++)
                    assertThat(counts.terms(i).get(query.words().get(i).terms().get(0))).containsExactly(1L);
                assertThat(files.pagesRead()).isLessThan(query.words().size());
            }
            assertThat(spent[0]).isLessThan(2L * rows.length);
        }
    }

    /**
     * A search in few rows finds the same if it only looks for the words that these have, for less.
     */
    @Test
    public void testWordsOfFewRows() throws Exception
    {
        int rows = 20_000;
        // a word that is alone is looked for in another way
        TextQuery query = query("none word", false, true);
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> row < 10 ? "other" : "other word" + row)))
        {
            RankedText ranked = ranked(query, false, new PartialText(segment, IntStream.range(100, 120).toArray(), UNLIMITED));
            for (int first : new int[]{ 0, 5, 100, rows - 20 })
            {
                int[] some = IntStream.range(first, first == 0 ? 10 : first + 20).toArray();
                long[] steps = new long[1];
                List<Hit> expected = hits(segment.ranked(ranked, null, arrays).best(50, new Filter(first, first + some.length, some), null, new WorstScore(), more -> steps[0] += more));
                long ofAll = steps[0];
                steps[0] = 0;
                assertThat(hits(segment.ranked(ranked, some, arrays).best(50, new Filter(first, first + some.length, some), null, new WorstScore(), more -> steps[0] += more))).isEqualTo(expected);
                assertThat(expected).hasSize(first == 0 ? 0 : first == 5 ? 15 : 20);
                assertThat(steps[0]).isLessThan(ofAll / 2);
            }
        }
    }

    @Test
    public void testSegmentsWithoutTexts() throws Exception
    {
        TextQuery query = query("a", false, false);
        for (int rows : new int[]{ 0, 1, 1000 })
        {
            for (List<TextSource> sources : List.of(List.<TextSource>of(), List.<TextSource>of(new TextBatch(paths))))
            {
                try (TextSegment segment = write(rows, sources, Collections.nCopies(sources.size(), row -> row)))
                {
                    assertThat(segment.rows()).isEqualTo(rows);
                    assertContents(segment, 0, new TextDocument[rows]);
                    assertThat(hits(segment.ranked(ranked(query, false, segment), null, arrays).best(10, null, null, new WorstScore(), UNLIMITED))).isEmpty();
                    assertThat(allRows(segment.rows(query, UNLIMITED))).isEmpty();
                    assertThat(segment.expectedRows(query, UNLIMITED)).isZero();
                    // as a source
                    write(rows, List.of(segment), List.of(row -> row)).close();
                }
            }
        }
    }

    /**
     * Lists of rows have blocks of 128, and searches score windows of rows.
     */
    @Test
    public void testRangesAtTheEdgesOfBlocks() throws Exception
    {
        Random random = new Random(1);
        String[] texts = IntStream.range(0, 5000).mapToObj(row -> "x" + (row % 3 == 0 ? " y" : "") + Strings.repeat(" z", random.nextInt(8))).toArray(String[]::new);
        try (TextSegment segment = segment(Stream.of(texts)))
        {
            int[] edges = { 0, 1, 126, 127, 128, 129, 255, 256, 257, 383, 384, 385, 2047, 2048, 2049, 4095, 4096, 4097, 4991, 4992, 4993, 4999, 5000 };
            for (String text : List.of("x", "x y", "y z"))
            {
                for (boolean isAll : new boolean[]{ true, false })
                {
                    RankedText ranked = ranked(query(text, isAll, false), false, segment);
                    TextScorer scorer = new TextScorer(ranked);
                    float[] scores = new float[texts.length];
                    for (int row = 0; row < texts.length; row++)
                        scores[row] = scorer.score(Texts.document(paths, "{\"a\": \"" + texts[row] + "\"}"));
                    for (int first : edges)
                    {
                        for (int end : edges)
                        {
                            if (first > end)
                                continue;
                            Filter filter = new Filter(first, end, IntStream.range(first, end).toArray());
                            List<Hit> expected = IntStream.range(first, end)
                                                          .filter(row -> !Float.isNaN(scores[row]))
                                                          .mapToObj(row -> new Hit(row, scores[row]))
                                                          .sorted()
                                                          .limit(20)
                                                          .collect(Collectors.toList());
                            assertThat(hits(segment.ranked(ranked, null, arrays).best(20, filter, null, new WorstScore(), UNLIMITED)))
                                      .as(text + " from " + first + " to " + end).isEqualTo(expected);
                        }
                    }
                }
            }
        }
    }

    /**
     * Posting lists at singleton, inline, block, skip-group, and coarse-level boundaries satisfy the skip and impact
     * contract from row 0 through the last row and match {@link TextScorer}.
     */
    @Test
    public void testListSizeAndSkipBoundaries() throws Exception
    {
        int rows = 8500;
        int[] sizes = { 1, 2, 127, 128, 129, 255, 256, 257, 1024, 1025, 2047, 2048, 2049, 8192, 8193 };
        Random random = new Random(17);
        StringBuilder[] builders = new StringBuilder[rows];
        for (int row = 0; row < rows; row++)
            builders[row] = new StringBuilder("pad".repeat(1 + random.nextInt(30)));
        builders[0].append(" only0");
        builders[rows - 1].append(" onlylast");

        Map<String, List<int[]>> expectedPostings = new LinkedHashMap<>();
        expectedPostings.put("only0", List.of(new int[]{ 0, 1 }));
        expectedPostings.put("onlylast", List.of(new int[]{ rows - 1, 1 }));
        for (int size : sizes)
        {
            String term = "sz" + size;
            List<int[]> postings = new ArrayList<>(size);
            int start = (size & 1) == 1 ? 0 : 1;
            for (int i = 0; i < size; i++)
            {
                int row = start + i;
                int freq = 1 + (row % 5);
                for (int f = 0; f < freq; f++)
                    builders[row].append(' ').append(term);
                postings.add(new int[]{ row, freq });
            }
            expectedPostings.put(term, postings);
        }

        TextDocument[] docs = new TextDocument[rows];
        byte[] encodedLengths = new byte[rows];
        TextBatch batch = new TextBatch(paths);
        for (int row = 0; row < rows; row++)
        {
            docs[row] = Texts.document(paths, "{\"a\": \"" + builders[row] + "\"}");
            encodedLengths[row] = docs[row].text(0).encodedLength();
            batch.add(row, docs[row]);
        }

        try (TextSegment segment = write(rows, List.of(batch), List.of(row -> row)))
        {
            TextReader reader = segment.reader(rows, UNLIMITED, SearchSteps.RANKED_ENTRY);
            int[] impactFreqs = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
            byte[] impactLengths = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
            for (Map.Entry<String, List<int[]>> e : expectedPostings.entrySet())
            {
                String term = e.getKey();
                List<int[]> postings = e.getValue();
                V10SectionB.Entry entry = reader.find(0, term.getBytes(StandardCharsets.UTF_8));
                assertThat(entry).as(term).isNotNull();
                assertThat(entry.docFreq).as(term).isEqualTo(postings.size());

                // advanceShallow from row 0 must not move the cursor and must expose >= 1 level
                V10PostingList list = reader.entries(entry);
                int firstUpTo = list.advanceShallow(0);
                assertThat(list.impactLevelCount()).as(term).isGreaterThanOrEqualTo(1);
                assertThat(list.nextPosting()).as(term).isEqualTo(postings.get(0)[0]);
                assertThat(list.frequency()).as(term).isEqualTo(postings.get(0)[1]);
                if (postings.size() > 1)
                {
                    // shallow advance far ahead must not move the cursor; impacts must stay valid after cursor move
                    list.advanceShallow(postings.get(postings.size() - 1)[0]);
                    int[] freqsBefore = new int[V10Bm25Impacts.MAX_PARETO_PAIRS];
                    byte[] lensBefore = new byte[V10Bm25Impacts.MAX_PARETO_PAIRS];
                    int countBefore = list.loadImpacts(0, freqsBefore, lensBefore);
                    int secondRow = list.nextPosting();
                    assertThat(secondRow).as(term).isEqualTo(postings.get(1)[0]);
                    int countAfter = list.loadImpacts(0, impactFreqs, impactLengths);
                    assertThat(countAfter).as(term).isPositive().isEqualTo(countBefore);
                    assertThat(Arrays.copyOf(impactFreqs, countAfter)).as(term).isEqualTo(Arrays.copyOf(freqsBefore, countBefore));
                    assertThat(Arrays.copyOf(impactLengths, countAfter)).as(term).isEqualTo(Arrays.copyOf(lensBefore, countBefore));
                }
                assertThat(firstUpTo).as(term).isGreaterThanOrEqualTo(postings.get(0)[0]);

                // verify Pareto bounds on every block and every level, plus past-end behavior
                V10PostingList check = reader.entries(entry);
                int target = 0;
                int postingIdx = 0;
                while (true)
                {
                    int upTo0 = check.advanceShallow(target);
                    int levels = check.impactLevelCount();
                    assertThat(levels).as(term + " at " + target).isGreaterThanOrEqualTo(1);
                    int prevUpTo = -1;
                    for (int level = 0; level < levels; level++)
                    {
                        int upTo = check.impactDocIdUpTo(level);
                        if (level == 0)
                            assertThat(upTo).as(term).isEqualTo(upTo0);
                        else
                            assertThat(upTo).as(term + " level " + level).isGreaterThanOrEqualTo(prevUpTo);
                        prevUpTo = upTo;
                        int pairCount = check.loadImpacts(level, impactFreqs, impactLengths);
                        while (postingIdx < postings.size() && postings.get(postingIdx)[0] < target)
                            postingIdx++;
                        for (int idx = postingIdx; idx < postings.size() && postings.get(idx)[0] <= upTo; idx++)
                        {
                            int row = postings.get(idx)[0];
                            int freq = postings.get(idx)[1];
                            int docLen = encodedLengths[row] & 0xFF;
                            boolean bounded = false;
                            for (int p = 0; p < pairCount; p++)
                            {
                                if (impactFreqs[p] >= freq && (impactLengths[p] & 0xFF) <= docLen)
                                {
                                    bounded = true;
                                    break;
                                }
                            }
                            assertThat(bounded).as("%s level %d target %d row %d freq %d len %d", term, level, target, row, freq, docLen).isTrue();
                        }
                    }
                    if (upTo0 == RowIterator.END)
                        break;
                    target = upTo0 + 1;
                }
            }

            // ranked search matches TextScorer across row 0, last row, and edge list sizes
            for (String text : List.of("only0", "onlylast", "only0 onlylast", "sz1 sz128 sz129", "sz256 sz1025 sz2049", "sz8192 sz8193"))
            {
                for (boolean isAll : new boolean[]{ false, true })
                {
                    RankedText ranked = ranked(query(text, isAll, false), false, segment);
                    TextScorer scorer = new TextScorer(ranked);
                    List<Hit> expected = IntStream.range(0, rows)
                                                  .mapToObj(row -> new Hit(row, scorer.score(docs[row])))
                                                  .filter(hit -> !Float.isNaN(hit.score))
                                                  .sorted()
                                                  .limit(30)
                                                  .collect(Collectors.toList());
                    assertThat(hits(segment.ranked(ranked, null, arrays).best(30, null, null, new WorstScore(), UNLIMITED)))
                              .as(text + ", isAll=" + isAll).isEqualTo(expected);
                }
            }
            // filter keeping only row 0
            RankedText ranked0 = ranked(query("only0 sz129 sz8193", false, false), false, segment);
            TextScorer scorer0 = new TextScorer(ranked0);
            Filter onlyRow0 = new Filter(0, 1, new int[]{ 0 });
            assertThat(hits(segment.ranked(ranked0, null, arrays).best(5, onlyRow0, null, new WorstScore(), UNLIMITED)))
                      .containsExactly(new Hit(0, scorer0.score(docs[0])));
        }
    }

    /**
     * The list of a filter leads, or only its first rows are looked at before the words lead, or none.
     */
    @Test
    public void testWaysToUseAFilter() throws Exception
    {
        Random random = new Random(2);
        int rows = 20_000;
        String[] texts = IntStream.range(0, rows).mapToObj(row -> "x" + Strings.repeat(" y", random.nextInt(3)) + Strings.repeat(" z", random.nextInt(9))).toArray(String[]::new);
        int[] kept = IntStream.range(0, rows).filter(row -> row > 1000 && row % 2 == 0).toArray();
        try (TextSegment segment = segment(Stream.of(texts)))
        {
            for (String text : List.of("y", "x y", "x y z"))
            {
                RankedText ranked = ranked(query(text, false, false), false, segment);
                TextScorer scorer = new TextScorer(ranked);
                List<Hit> all = IntStream.of(kept)
                                         .mapToObj(row -> new Hit(row, scorer.score(Texts.document(paths, "{\"a\": \"" + texts[row] + "\"}"))))
                                         .filter(hit -> !Float.isNaN(hit.score))
                                         .sorted()
                                         .collect(Collectors.toList());
                for (int limit : new int[]{ 1, 20, 1000, rows })
                {
                    for (long cost : new long[]{ 0, 3 * rows / 5, Long.MAX_VALUE })
                    {
                        Filter filter = new Filter(0, rows, kept, IntStream.range(0, rows).filter(row -> row > 900).toArray(), cost);
                        assertThat(hits(segment.ranked(ranked, null, arrays).best(limit, filter, null, new WorstScore(), UNLIMITED)))
                                  .as(text + ", the best " + limit + ", cost " + cost).isEqualTo(all.subList(0, Math.min(limit, all.size())));
                    }
                }
            }
        }
    }

    /**
     * Each row takes the best of its words that begin with what was typed, however the rows of the filter are found, from page to page and beside other segments.
     */
    @Test
    public void testStartedWord() throws Exception
    {
        Random random = new Random(5);
        String[] letters = { "a", "b", "é", "字", "\uD83D\uDE00" };
        for (int round = 0; round < 6; round++)
        {
            int rows = 1 + random.nextInt(round % 2 == 0 ? 6000 : 60_000);
            String start = letters[round % letters.length] + (round % 3 == 0 ? "" : letters[random.nextInt(letters.length)]);
            int others = random.nextInt(20);
            TextDocument[] documents = new TextDocument[rows];
            TextBatch batch = new TextBatch(paths);
            for (int row = 0; row < rows; row++)
            {
                String[] texts = new String[2];
                for (int i = 0; i < 2; i++)
                {
                    StringBuilder text = new StringBuilder("x".repeat(random.nextInt(3)));
                    for (int j = random.nextInt(4); j > 0; j--)
                    {
                        text.append(' ').append(start);
                        // some words are in many rows and most in one
                        for (int more = random.nextInt(random.nextInt(9) + 1); more > 0; more--)
                            text.append(letters[(int) (letters.length * Math.pow(random.nextDouble(), 3))]);
                    }
                    texts[i] = text.append(" y".repeat(random.nextInt(others + 1))).toString();
                }
                documents[row] = Texts.document(paths, "{\"a\": \"" + texts[0] + "\", \"b\": \"" + texts[1] + "\"}");
                batch.add(row, documents[row]);
            }
            int[] some = IntStream.range(0, rows).filter(row -> random.nextInt(9) == 0).toArray();
            int[] narrow = IntStream.range(0, rows).filter(row -> row % 100 == 0).toArray();
            int[] matching = IntStream.of(narrow).filter(row -> row % 300 != 0).toArray();
            try (TextSegment segment = write(rows, List.of(batch), List.of(row -> row)))
            {
                for (Map<String, Float> weights : List.of(Map.of("a", 1f), Map.of("a", 2f, "b", 0.5f)))
                {
                    TextQuery query = paths.query(start, weights, Texts.options(random.nextBoolean(), 0, true));
                    RankedText ranked = ranked(query, true, segment);
                    TextScorer scorer = new TextScorer(ranked);
                    List<Hit> all = IntStream.range(0, rows)
                                             .mapToObj(row -> new Hit(row, scorer.score(documents[row])))
                                             .filter(hit -> !Float.isNaN(hit.score))
                                             .sorted()
                                             .collect(Collectors.toList());
                    // the rows of the filter lead, are marked before the words are read, or are asked for last
                    for (long cost : new long[]{ -1, 0, some.length, narrow.length, Long.MAX_VALUE })
                    {
                        int[] kept = cost == narrow.length ? matching : some;
                        int[] listed = cost == narrow.length ? narrow : some;
                        List<Hit> expected = all.stream().filter(hit -> cost < 0 || Arrays.binarySearch(kept, hit.row) >= 0).collect(Collectors.toList());
                        for (int limit : new int[]{ 1, 25, 700 })
                        {
                            for (SearchLimit work : List.of(UNLIMITED, ONE_OPEN_LIST))
                            {
                                Hit after = null;
                                for (int page = 0; page < 3; page++)
                                {
                                    Filter filter = cost < 0 ? null : new Filter(0, rows, kept, listed, cost);
                                    if (filter != null)
                                        filter.isCheap = cost == narrow.length || random.nextBoolean();
                                    List<Hit> wanted = expected.stream().skip((long) page * limit).limit(limit).collect(Collectors.toList());
                                    WorstScore ofPage = new WorstScore();
                                    assertThat(hits(segment.ranked(ranked, null, arrays).best(limit, filter, after, ofPage, work)))
                                              .as("round %d, %s, cost %d, page %d of %d", round, weights, cost, page, limit).isEqualTo(wanted);
                                    assertThat(ofPage.get()).isEqualTo(wanted.size() < limit ? 0 : wanted.get(limit - 1).score);
                                    if (wanted.size() < limit)
                                        break;
                                    after = wanted.get(limit - 1);
                                }
                            }
                            // another segment has better rows
                            if (expected.size() < 4)
                                continue;
                            for (int before : new int[]{ 0, 1 })
                            {
                                WorstScore worst = new WorstScore();
                                worst.raise(expected.get(3).score);
                                Filter filter = cost < 0 ? null : new Filter(0, rows, kept, listed, cost);
                                assertThat(hits(segment.ranked(ranked, null, arrays).best(limit, filter, before == 0 ? null : expected.get(0), worst, UNLIMITED)))
                                          .isEqualTo(expected.stream().skip(before).filter(hit -> hit.score >= expected.get(3).score).limit(limit).collect(Collectors.toList()));
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * The words that are looked at last give all rows the same score, or each row has a word of its own.
     */
    @Test
    public void testManyStartedWordsWithEqualScores() throws Exception
    {
        // more words than a search holds
        int rows = 160_000;
        List<IntFunction<String>> texts = List.of(row -> row % 50_001 == 7 ? "shop x" : "shopping x",
                                                  row -> "sho" + (100_000 + row * 7L % 140_000) + " x");
        // the entries of all words, and a look at each block of a long list in the first case
        int[] mostSteps = { 100_000, 8 * rows * SearchSteps.RANKED_ENTRY };
        for (int i = 0; i < texts.size(); i++)
        {
            IntFunction<String> text = texts.get(i);
            try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(text)))
            {
                RankedText ranked = ranked(query("sho", true, true), true, segment);
                TextScorer scorer = new TextScorer(ranked);
                List<Hit> all = IntStream.range(0, rows)
                                         .mapToObj(row -> new Hit(row, scorer.score(Texts.document(paths, "{\"a\": \"" + text.apply(row) + "\"}"))))
                                         .sorted()
                                         .collect(Collectors.toList());
                long[] spent = new long[1];
                assertThat(hits(segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), steps -> spent[0] += steps))).isEqualTo(all.subList(0, 10));
                assertThat(spent[0]).isLessThan(mostSteps[i]);

                int[] kept = IntStream.range(0, rows).filter(row -> row % 2 == 0).toArray();
                List<Hit> expected = all.stream().filter(hit -> hit.row % 2 == 0).limit(10).collect(Collectors.toList());
                assertThat(hits(segment.ranked(ranked, null, arrays).best(10, new Filter(0, rows, kept, kept, Long.MAX_VALUE), null, new WorstScore(), UNLIMITED))).isEqualTo(expected);
            }
        }
    }

    /**
     * The first row has the word itself, which is the best, and the last one of all the longer words. It isn't on the second page again.
     */
    @Test
    public void testPagesOfManyStartedWords() throws Exception
    {
        String others = IntStream.range(0, 600).mapToObj(i -> String.format("sho%03d", i)).collect(Collectors.joining(" "));
        List<String> texts = new ArrayList<>(List.of("sho shozzzzz"));
        texts.addAll(Collections.nCopies(128, others));
        try (TextSegment segment = segment(texts.stream()))
        {
            RankedText ranked = ranked(query("sho", true, true), true, segment);
            // the rows before a page are found again, unless the filter would take long
            for (boolean isCheap : new boolean[]{ true, false })
            {
                Hit after = null;
                for (int row = 0; row < 4; row++)
                {
                    int[] all = IntStream.range(0, texts.size()).toArray();
                    Filter filter = new Filter(0, all.length, all, all, Long.MAX_VALUE);
                    filter.isCheap = isCheap;
                    List<Hit> page = hits(segment.ranked(ranked, null, arrays).best(1, filter, after, new WorstScore(), UNLIMITED));
                    assertThat(page).extracting(hit -> hit.row).containsExactly(row);
                    after = page.get(0);
                }
            }
        }
    }

    /**
     * The search holds only a part of the words of one path when it comes to the best row, which has the word itself at the other path.
     */
    @Test
    public void testBestWordAfterManyWordsOfAnotherPath() throws Exception
    {
        int words = 1 << 16;
        for (String best : List.of("a", "b"))
        {
            String other = best.equals("a") ? "b" : "a";
            TextBatch batch = new TextBatch(paths);
            batch.add(0, Texts.document(paths, "{\"" + other + "\": \"x\"}"));
            for (int row = 1; row <= words + 1; row++)
            {
                String word = "x" + (char) (0xAC00 + (row >> 8)) + (char) (0xAC00 + (row & 0xFF));
                batch.add(row, Texts.document(paths, "{\"" + other + "\": \"" + word + "\"}"));
            }
            batch.add(words + 2, Texts.document(paths, "{\"" + best + "\": \"x\"}"));
            try (TextSegment segment = write(batch.rows(), List.of(batch), List.of(row -> row)))
            {
                RankedText ranked = ranked(paths.query("x", Map.of(best, 4f, other, 1f), new TextQuery.Options(true, 0, 1, false, true, null, true, 0, false)), true, segment);
                TextScorer scorer = new TextScorer(ranked);
                assertThat(hits(segment.ranked(ranked, null, arrays).best(1, null, null, new WorstScore(), UNLIMITED)))
                          .containsExactly(new Hit(words + 2, scorer.score(Texts.document(paths, "{\"" + best + "\": \"x\"}"))));
            }
        }
    }

    /**
     * Several words can score the same row. With few rows it costs less to look them up.
     */
    @Test
    public void testCostOfStartedWordsWithFewRows() throws Exception
    {
        int rows = 40_000;
        IntFunction<String> text = row -> row % 10 == 0 ? "shop shopping" : row % 10 == 1 ? "shopkeeper" + row % 1000 : "other";
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(text)))
        {
            for (String start : List.of("s", "sho"))
            {
                RankedText ranked = ranked(query(start, true, true), true, segment);
                TextScorer scorer = new TextScorer(ranked);
                for (int stride : new int[]{ 97, 10_000 })
                {
                    int[] kept = IntStream.range(0, rows).filter(row -> row % stride == 0).toArray();
                    List<Hit> expected = IntStream.of(kept)
                                                  .mapToObj(row -> new Hit(row, scorer.score(Texts.document(paths, "{\"a\": \"" + text.apply(row) + "\"}"))))
                                                  .filter(hit -> !Float.isNaN(hit.score))
                                                  .sorted()
                                                  .collect(Collectors.toList());
                    long[] spent = new long[1];
                    Filter filter = new Filter(0, rows, kept);
                    assertThat(hits(segment.ranked(ranked, null, arrays).best(kept.length, filter, null, new WorstScore(), steps -> spent[0] += steps)))
                              .isEqualTo(expected);
                    // With few rows even reading the entries of all three groups of words would cost too much.
                    long scoring = rows / 10L * SearchSteps.RANKED_ENTRY;
                    long reading = 3L * rows / 10 * SearchSteps.ENTRY;
                    assertThat(spent[0]).isLessThan(stride == 97 ? scoring : reading + 100L * SearchSteps.MATCH);
                }
            }
        }
    }

    /**
     * The words have fewer rows than the filter, so it costs less to test these than to read all rows of the filter.
     */
    @Test
    public void testStartedWordsWithFewerRowsThanTheFilter() throws Exception
    {
        int rows = 64_000;
        int[] kept = IntStream.range(0, rows).filter(row -> row % 100 == 0).toArray();
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> row < 50 ? "shoe" : row < 100 ? "shop" : "other")))
        {
            RankedText ranked = ranked(query("sho", true, true), true, segment);
            Filter filter = new Filter(0, rows, kept);
            assertThat(hits(segment.ranked(ranked, null, arrays).best(10, filter, null, new WorstScore(), UNLIMITED)))
                      .extracting(hit -> hit.row).containsExactly(0);
            assertThat(filter.isListed).isFalse();
        }
    }

    /**
     * The shortest word fills the page. The longer words can be left alone even when there are hundreds of them.
     */
    @Test
    public void testCostOfStartedWordsAfterAFullPage() throws Exception
    {
        int rows = 64_000;
        int[] kept = IntStream.range(0, rows).filter(row -> row % 64 == 0).toArray();
        String others = IntStream.range(0, 400).mapToObj(i -> String.format("shopping%03d", i)).collect(Collectors.joining(" "));
        // The frequent word in the second case is too long for the stored counts. The filter misses the short one.
        for (boolean isLong : new boolean[]{ false, true })
        {
            String text = isLong ? "sho" + "é".repeat(130) : "shoe shoe " + others;
            TextDocument document = Texts.document(paths, "{\"a\": \"" + text + "\"}");
            TextDocument other = Texts.document(paths, "{\"a\": \"shoe\"}");
            TextBatch batch = new TextBatch(paths);
            for (int row = 0; row < rows; row++)
                batch.add(row, isLong && row % 64 == 1 ? other : document);
            try (TextSegment segment = write(rows, List.of(batch), List.of(row -> row)))
            {
                RankedText ranked = ranked(query("sho", true, true), true, segment);
                float score = new TextScorer(ranked).score(document);
                long[] spent = new long[1];
                Filter filter = new Filter(0, rows, kept);
                assertThat(hits(segment.ranked(ranked, null, arrays).best(10, filter, null, new WorstScore(), steps -> spent[0] += steps)))
                          .isEqualTo(IntStream.of(kept).limit(10).mapToObj(row -> new Hit(row, score)).collect(Collectors.toList()));
                assertThat(spent[0]).isLessThan(rows * SearchSteps.ENTRY);
            }
        }
    }

    /**
     * More rows match than the filter estimates, each with many equal scores. Looking up the filter again for each word costs too much.
     */
    @Test
    public void testManyHitsOfTheSameRows() throws Exception
    {
        int rows = 40_000;
        int[] kept = IntStream.range(0, 320).toArray();
        String words = IntStream.range(10, 50).mapToObj(i -> "sho" + i).collect(Collectors.joining(" "));
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> row < kept.length ? words : "other")))
        {
            RankedText ranked = ranked(query("sho", true, true), true, segment);
            float score = new TextScorer(ranked).score(Texts.document(paths, "{\"a\": \"" + words + "\"}"));
            Filter filter = new Filter(0, rows, kept, kept, 40);
            long[] spent = new long[1];
            filter.onStart = () -> spent[0] += SearchSteps.lookedUp(40);
            assertThat(hits(segment.ranked(ranked, null, arrays).best(100, filter, null, new WorstScore(), steps -> spent[0] += steps)))
                      .isEqualTo(IntStream.of(kept).limit(100).mapToObj(row -> new Hit(row, score)).collect(Collectors.toList()));
            assertThat(spent[0]).isLessThan(2L * kept.length * 40 * SearchSteps.RANKED_ENTRY);
        }
    }

    /**
     * With room for the marks alone the filter can still lead the search.
     */
    @Test
    public void testStartedWordsWithoutRoomForHits() throws Exception
    {
        int rows = 40_000;
        int[] kept = IntStream.range(0, rows).filter(row -> row % 100 == 0).toArray();
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> row % 16 == 0 ? "shoe shoe shopping" : "other")))
        {
            RankedText ranked = ranked(query("sho", true, true), true, segment);
            long available = rows / Byte.SIZE + 256;
            long[] refused = new long[1];
            long[] spent = new long[1];
            SearchLimit work = new SearchLimit()
            {
                @Override
                public void spend(int steps)
                {
                    spent[0] += steps;
                }

                @Override
                public boolean tryHold(Object segment, Object part, long bytes)
                {
                    if (bytes > available)
                        refused[0] = bytes;
                    return bytes <= available;
                }
            };
            RankedSegment search = segment.ranked(ranked, null, arrays);
            List<Hit> expected = hits(search.best(10, new Filter(0, rows, kept), null, new WorstScore(), UNLIMITED));
            assertThat(hits(search.best(10, new Filter(0, rows, kept), null, new WorstScore(), work))).isEqualTo(expected);
            assertThat(refused[0]).isGreaterThan(available);
            assertThat(spent[0]).isLessThan(rows * SearchSteps.ENTRY);
        }
    }

    /**
     * Only a few of the many words have a row of the filter. One row is first in a short list, one is last,
     * one has a word of its own and a deleted one is still in the list of candidates.
     */
    @Test
    public void testStartedWordsOfFewRows() throws Exception
    {
        int rows = 12_000;
        int[] kept = { 1, 127, 8192, rows - 2 };
        int[] listed = { 1, 127, 128, 8192, rows - 2 };
        IntFunction<String> text = row -> {
            if (row == 1 || row == 200 || row == rows - 1)
                return "start start";
            if (row == 0 || row == 500 || row == 8192)
                return "started";
            if (row == 128)
                return "sta";
            return "sta" + (10_000 + row) + " stage" + (10_000 + row / 2);
        };
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(text)))
        {
            RankedText ranked = ranked(query("sta", true, true), true, segment);
            TextScorer scorer = new TextScorer(ranked);
            List<Hit> expected = Arrays.stream(kept)
                                       .mapToObj(row -> new Hit(row, scorer.score(Texts.document(paths, "{\"a\": \"" + text.apply(row) + "\"}"))))
                                       .sorted()
                                       .collect(Collectors.toList());
            for (int i = 0; i < 3; i++)
            {
                boolean narrow = i > 0;
                // without room for the marks all words are searched
                boolean isRoom = i < 2;
                long[] walked = new long[1];
                long[] allowed = { Long.MAX_VALUE };
                long[] searched = new long[1];
                Map<Object, Long> held = new IdentityHashMap<>();
                long[] heldAtEnd = new long[1];
                SearchLimit work = new SearchLimit()
                {
                    @Override
                    public void spend(int steps)
                    {
                    }

                    @Override
                    public boolean spendOnStartedWords(int steps, int matching)
                    {
                        walked[0] += steps;
                        searched[0] += matching;
                        heldAtEnd[0] = held.values().stream().mapToLong(Long::longValue).sum();
                        return walked[0] <= allowed[0];
                    }

                    @Override
                    public boolean tryHold(Object segment, Object part, long bytes)
                    {
                        if (isRoom)
                            held.merge(segment, bytes, Long::sum);
                        return isRoom;
                    }

                    @Override
                    public void release(Object segment)
                    {
                        held.remove(segment);
                    }
                };
                Filter filter = new Filter(1, rows - 1, kept, listed, narrow ? listed.length : Long.MAX_VALUE);
                filter.onStart = () -> work.release(segment);
                List<Hit> first = hits(segment.ranked(ranked, null, arrays).best(2, filter, null, new WorstScore(), work));
                assertThat(first).isEqualTo(expected.subList(0, 2));
                filter.restart();
                assertThat(hits(segment.ranked(ranked, null, arrays).best(2, filter, first.get(1), new WorstScore(), work)))
                          .isEqualTo(expected.subList(2, 4));
                assertThat(walked[0]).isGreaterThan((long) rows * SearchSteps.WORD_WALKED);
                assertThat(held).isEmpty();
                if (narrow && isRoom)
                {
                    assertThat(heldAtEnd[0]).isGreaterThanOrEqualTo(rows / Byte.SIZE);
                    assertThat(searched[0]).isLessThan(200);
                    filter.restart();
                    allowed[0] = walked[0] + rows;
                    assertThatThrownBy(() -> segment.ranked(ranked, null, arrays).best(2, filter, null, new WorstScore(), work))
                                      .isInstanceOf(SearchTooExpensiveException.class);
                    assertThat(held).isEmpty();
                }
                else
                {
                    assertThat(searched[0]).isGreaterThan(rows);
                }
            }
        }
    }

    /**
     * All words are counted that a search takes, also those that it finds after it has searched for others, so that it can end and read the few rows of a filter instead.
     */
    @Test
    public void testWordsOfAllWalksAreCounted() throws Exception
    {
        int rows = 100_000;
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> "sho" + (100_000 + row))))
        {
            RankedText ranked = ranked(query("sho", true, true), true, segment);
            for (int most : new int[]{ rows, 90_000 })
            {
                long[] words = new long[1];
                SearchLimit limit = new SearchLimit()
                {
                    @Override
                    public void spend(int steps)
                    {
                    }

                    @Override
                    public boolean spendOnStartedWords(int steps, int matching)
                    {
                        words[0] += matching;
                        return words[0] <= most;
                    }
                };
                ThrowableAssert.ThrowingCallable search = () -> segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), limit);
                if (most == rows)
                    assertThatCode(search).doesNotThrowAnyException();
                else
                    assertThatThrownBy(search).isInstanceOf(SearchTooExpensiveException.class);
            }
        }
    }

    /**
     * Rows with the shortest words fill the page, so a filter that takes long to start again isn't asked to, and the others aren't read.
     */
    @Test
    public void testShortWordsComeFirstWithAnyFilter() throws Exception
    {
        int rows = 30_000;
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> row % 100 == 99 ? "shoe" : "sho" + (100_000 + row))))
        {
            RankedText ranked = ranked(query("sho", true, true), true, segment);
            int[] all = IntStream.range(0, rows).toArray();
            for (boolean isCheap : new boolean[]{ true, false })
            {
                Filter filter = new Filter(0, rows, all, all, Long.MAX_VALUE);
                filter.isCheap = isCheap;
                long[] spent = new long[1];
                assertThat(hits(segment.ranked(ranked, null, arrays).best(10, filter, null, new WorstScore(), steps -> spent[0] += steps))).hasSize(10).allMatch(hit -> hit.row % 100 == 99);
                assertThat(filter.starts).isEqualTo(1);
                // each other word would be looked at, and its row
                assertThat(spent[0]).as("cheap: " + isCheap).isLessThan(rows * (long) SearchSteps.MATCH / 2);
            }
        }
    }

    /**
     * A pattern with a wildcard is compared with all letters of a word, and a word with edits only with the first ones of most others.
     */
    @Test
    public void testStepsOfLongWords() throws Exception
    {
        int words = 20_000;
        Random random = new Random(3);
        try (TextSegment segment = segment(IntStream.range(0, words).mapToObj(row -> random.ints(64, 'a', 'g').mapToObj(Character::toString).collect(Collectors.joining()))))
        {
            for (StringPattern pattern : List.of(StringPattern.like("%zz_z%", null), StringPattern.fuzzy("abcdefabcdef", 2, 0)))
            {
                long[] steps = new long[1];
                Words list = segment.wordList(0);
                for (boolean hasMatch = list.startMatching(pattern, more -> (steps[0] += more) > 0); hasMatch; )
                    hasMatch = list.nextMatch(more -> (steps[0] += more) > 0);
                if (pattern.isLengthLimited())
                    assertThat(steps[0]).as(pattern.definition()).isLessThan(10L * words);
                else
                    assertThat(steps[0]).as(pattern.definition()).isGreaterThan(20L * words);
            }
        }
    }

    /**
     * What a later page takes for words with a few rows each stays within what the choice of all words is made by.
     */
    @Test
    public void testStepsOfRareWords() throws Exception
    {
        int rows = 60_000;
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> "sho" + (100_000 + row / 40))))
        {
            TextQuery query = query("sho", true, true);
            TextStatistics statistics = TextStatistics.of(query, List.of(segment), UNLIMITED);
            RankedText ranked = RankedText.of(query, statistics, true);
            Hit after = hits(segment.ranked(ranked, null, arrays).best(rows / 2, null, null, new WorstScore(), UNLIMITED)).get(rows / 2 - 1);
            long[] spent = new long[1];
            assertThat(hits(segment.ranked(ranked, null, arrays).best(10, null, after, new WorstScore(), steps -> spent[0] += steps))).hasSize(10);
            assertThat(spent[0]).isLessThan(statistics.stepsOfAllWords() * 3 / 2);
        }
    }

    /**
     * All rows have the same words, so the page is full after its first rows, and none of those before it has to be looked for behind it.
     */
    @Test
    public void testLaterPageOfEqualScores() throws Exception
    {
        int rows = 50_000;
        String text = IntStream.range(100, 150).mapToObj(word -> "sho" + word).collect(Collectors.joining(" "));
        try (TextSegment segment = segment(Collections.nCopies(rows, text).stream()))
        {
            RankedText ranked = ranked(query("sho", true, true), true, segment);
            long[] spent = new long[1];
            Hit after = new Hit(9, new TextScorer(ranked).score(Texts.document(paths, "{\"a\": \"" + text + "\"}")));
            assertThat(hits(segment.ranked(ranked, null, arrays).best(10, null, after, new WorstScore(), steps -> spent[0] += steps)))
                      .extracting(hit -> hit.row).containsExactly(10, 11, 12, 13, 14, 15, 16, 17, 18, 19);
            // a fifth of all entries
            assertThat(spent[0]).isLessThan(rows * 50L / 5 * SearchSteps.RANKED_ENTRY);
        }
    }

    /**
     * The conditions refuse all rows with the best word. A page far behind the first one doesn't test them, as it knows that they come before it.
     */
    @Test
    public void testLaterPageBehindRefusedRows() throws Exception
    {
        int refused = 30_000;
        int kept = 1000;
        try (TextSegment segment = segment(IntStream.range(0, refused + kept).mapToObj(row -> row < refused ? "shop" : "shopping")))
        {
            RankedText ranked = ranked(query("sho", true, true), true, segment);
            int[] rows = IntStream.range(refused, refused + kept).toArray();
            List<Hit> all = hits(segment.ranked(ranked, null, arrays).best(kept, new Filter(0, refused + kept, rows, rows, refused), null, new WorstScore(), UNLIMITED));
            Filter filter = new Filter(0, refused + kept, rows, rows, refused);
            assertThat(hits(segment.ranked(ranked, null, arrays).best(10, filter, all.get(499), new WorstScore(), UNLIMITED))).isEqualTo(all.subList(500, 510));
            assertThat(filter.tested).isLessThan(2 * kept);
        }
    }

    /**
     * The words that are too long for the first rows aren't read for a page soon after these either.
     */
    @Test
    public void testLaterPageOfShortWords() throws Exception
    {
        int rows = 20_000;
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> row < 400 ? "shop" : "shopping" + row)))
        {
            RankedText ranked = ranked(query("sho", true, true), true, segment);
            int[] all = IntStream.range(0, rows).toArray();
            Hit after = hits(segment.ranked(ranked, null, arrays).best(100, null, null, new WorstScore(), UNLIMITED)).get(99);
            for (boolean isCheap : new boolean[]{ true, false })
            {
                long[] spent = new long[1];
                Filter filter = new Filter(0, rows, all, all, Long.MAX_VALUE);
                filter.isCheap = isCheap;
                assertThat(hits(segment.ranked(ranked, null, arrays).best(10, filter, after, new WorstScore(), more -> spent[0] += more))).extracting(hit -> hit.row).containsExactly(100, 101, 102, 103, 104, 105, 106, 107, 108, 109);
                assertThat(spent[0]).as("cheap: " + isCheap).isLessThan(rows * (long) SearchSteps.MATCH / 2);
            }
        }
    }

    /**
     * The best rows are all in the first block. After them no word has a block that is good enough with the best ones of the others, so few entries are read.
     */
    @Test
    public void testSearchInWindowsPassesOverBlocks() throws Exception
    {
        int rows = 60_000;
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> row < 20 ? "v x y" : List.of("v", "x", "y").get(row % 3) + " z".repeat(60))))
        {
            RankedText ranked = ranked(query("v x y", false, false), false, segment);
            long[] spent = new long[1];
            assertThat(hits(segment.ranked(ranked, null, arrays).best(1, null, null, new WorstScore(), steps -> spent[0] += steps))).extracting(hit -> hit.row).containsExactly(0);
            assertThat(spent[0]).isLessThan(rows * SearchSteps.RANKED_ENTRY / 3);
        }
    }

    /**
     * What is stored for a path that some rows have can be as long as one byte for each row.
     */
    @Test
    public void testSearchInWindowsInAPathOfSomeRows() throws Exception
    {
        int rows = 100;
        for (int withPath = 1; withPath <= rows; withPath++)
        {
            Random random = new Random(withPath);
            TextBatch batch = new TextBatch(paths);
            TextDocument[] docs = new TextDocument[rows];
            for (int row = 0; row < rows; row++)
            {
                docs[row] = Texts.document(paths, row * withPath / rows < (row + 1) * withPath / rows ? "{\"a\": \"x" + " y".repeat(random.nextInt(40)) + "\"}" : "{}");
                batch.add(row, docs[row]);
            }
            try (TextSegment segment = write(rows, List.of(batch), List.of(row -> row)))
            {
                RankedText ranked = ranked(query("x y", false, false), false, segment);
                TextScorer scorer = new TextScorer(ranked);
                List<Hit> expected = IntStream.range(0, rows)
                                              .mapToObj(row -> new Hit(row, scorer.score(docs[row])))
                                              .filter(hit -> !Float.isNaN(hit.score))
                                              .sorted()
                                              .limit(10)
                                              .collect(Collectors.toList());
                assertThat(hits(segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), UNLIMITED)))
                          .as("%d rows with the path", withPath).isEqualTo(expected);
            }
        }
    }

    /**
     * A filter that keeps every second row begins and ends beside the borders of blocks of entries and of windows.
     */
    @Test
    public void testEverySecondRowAtTheBordersOfBlocks() throws Exception
    {
        int block = 128;
        int window = 4096;
        int rows = 3 * window + 300;
        Random random = new Random(4);
        // one word is in all rows, so its blocks have the borders of the rows
        String[] texts = IntStream.range(0, rows).mapToObj(row -> "x" + " x".repeat(random.nextInt(3)) + (row % 3 == 0 ? "" : " y") + " z".repeat(random.nextInt(9))).toArray(String[]::new);
        try (TextSegment segment = segment(Stream.of(texts)))
        {
            for (boolean isAll : new boolean[]{ false, true })
            {
                for (String text : List.of("x", "y", "x y"))
                {
                    RankedText ranked = ranked(query(text, isAll, false), false, segment);
                    TextScorer scorer = new TextScorer(ranked);
                    float[] scores = new float[rows];
                    for (int row = 0; row < rows; row++)
                        scores[row] = scorer.score(Texts.document(paths, "{\"a\": \"" + texts[row] + "\"}"));
                    for (int first : new int[]{ 0, 1, block - 1, block, block + 1, window - 1, window, window + 1 })
                    {
                        for (int end : new int[]{ first + block, first + window - 1, first + window, first + window + 1, 2 * window, 2 * window + 1, rows })
                        {
                            for (int kept = 0; kept < 2; kept++)
                            {
                                int rest = kept;
                                int[] keptRows = IntStream.range(first, end).filter(row -> row % 2 == rest).toArray();
                                List<Hit> all = IntStream.of(keptRows)
                                                         .filter(row -> !Float.isNaN(scores[row]))
                                                         .mapToObj(row -> new Hit(row, scores[row]))
                                                         .sorted()
                                                         .collect(Collectors.toList());
                                for (int limit : new int[]{ 10, rows })
                                {
                                    Filter filter = new Filter(first, end, keptRows);
                                    assertThat(hits(segment.ranked(ranked, null, arrays).best(limit, filter, null, new WorstScore(), UNLIMITED)))
                                              .as("%s, all: %s, rows %d to %d, the best %d", text, isAll, first, end, limit).isEqualTo(all.subList(0, Math.min(limit, all.size())));
                                    assertThat(filter.isListed).isTrue();
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    /**
     * The rows of a filter are looked up in one group after the other, and for each word again from the first row of the group on.
     */
    @Test
    public void testManyRowsOfAFilterInAPathOfSomeRows() throws Exception
    {
        int rows = 20_000;
        for (boolean isInFew : new boolean[]{ true, false })
        {
            Random random = new Random(6);
            TextBatch batch = new TextBatch(paths);
            TextDocument[] docs = new TextDocument[rows];
            for (int row = 0; row < rows; row++)
            {
                docs[row] = Texts.document(paths, row % 7 == 0 == isInFew ? "{\"b\": \"x" + " y".repeat(random.nextInt(4)) + " z".repeat(random.nextInt(9)) + "\"}" : "{\"a\": \"x\"}");
                batch.add(row, docs[row]);
            }
            int[] kept = IntStream.range(0, rows).filter(row -> random.nextInt(3) > 0).toArray();
            try (TextSegment segment = write(rows, List.of(batch), List.of(row -> row)))
            {
                for (String text : List.of("x", "x x", "y x y", "x y z x"))
                {
                    for (SearchLimit work : List.of(UNLIMITED, ONE_OPEN_LIST))
                    {
                        RankedText ranked = ranked(paths.query(text, Map.of("b", 1f), Texts.words(false)), false, segment);
                        TextScorer scorer = new TextScorer(ranked);
                        List<Hit> all = IntStream.of(kept)
                                                 .mapToObj(row -> new Hit(row, scorer.score(docs[row])))
                                                 .filter(hit -> !Float.isNaN(hit.score))
                                                 .sorted()
                                                 .collect(Collectors.toList());
                        for (int limit : new int[]{ 10, rows })
                        {
                            Filter filter = new Filter(0, rows, kept, kept, rows / 100);
                            assertThat(hits(segment.ranked(ranked, null, arrays).best(limit, filter, null, new WorstScore(), work)))
                                      .as("%s, in few: %s, the best %d", text, isInFew, limit).isEqualTo(all.subList(0, Math.min(limit, all.size())));
                        }
                    }
                }
            }
        }
    }

    /**
     * Keeping both lists open avoids a jump back into each list for every group of filter rows.
     */
    @Test
    public void testGroupsOfFilterRows() throws Exception
    {
        int rows = 20_000;
        int[] kept = IntStream.range(0, rows).filter(row -> row % 2 == 0).toArray();
        try (TextSegment segment = segment(Collections.nCopies(rows, "x y").stream()))
        {
            RankedText ranked = ranked(query("x y", true, false), false, segment);
            RankedSegment search = segment.ranked(ranked, null, arrays);
            long[] reopened = new long[1];
            long[] shared = new long[1];
            SearchLimit one = new SearchLimit()
            {
                @Override
                public void spend(int steps)
                {
                    reopened[0] += steps;
                }

                @Override
                public int maxOpenLists()
                {
                    return 1;
                }
            };
            Filter filter = new Filter(0, rows, kept, kept, rows / 100);
            List<Hit> expected = hits(search.best(10, filter, null, new WorstScore(), one));
            assertThat(expected).hasSize(10);
            filter.startAgain();
            assertThat(hits(search.best(10, filter, null, new WorstScore(), steps -> shared[0] += steps))).isEqualTo(expected);
            assertThat(shared[0]).isLessThan(reopened[0]);
        }
    }

    /**
     * The filter keeps only the last few rows, after an empty first window.
     */
    @Test
    public void testFirstWindowWithoutRowsOfTheFilter() throws Exception
    {
        int rows = 4200;
        int[] kept = IntStream.range(4096, rows).toArray();
        try (TextSegment segment = segment(Collections.nCopies(rows, "x y").stream()))
        {
            for (String text : List.of("x", "x y"))
            {
                RankedText ranked = ranked(query(text, false, false), false, segment);
                long[] spent = new long[1];
                Filter filter = new Filter(0, rows, kept);
                assertThat(hits(segment.ranked(ranked, null, arrays).best(1, filter, null, new WorstScore(), steps -> spent[0] += steps)))
                          .extracting(hit -> hit.row).containsExactly(kept[0]);
                int words = text.equals("x") ? 1 : 2;
                assertThat(spent[0]).as(text).isLessThan(words * 4096 * SearchSteps.ENTRY);
            }
        }
    }

    /**
     * Only the last third can match. Reading the filter first skips the entries of the word in the other two thirds.
     */
    @Test
    public void testCostOfReadingTheFilterFirst() throws Exception
    {
        int third = 8192;
        int rows = 3 * third;
        int[] kept = IntStream.range(2 * third, rows).toArray();
        try (TextSegment segment = segment(Collections.nCopies(rows, "x").stream()))
        {
            RankedText ranked = ranked(query("x", false, false), false, segment);
            for (int cost : new int[]{ third, third + 1, 2 * third, 2 * third + 1 })
            {
                Filter filter = new Filter(0, rows, kept, kept, cost);
                long[] spent = new long[1];
                assertThat(hits(segment.ranked(ranked, null, arrays).best(rows, filter, null, new WorstScore(), steps -> spent[0] += steps)))
                          .extracting(hit -> hit.row).containsExactlyElementsOf(IntStream.of(kept).boxed().collect(Collectors.toList()));
                if (cost <= 2 * third)
                    assertThat(spent[0]).as("cost %d", cost).isLessThan(rows * SearchSteps.RANKED_ENTRY / 2);
                else
                    assertThat(spent[0]).as("cost %d", cost).isGreaterThanOrEqualTo(rows * SearchSteps.RANKED_ENTRY);
            }
        }
    }

    /**
     * The rows of a filter aren't asked for when no row of the segment is good enough.
     */
    @Test
    public void testFilterOfASegmentWithoutAGoodRow() throws Exception
    {
        int rows = 20_000;
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> "x y" + " z".repeat(row % 5))))
        {
            int[] kept = IntStream.range(0, rows).filter(row -> row % 5 == 0).toArray();
            for (String text : List.of("x", "x y"))
            {
                RankedText ranked = ranked(query(text, false, false), false, segment);
                float best = hits(segment.ranked(ranked, null, arrays).best(1, null, null, new WorstScore(), UNLIMITED)).get(0).score;
                Filter filter = new Filter(0, rows, kept);
                WorstScore ofOthers = new WorstScore();
                ofOthers.raise(1.001f * best);
                assertThat(hits(segment.ranked(ranked, null, arrays).best(10, filter, null, ofOthers, UNLIMITED))).as(text).isEmpty();
                assertThat(filter.isListed).as(text).isFalse();
            }
        }
    }

    /**
     * The search in windows of rows finds the rows and scores of {@link TextScorer}, also if many have the same score, with filters that keep a few rows or nearly all.
     */
    @Test
    public void testSearchInWindows() throws Exception
    {
        Random random = new Random(9);
        int rows = 50_000;
        TextBatch batch = new TextBatch(paths);
        TextDocument[] docs = new TextDocument[rows];
        for (int row = 0; row < rows; row++)
        {
            docs[row] = Texts.document(paths, "{\"a\": \"" + words(random, 40) + "\"" + (row % 3 == 0 ? ", \"b\": \"" + words(random, 5) + "\"" : "") + "}");
            batch.add(row, docs[row]);
        }
        try (TextSegment segment = write(rows, List.of(batch), List.of(row -> row)))
        {
            for (int i = 0; i < 1500; i++)
            {
                boolean isOfSeveral = i >= 900;
                String text = IntStream.range(0, 1 + random.nextInt(isOfSeveral && i % 2 == 0 ? 20 : 8)).mapToObj(word -> "w" + (int) Math.pow(2, 11 * random.nextDouble())).collect(Collectors.joining(" "));
                // few words stand for the last one or for those with errors, and the rest is searched for in a second pass
                boolean hasErrors = i % 7 == 0;
                int percent = 30 + 10 * (i % 8);
                boolean isSumOfPaths = i % 11 == 7;
                boolean isOfOnePath = i >= 600 && i < 900 || isOfSeveral && i % 5 == 1 || isSumOfPaths;
                float shareOfOtherPaths = isSumOfPaths ? (i % 3 == 0 ? 0.3f : 1) : i < 300 || isOfOnePath || isOfSeveral && i % 5 < 3 ? 0 : new float[]{ 0.1f, 0.6f, 1 }[i / 3 % 3];
                TextQuery query = paths.query(text, i % 3 == 0 || i >= 300 ? Map.of("a", 1f, "b", isOfSeveral ? new float[]{ 0.02f, 1, 50 }[i / 2 % 3] : 1 + i % 4 / 2f) : Map.of("a", 1f),
                                              new TextQuery.Options(i % 5 == 0, isOfSeveral ? words -> Math.max(1, words * percent / 100) : null, hasErrors ? 1 : 0, 0, false, i % 3 == 0, 1 + random.nextInt(i % 2 == 0 ? 3 : 50), false, shareOfOtherPaths, isOfOnePath));
                RankedText ranked = ranked(query, false, segment);
                if (i % 4 < 2 && ranked.hasChosenWords())
                    ranked = ranked.withOtherWords();
                double share = Math.pow(10, -4 * random.nextDouble());
                // the filter can't tell of some rows that they are replaced before it is asked
                int first = i % 8 < 5 ? 0 : random.nextInt(rows);
                int end = i % 8 < 5 ? rows : first + 1 + random.nextInt(rows - first);
                int[] candidates = IntStream.range(first, end).filter(row -> random.nextDouble() < share).toArray();
                int[] kept = IntStream.of(candidates).filter(row -> random.nextInt(10) > 0).toArray();
                int limit = 1 + random.nextInt(i % 3 == 1 ? 2 : random.nextBoolean() ? 30 : 2000);
                RankedText searched = ranked;
                TextScorer scorer = searched.best() == null ? new TextScorer(searched) : null;
                List<List<RankedText.Term>> wordTerms = searched.best() == null ? null : searched.termsIn(segment, UNLIMITED);
                List<Hit> all = (i % 4 == 0 ? IntStream.range(0, rows) : IntStream.of(kept))
                                .mapToObj(row -> new Hit(row, scorer != null ? scorer.score(docs[row]) : scoreDocument(searched, wordTerms, shareOfOtherPaths, query.isOfOnePath(), query.minWords(), docs[row])))
                                .filter(hit -> !Float.isNaN(hit.score))
                                .sorted()
                                .collect(Collectors.toList());
                Hit after = null;
                float worst = 0;
                for (int page = 0; page < 3; page++)
                {
                    Hit from = after;
                    List<Hit> expected = all.stream()
                                            .filter(hit -> from == null || hit.compareTo(from) > 0)
                                            .limit(limit)
                                            .collect(Collectors.toList());
                    Filter filter = i % 4 == 0 ? null : new Filter(first, end, kept, candidates, candidates.length);
                    WorstScore ofOthers = new WorstScore();
                    ofOthers.raise(worst);
                    List<Hit> found = hits(segment.ranked(ranked, null, arrays).best(limit, filter, after, ofOthers, UNLIMITED));
                    assertThat(found).as("%s, search %d, page %d of %d, filter of %s", text, i, page, limit, share).isEqualTo(expected);
                    if (found.size() < limit)
                        break;
                    // the next search has the rows after these, or again those with a score that another segment has found
                    Hit last = found.get(limit - 1);
                    if (i % 2 == 0)
                        after = last;
                    else
                        worst = last.score;
                }
            }
        }
    }

    /**
     * Independent document-by-document scoring for {@link RankedText#withOtherWords()}, where the segment scores
     * the expanded term lists without filtering documents that also matched a chosen word.
     */
    private static float scoreDocument(RankedText ranked, List<List<RankedText.Term>> words, float shareOfOtherPaths, boolean isOfOnePath, int minWords, @Nullable TextDocument document)
    {
        double score = scoreDocumentDouble(ranked, words, shareOfOtherPaths, isOfOnePath, minWords, document);
        return Double.isNaN(score) ? Float.NaN : (float) score;
    }

    private static double scoreDocumentDouble(RankedText ranked, List<List<RankedText.Term>> words, float shareOfOtherPaths, boolean isOfOnePath, int minWords, @Nullable TextDocument document)
    {
        if (document == null)
            return Double.NaN;
        if (isOfOnePath)
        {
            double best = 0;
            double total = 0;
            boolean any = false;
            for (int i = 0; i < 2; i++)
            {
                int path = i;
                int needed = ranked.minWords(path);
                if (needed == 0)
                    continue;
                List<List<RankedText.Term>> atPath = words.stream().map(terms -> terms.stream().filter(term -> term.path() == path).collect(Collectors.toList())).collect(Collectors.toList());
                double score = scoreDocumentDouble(ranked, atPath, 0, false, needed, document);
                if (!Double.isNaN(score))
                {
                    best = Math.max(best, score);
                    total += score;
                    any = true;
                }
            }
            return any ? best + shareOfOtherPaths * (total - best) : Double.NaN;
        }
        double sum = 0;
        int found = 0;
        for (List<RankedText.Term> terms : words)
        {
            float best = Float.NaN;
            float[] shares = new float[2];
            for (RankedText.Term term : terms)
            {
                TextDocument.Text text = document.text(term.path());
                int freq = text == null ? 0 : text.frequency(term.bytes());
                if (freq > 0)
                {
                    float part = ranked.part(term.path(), term.weight() * (1 - shareOfOtherPaths), freq, text.encodedLength());
                    if (Float.isNaN(best) || part > best)
                        best = part;
                    shares[term.path()] = Math.max(shares[term.path()], ranked.part(term.path(), term.weight() * shareOfOtherPaths, freq, text.encodedLength()));
                }
            }
            if (!Float.isNaN(best))
            {
                found++;
                sum += shareOfOtherPaths == 1 && !ranked.isAll() && minWords == 1 ? 0 : best;
                sum += shareOfOtherPaths == 0 ? 0 : shares[0] + (double) shares[1];
            }
            else if (ranked.isAll())
            {
                return Double.NaN;
            }
        }
        return found >= minWords ? sum : Double.NaN;
    }

    /**
     * Some words are in most texts, many in a few, and most texts are short.
     */
    private static String words(Random random, int most)
    {
        return IntStream.range(0, 1 + (int) (most * Math.pow(random.nextDouble(), 3)))
                        .mapToObj(i -> "w" + (int) Math.pow(2, 11 * random.nextDouble()))
                        .collect(Collectors.joining(" "));
    }

    @Test
    public void testWindowsOfRows() throws Exception
    {
        Random random = new Random(5);
        for (int rows : new int[]{ 1, 64, 65, 1000, 5000 })
        {
            List<Set<Integer>> words = new ArrayList<>();
            for (int i = 0; i < 12; i++)
            {
                double share = Math.pow(random.nextDouble(), 4);
                words.add(IntStream.range(0, rows).filter(row -> random.nextDouble() < share).boxed().collect(Collectors.toSet()));
            }
            // at the edges of windows
            words.add(IntStream.of(0, 63, 64, 127, 128, 640, 999, 1000, 1999, 4999).filter(row -> row < rows).boxed().collect(Collectors.toSet()));
            int[] expected = IntStream.range(0, rows).filter(row -> words.stream().anyMatch(ofWord -> ofWord.contains(row))).toArray();
            Stream<String> texts = IntStream.range(0, rows).mapToObj(row -> IntStream.range(0, words.size())
                                                                                     .filter(i -> words.get(i).contains(row))
                                                                                     .mapToObj(i -> "w" + i)
                                                                                     .collect(Collectors.joining(" ")));
            try (TextSegment segment = segment(texts))
            {
                List<Long> steps = new ArrayList<>();
                for (int window : new int[]{ 1, 64, 100, 1000, 1 << 18 })
                {
                    long[] spent = new long[1];
                    assertThat(walked(rowsOfTerms(segment, words.size(), window, spent), 0, random)).isEqualTo(boxed(expected));
                    steps.add(spent[0]);
                    for (int jump : new int[]{ 3, window, 2 * window + 1 })
                    {
                        // the same moves in the expected rows
                        long seed = random.nextLong();
                        assertThat(walked(rowsOfTerms(segment, words.size(), window, new long[1]), jump, new Random(seed)))
                                  .as("%d rows, windows of %d, jumps to %d", rows, window, jump)
                                  .isEqualTo(walked(expectedRows(expected), jump, new Random(seed)));
                    }
                }
                // lists that are read side by side take the same steps with any window
                if (rows == 5000)
                    assertThat(steps).doesNotHaveDuplicates();
            }
        }
    }

    /**
     * Only the longest list has rows after the first ones, and the search doesn't look at the others again up to the end.
     */
    @Test
    public void testListsThatEndEarly() throws Exception
    {
        int rows = 200_000;
        int words = 300;
        Stream<String> texts = IntStream.range(0, rows).mapToObj(row -> row % 500 == 0 ? "often" : row < 90_000 ? "w" + row % words : "none");
        try (TextSegment segment = segment(texts))
        {
            long[] spent = new long[1];
            TextReader reader = segment.reader(rows, steps -> spent[0] += steps, SearchSteps.ENTRY_OF_SEVERAL);
            HeldTerms held = new HeldTerms(segment, null, ONE_LIST_BESIDE_WINDOWS);
            RowsOfWords ofWords = new RowsOfWords(rows, held);
            ofWords.add(reader, reader.find(0, "often".getBytes(StandardCharsets.UTF_8)));
            for (V10SectionB.Entry term : terms(reader, words))
                ofWords.add(reader, term);
            ofWords.finish();
            RowIterator found = ofWords.open(reader, held, 100);
            for (int row = 0; row <= 90_000; row++)
                assertThat(found.next()).isEqualTo(row);
            reader.spend();
            long before = spent[0];
            assertThat(found.advance(rows - 1)).isEqualTo(RowIterator.END);
            reader.spend();
            assertThat(spent[0] - before).isLessThan(words - 1);
        }
    }

    private static List<V10SectionB.Entry> terms(TextReader reader, int words) throws IOException
    {
        List<V10SectionB.Entry> terms = new ArrayList<>();
        for (int i = 0; i < words; i++)
        {
            V10SectionB.Entry entry = reader.find(0, ("w" + i).getBytes(StandardCharsets.UTF_8));
            if (entry != null)
                terms.add(entry);
        }
        return terms;
    }

    private static RowIterator rowsOfTerms(TextSegment segment, int words, int window, long[] spent) throws IOException
    {
        TextReader reader = segment.reader(segment.rows(), steps -> spent[0] += steps, SearchSteps.ENTRY_OF_SEVERAL);
        HeldTerms held = new HeldTerms(segment, null, ONE_LIST_BESIDE_WINDOWS);
        RowsOfWords rows = new RowsOfWords(segment.rows(), held);
        for (V10SectionB.Entry term : terms(reader, words))
            rows.add(reader, term);
        rows.finish();
        RowIterator found = rows.open(reader, held, window);
        return found == null ? expectedRows(new int[0]) : found;
    }

    private static RowIterator expectedRows(int[] expected)
    {
        return new RowIterator()
        {
            private int next;

            @Override
            public int next()
            {
                return next < expected.length ? expected[next++] : END;
            }

            @Override
            public int advance(int row)
            {
                while (next < expected.length && expected[next] < row)
                    next++;
                return next();
            }
        };
    }

    private static List<Integer> walked(RowIterator rows, int jump, Random random) throws IOException
    {
        List<Integer> all = new ArrayList<>();
        int row = rows.next();
        while (row != RowIterator.END)
        {
            all.add(row);
            row = jump == 0 || random.nextBoolean() ? rows.next() : rows.advance(row + 1 + random.nextInt(jump));
        }
        return all;
    }

    @Test
    public void testFilterOfManyTermsInALargeSegment() throws Exception
    {
        int rows = 600_000;
        int[] expected = IntStream.concat(IntStream.of(0, 262_143, 262_144, 262_145, 524_287, 524_288, rows - 1),
                                          IntStream.range(0, rows).filter(row -> row % 100 == 7)).sorted().toArray();
        TextBatch batch = new TextBatch(paths);
        int entries = 0;
        for (int row : expected)
            batch.add(row, Texts.document(paths, "{\"a\": \"x word" + entries++ % 25 + "\"}"));
        try (TextSegment segment = write(rows, List.of(batch), List.of(row -> row)))
        {
            assertThat(allRows(segment.rows(query("wor", false, true), UNLIMITED))).isEqualTo(boxed(expected));
            assertThat(allRows(segment.rows(query("x wor", true, true), UNLIMITED))).isEqualTo(boxed(expected));
            assertThat(markedRows(segment.rows(query("wor", false, true), UNLIMITED), new Random(1))).isEqualTo(boxed(expected));
            String some = IntStream.range(0, 10).mapToObj(i -> "word" + i).collect(Collectors.joining(" "));
            assertThat(allRows(segment.rows(query(some, false, false), UNLIMITED)))
                      .isEqualTo(boxed(IntStream.range(0, expected.length).filter(i -> i % 25 < 10).map(i -> expected[i]).toArray()));

            long[] spent = new long[1];
            RowIterator found = segment.rows(query(some, false, false), steps -> spent[0] += steps);
            long before = spent[0];
            allRows(found);
            long least = entries * 10L / 25 * SearchSteps.ENTRY_OF_SEVERAL;
            assertThat(spent[0] - before).isBetween(least - 4096, least * 3);
        }
    }

    /**
     * Words in one of eight rows or more have bits beside their lists, which filters read.
     */
    @Test
    public void testRowsOfFrequentWords() throws Exception
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        TextPaths withPositions = new TextPaths(List.of(new TextPaths.Definition("a", "whitespace", null).withPositions(), new TextPaths.Definition("b", "whitespace", null)));
        for (TextPaths paths : List.of(this.paths, withPositions))
        {
            // the last page of bits is a whole one or a part
            int rows = paths == withPositions ? 40_003 : 3 << 15;
            Map<String, BitSet> expected = new TreeMap<>();
            for (String word : List.of("all", "few", "gap", "half", "most"))
                expected.put(word, new BitSet(rows));
            for (int i = 0; i < 25; i++)
                expected.put("x" + i, new BitSet(rows));
            expected.get("all").set(0, rows);
            // rows follow each other, so that some pages have all of them and some none
            expected.get("few").set(rows / 2, rows / 2 + rows / 8 + 1);
            // from two sources by turns
            List<TextSource> sources = List.of(new TextBatch(paths), new TextBatch(paths));
            for (int row = 0; row < rows; row++)
            {
                expected.get("gap").set(row, random.nextInt(9) == 0);
                expected.get("half").set(row, random.nextBoolean());
                expected.get("most").set(row, random.nextInt(20) != 0);
                for (int i = 0; i < 25; i++)
                    expected.get("x" + i).set(row, random.nextInt(i % 2 == 0 ? 6 : 200) == 0);
                StringBuilder text = new StringBuilder();
                for (Map.Entry<String, BitSet> word : expected.entrySet())
                    text.append(word.getValue().get(row) ? word.getKey() + ' ' : "");
                ((TextBatch) sources.get(row % 2)).add(row / 2, Texts.document(paths, "{\"a\": \"" + text + "\", \"b\": \"all\"}"));
            }
            // the first output has few rows
            int[] bounds = { 0, 100, rows };
            MemoryFiles[] files = { new MemoryFiles(), new MemoryFiles() };
            TextSegmentWriter.write(files, paths, bounds, CheckedSources.of(sources, UNLIMITED), List.of(row -> 2 * row, row -> 2 * row + 1), UNLIMITED);
            for (int output = 0; output < 2; output++)
            {
                try (TextSegment segment = TextSegment.open(files[output], paths))
                {
                    segment.validate(UNLIMITED);
                    checkRowsOfFrequentWords(segment, paths, expected, bounds[output], random, "output " + output + ", seed " + seed);
                }
            }
        }
    }

    /**
     * With the checksum of what is there, so that only the lists tell of it.
     */
    @Test
    public void testOtherBitsThanRows() throws Exception
    {
        TextBatch batch = batch(IntStream.range(0, 1000).mapToObj(row -> row % 3 == 0 ? "x y" : "x"));
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, batch.rows(), CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
        byte[] bits = files.bytes(TextFiles.BITS);
        ByteBuffer meta = ByteBuffer.wrap(files.bytes(TextFiles.META)).order(ByteOrder.LITTLE_ENDIAN);
        int place = 0;
        while (meta.getLong(place) != crc(bits, bits.length))
            place++;
        bits[bits.length / 2] ^= 1;
        files.replace(TextFiles.BITS, bits);
        meta.putLong(place, crc(bits, bits.length));
        int end = meta.capacity() - Long.BYTES;
        meta.putLong(end, crc(meta.array(), end));
        files.replace(TextFiles.META, meta.array());
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            assertThatExceptionOfType(CorruptTextException.class).isThrownBy(() -> segment.validate(UNLIMITED))
                                                                 .withMessageContaining("Other bits than the list");
        }
    }

    private static long crc(byte[] bytes, int length)
    {
        CRC32 crc = new CRC32();
        crc.update(bytes, 0, length);
        return crc.getValue();
    }

    private void checkRowsOfFrequentWords(TextSegment segment, TextPaths paths, Map<String, BitSet> expected, int first, Random random, String message) throws Exception
    {
        int rows = segment.rows();
        Map<String, BitSet> inSegment = new TreeMap<>();
        expected.forEach((word, all) -> inSegment.put(word, all.get(first, first + rows)));
        if (rows > 1000)
        {
            int path = paths.query("all", Map.of("a", 1f), Texts.words(false)).path(0);
            for (Map.Entry<String, BitSet> word : inSegment.entrySet())
            {
                assertThat(segment.hasBits(segment.words().find(path, word.getKey().getBytes(StandardCharsets.UTF_8)))).as(word.getKey() + ", " + message)
                                                                                                                       .isEqualTo(8L * word.getValue().cardinality() >= rows);
            }
        }
        for (String text : List.of("all", "few", "gap", "half", "most", "half few", "most half gap", "few gap", "x%"))
        {
            for (boolean isAll : new boolean[]{ true, false })
            {
                boolean isPattern = text.endsWith("%");
                List<String> words = isPattern ? inSegment.keySet().stream().filter(word -> word.startsWith("x")).collect(Collectors.toList()) : List.of(text.split(" "));
                BitSet matching = new BitSet(rows);
                matching.set(0, isAll && !isPattern ? rows : 0);
                for (String word : words)
                {
                    if (isAll && !isPattern)
                        matching.and(inSegment.get(word));
                    else
                        matching.or(inSegment.get(word));
                }
                List<Integer> wanted = matching.stream().boxed().collect(Collectors.toList());
                TextQuery query = isPattern ? paths.wordLike(text, null, false, List.of("a")) : paths.query(text, Map.of("a", 1f), Texts.words(isAll));
                String description = text + ", all: " + isAll + ", " + message;
                // many words are also read one after the other
                for (SearchLimit limit : List.of(UNLIMITED, ONE_LIST_BESIDE_WINDOWS))
                {
                    assertThat(allRows(segment.rows(query, limit))).as(description).isEqualTo(wanted);
                    assertThat(markedRows(segment.rows(query, limit), random)).as(description).isEqualTo(wanted);
                }
                long seedOfJumps = random.nextLong();
                assertThat(rows(segment.rows(query, UNLIMITED), new Random(seedOfJumps))).as(description)
                                                                                         .isEqualTo(rows(expectedRows(matching.stream().toArray()), new Random(seedOfJumps)));
            }
        }
    }

    /**
     * Some of the words are in most rows, some in a few hundred, whose lists are read one after the other, and very many in a few rows only.
     */
    @Test
    public void testRowsOfRandomPatterns() throws Exception
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        int rows = 5000 + random.nextInt(10_000);
        String[][] texts = new String[rows][];
        TextBatch batch = new TextBatch(paths);
        MemoryText memory = new MemoryText(paths);
        for (int row = 0; row < rows; row++)
        {
            texts[row] = new String[random.nextInt(8)];
            for (int i = 0; i < texts[row].length; i++)
                texts[row][i] = (random.nextInt(6) == 0 ? "s" : "t") + (random.nextInt(3) == 0 ? random.nextInt(rows) : (int) (Math.pow(random.nextDouble(), 6) * 200));
            TextDocument document = Texts.document(paths, texts[row].length == 0 ? "{}" : "{\"a\": \"" + String.join(" ", texts[row]) + "\"}");
            batch.add(row, document);
            memory.add(document);
        }
        try (TextSegment segment = write(rows, List.of(batch), List.of(row -> row)))
        {
            for (String pattern : List.of("t%", "s%", "t1%", "t12%", "%1", "%2%", "_1_", "t1_2%", "%", "u%", "%x"))
            {
                Pattern expression = Pattern.compile(pattern.replace("%", ".*").replace('_', '.'));
                List<Integer> expected = new ArrayList<>();
                for (int row = 0; row < rows; row++)
                {
                    if (Arrays.stream(texts[row]).anyMatch(word -> expression.matcher(word).matches()))
                        expected.add(row);
                }
                TextQuery query = paths.wordLike(pattern, null, false, List.of("a"));
                for (TextIndex index : List.of(segment, memory))
                {
                    String description = pattern + " in " + index.getClass().getSimpleName() + ", seed " + seed;
                    assertThat(allRows(rowsOf(index, query))).as(description).isEqualTo(expected);
                    Random jumps = new Random(seed);
                    List<Integer> passed = rows(expectedRows(expected.stream().mapToInt(row -> row).toArray()), jumps);
                    assertThat(rows(rowsOf(index, query), new Random(seed))).as(description).isEqualTo(passed);
                    assertThat(markedRows(rowsOf(index, query), random)).as(description).isEqualTo(expected);
                }

                // what is known of the words after the estimate is used for the rows, more than once
                for (long rowsLeft : new long[]{ 0, 3, rows })
                {
                    TextMatches matches = segment.matches(query, UNLIMITED);
                    assertThat(matches.expectedRows(rowsLeft)).as(pattern + ", seed " + seed).isBetween((long) expected.size(), (long) rows);
                    assertThat(allRows(matches.rows())).as(pattern + ", seed " + seed).isEqualTo(expected);
                    assertThat(allRows(matches.rows())).as(pattern + ", seed " + seed).isEqualTo(expected);
                    matches.forget();
                    assertThat(allRows(matches.rows())).as(pattern + ", seed " + seed).isEqualTo(expected);
                }
            }
        }
    }

    private static RowIterator rowsOf(TextIndex index, TextQuery query) throws IOException
    {
        return index instanceof TextSegment ? ((TextSegment) index).rows(query, UNLIMITED) : ((MemoryText) index).rows(query, UNLIMITED);
    }

    /**
     * Other conditions leave few rows, which are read then, or tell that there are more here.
     */
    @Test
    public void testEstimateEndsBeforeTheLastWord() throws Exception
    {
        int rows = 20_000;
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> "word" + row + " u" + row)))
        {
            // the number of rows isn't stored for so many characters
            TextQuery query = paths.wordLike("word%", null, false, List.of("a"));
            long[] spent = new long[1];
            assertThat(segment.matches(query, steps -> spent[0] += steps).expectedRows(rows)).isEqualTo(rows);
            long all = spent[0];
            spent[0] = 0;
            assertThat(segment.matches(query, steps -> spent[0] += steps).expectedRows(100)).isEqualTo(rows);
            assertThat(spent[0]).isLessThan(all / 10);
        }
    }

    /**
     * A search waits for one read to know that the pages aren't in memory, then once for all that it asks for.
     */
    @Test
    public void testPagesAreAskedForBefore() throws Exception
    {
        int rows = 100_000;
        TextBatch batch = batch(IntStream.range(0, rows).mapToObj(row -> "often s" + row % 500 + (row % 40 == 0 ? " some" : "") + (row == 77_777 ? " once" : "")));
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
        int pagesOfLengths = (rows >> 12) + 1;
        // as if no page were in memory
        TextAhead.slowReadNanos = -1;
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            for (TextQuery query : List.of(query("s7", false, false), query("some s7", false, false), query("some s40", true, false), query("s1", false, true)))
            {
                RankedText ranked = ranked(query, true, segment);
                files.forgetPages();
                assertThat(hits(segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), UNLIMITED))).hasSize(10);
                assertThat(files.asked(TextFiles.LENGTHS)).isBetween(pagesOfLengths, pagesOfLengths + 1);
                assertThat(files.readBefore(TextFiles.LENGTHS)).isZero();
                assertThat(files.asked(TextFiles.ROWS)).isPositive();
                assertThat(files.readBefore(TextFiles.ROWS)).isLessThanOrEqualTo(1);

                files.forgetPages();
                assertThat(allRows(segment.rows(query, UNLIMITED))).isNotEmpty();
                assertThat(files.asked(TextFiles.LENGTHS)).isZero();
                assertThat(files.asked(TextFiles.ROWS)).isPositive();
                assertThat(files.readBefore(TextFiles.ROWS)).isLessThanOrEqualTo(1);
            }

            // the length of one row
            RankedText ranked = ranked(query("once", false, false), false, segment);
            files.forgetPages();
            assertThat(hits(segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), UNLIMITED))).hasSize(1);
            assertThat(files.asked(TextFiles.LENGTHS)).isZero();
            assertThat(files.readBefore(TextFiles.LENGTHS)).isEqualTo(1);

            // only what a filter leaves of the lengths, and some of a long list
            ranked = ranked(query("often", false, false), false, segment);
            files.forgetPages();
            Filter filter = new Filter(50_000, 60_000, IntStream.range(50_000, 60_000).toArray());
            assertThat(hits(segment.ranked(ranked, null, arrays).best(10, filter, null, new WorstScore(), UNLIMITED))).hasSize(10);
            assertThat(files.asked(TextFiles.LENGTHS)).isBetween(3, 4);
            assertThat(files.readBefore(TextFiles.LENGTHS)).isZero();

            // all are in memory
            TextAhead.slowReadNanos = Long.MAX_VALUE;
            files.forgetPages();
            assertThat(hits(segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), UNLIMITED))).hasSize(10);
            assertThat(files.asked(TextFiles.LENGTHS) + files.asked(TextFiles.ROWS)).isZero();
        }
        finally
        {
            TextAhead.slowReadNanos = SLOW_READ_NANOS;
        }
    }

    /**
     * Thousands of terms stand for a word, more than lists of rows are read side by side or fewer, and more rows are looked at
     * than fit into a chunk.
     */
    @Test
    public void testVeryManyTerms() throws Exception
    {
        int rows = TextSearch.CHUNK + 1000;
        // every fifth row has a word of its own that begins with a p, a third of them with pb
        String[] texts = IntStream.range(0, rows).mapToObj(row -> row % 5 == 0 ? "p" + (row % 15 == 0 ? "bcde" : "a") + row + " x" : "x").toArray(String[]::new);
        try (TextSegment segment = segment(Stream.of(texts)))
        {
            for (String prefix : List.of("pa", "pb"))
            {
                for (boolean isAll : new boolean[]{ true, false })
                {
                    TextQuery query = query("x " + prefix, isAll, true);
                    RankedText ranked = ranked(query, true, segment);
                    int terms = ranked.termsIn(segment, UNLIMITED).get(1).size();
                    if (prefix.equals("pa"))
                        assertThat(terms).isGreaterThan(TextSearch.MAX_OPEN_TERMS);
                    else
                        assertThat(terms).isBetween(4000, TextSearch.MAX_OPEN_TERMS - 1);
                    TextScorer scorer = new TextScorer(ranked);
                    int[] kept = IntStream.range(0, rows).filter(row -> row % 7 == 0).toArray();
                    for (Filter filter : new Filter[]{ null, new Filter(0, rows, kept), new Filter(0, rows, kept, kept, Long.MAX_VALUE) })
                    {
                        List<Hit> expected = IntStream.range(0, rows)
                                                      .filter(row -> filter == null || row % 7 == 0)
                                                      .mapToObj(row -> new Hit(row, scorer.score(Texts.document(paths, "{\"a\": \"" + texts[row] + "\"}"))))
                                                      .filter(hit -> !Float.isNaN(hit.score))
                                                      .sorted()
                                                      .limit(3000)
                                                      .collect(Collectors.toList());
                        assertThat(expected).hasSizeGreaterThan(600);
                        assertThat(hits(segment.ranked(ranked, null, arrays).best(3000, filter, null, new WorstScore(), UNLIMITED))).isEqualTo(expected);
                    }
                    int[] matching = IntStream.range(0, rows).filter(row -> !isAll || texts[row].startsWith(prefix)).toArray();
                    assertThat(allRows(segment.rows(query, UNLIMITED))).isEqualTo(boxed(matching));
                    assertThat(segment.expectedRows(query, UNLIMITED)).isEqualTo(matching.length);
                }
            }

            // the rows of the filter are fewer than all, though more than those that have one of the terms
            for (String text : List.of("pa", "x pa"))
            {
                RankedText ranked = ranked(query(text, false, true), true, segment);
                Filter filter = new Filter(0, rows, IntStream.range(0, rows).filter(row -> row % 4 == 0).toArray());
                assertThat(hits(segment.ranked(ranked, null, arrays).best(10, filter, null, new WorstScore(), UNLIMITED))).hasSize(10).allMatch(hit -> hit.row % 4 == 0 && texts[hit.row].startsWith("pa"));
                // the short lists of a word that is alone are read at once
                if (!text.equals("pa"))
                    assertThat(filter.isListed).isTrue();
            }
        }
    }

    /**
     * As "can the", a frequent word and the start of others, of which a row has several. The best rows are known early, so the
     * search looks at each of the 200 terms again and again whether the block that it is in can have better ones.
     */
    @Test
    public void testStepsOfManyTerms() throws Exception
    {
        Random random = new Random(3);
        long entries = 0;
        List<String> texts = new ArrayList<>();
        for (int row = 0; row < 60_000; row++)
        {
            StringBuilder text = new StringBuilder("y" + " x".repeat(1 + random.nextInt(4)));
            Set<Integer> terms = new HashSet<>();
            for (int i = random.nextInt(4); i > 0; i--)
            {
                // some of them in nearly every row, and most of them rare
                int term = (int) Math.exp(random.nextDouble() * Math.log(200));
                terms.add(term);
                text.append(" pre").append(term);
            }
            entries += 1 + terms.size();
            texts.add(text.append(" y".repeat(random.nextInt(60))).toString());
        }
        try (TextSegment segment = segment(texts.stream()))
        {
            RankedText ranked = ranked(query("x pre", true, true), false, segment);
            long[] spent = new long[1];
            assertThat(hits(segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), steps -> spent[0] += steps))).hasSize(10);
            assertThat(spent[0]).isLessThan(entries * SearchSteps.RANKED_ENTRY * 3 / 2);
        }
    }

    /**
     * Each segment starts with the worst score that the others have reached, and none loses a row by that.
     */
    @Test
    public void testSegmentsSideBySide() throws Exception
    {
        Random random = new Random(3);
        List<TextSegment> segments = new ArrayList<>();
        for (int i = 0; i < 8; i++)
            segments.add(segment(Stream.generate(() -> "x" + Strings.repeat(" y", random.nextInt(12))).limit(3000)));
        RankedText ranked = ranked(query("x y", false, false), false, segments.toArray(new TextIndex[0]));
        ExecutorService threads = Executors.newFixedThreadPool(4);
        try
        {
            List<List<Hit>> all = new ArrayList<>();
            for (TextSegment segment : segments)
                all.add(hits(segment.ranked(ranked, null, arrays).best(50, null, null, new WorstScore(), UNLIMITED)));
            List<String> expected = best(all);
            for (int round = 0; round < 30; round++)
            {
                WorstScore worst = new WorstScore();
                List<Future<List<Hit>>> futures = new ArrayList<>();
                for (TextSegment segment : segments)
                    futures.add(threads.submit(() -> hits(segment.ranked(ranked, null, new SearchArrays()).best(50, null, null, worst, UNLIMITED))));
                List<List<Hit>> found = new ArrayList<>();
                for (Future<List<Hit>> future : futures)
                    found.add(future.get());
                assertThat(best(found)).isEqualTo(expected);
            }
        }
        finally
        {
            threads.shutdown();
            for (TextSegment segment : segments)
                segment.close();
        }
    }

    /**
     * @return the best 50 with the number of their segment
     */
    private static List<String> best(List<List<Hit>> bySegment)
    {
        return IntStream.range(0, bySegment.size())
                        .boxed()
                        .flatMap(i -> bySegment.get(i).stream().map(hit -> Pair.create(hit, i)))
                        .sorted((x, y) -> x.left.score == y.left.score ? x.right.equals(y.right) ? x.left.row - y.left.row : x.right - y.right
                                                                       : Float.compare(y.left.score, x.left.score))
                        .limit(50)
                        .map(pair -> pair.right + "/" + pair.left)
                        .collect(Collectors.toList());
    }

    /**
     * What a search has left in the arrays when it was stopped doesn't change the next one.
     */
    @Test
    public void testSearchAfterStoppedOne() throws Exception
    {
        Random random = new Random(5);
        List<String> texts = new ArrayList<>();
        for (int row = 0; row < 20_000; row++)
            texts.add("x".repeat(random.nextInt(2)) + " y".repeat(random.nextInt(4)) + " z".repeat(random.nextInt(3)) + " a".repeat(random.nextInt(20)));
        int[] few = IntStream.range(0, texts.size() / 100).map(i -> i * 100).toArray();
        try (TextSegment segment = segment(texts.stream()))
        {
            RankedText ranked = ranked(query("x y z", false, false), false, segment);
            for (Filter filter : Arrays.asList(null, new Filter(0, texts.size(), few)))
            {
                long[] all = new long[1];
                List<Hit> expected = hits(segment.ranked(ranked, null, new SearchArrays()).best(100, filter, null, new WorstScore(), steps -> all[0] += steps));
                for (int i = 1; i < 20; i++)
                {
                    long[] left = { all[0] * i / 20 };
                    SearchLimit exceeded = steps -> {
                        left[0] -= steps;
                        if (left[0] < 0)
                            throw new IllegalStateException("enough");
                    };
                    if (filter != null)
                        filter.restart();
                    assertThatIllegalStateException().isThrownBy(() -> segment.ranked(ranked, null, arrays).best(100, filter, null, new WorstScore(), exceeded));
                    if (filter != null)
                        filter.restart();
                    assertThat(hits(segment.ranked(ranked, null, arrays).best(100, filter, null, new WorstScore(), UNLIMITED))).isEqualTo(expected);
                }
            }
        }
    }

    /**
     * Two words that no row has together: nothing is found, and still the search says what it does.
     */
    @Test
    public void testWorkIsSpentWhenNothingIsFound() throws Exception
    {
        int rows = 200_000;
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> row % 2 == 0 ? "x" : "y")))
        {
            TextQuery query = query("x y", true, false);
            RankedText ranked = ranked(query, false, segment);
            int[] spent = new int[2];
            SearchLimit work = steps -> {
                assertThat(steps).isLessThanOrEqualTo(1 << 16);
                spent[0] += steps;
                spent[1]++;
            };
            assertThat(hits(segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), work))).isEmpty();
            assertThat(spent[0]).isBetween(rows * SearchSteps.RANKED_ENTRY / 2, 2 * rows * SearchSteps.RANKED_ENTRY);
            assertThat(spent[1]).isGreaterThan(rows / 2 / (1 << 16));
            spent[0] = 0;
            assertThat(allRows(segment.rows(query, work))).isEmpty();
            assertThat(spent[0]).isGreaterThan(rows / 2);

            SearchLimit exceeded = steps -> {
                throw new IllegalStateException("enough");
            };
            assertThatIllegalStateException().isThrownBy(() -> segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), exceeded));
            assertThatIllegalStateException().isThrownBy(() -> allRows(segment.rows(query, exceeded)));
            MemoryFiles[] files = { new MemoryFiles(), new MemoryFiles() };
            CheckedSources sources = CheckedSources.of(List.of(segment), UNLIMITED);
            int[] bounds = { 0, rows / 2, rows };
            assertThatIllegalStateException().isThrownBy(() -> TextSegmentWriter.write(files, paths, bounds, sources, List.of(row -> row), exceeded));
            for (MemoryFiles output : files)
                assertThat(output.synced()).doesNotContain(TextFiles.META);

            spent[0] = 0;
            CheckedSources.of(List.of(segment), work);
            assertThat(spent[0]).isPositive();
            assertThatIllegalStateException().isThrownBy(() -> CheckedSources.of(List.of(segment), exceeded));
        }
    }

    @Test
    public void testMergeReadsBothPathsFromOpenFiles() throws Exception
    {
        MemoryFiles files = new MemoryFiles();
        TextDocument document = Texts.document(paths, "{\"a\": \"first\", \"b\": \"second\"}");
        TextBatch batch = new TextBatch(paths);
        batch.add(0, document);
        TextSegmentWriter.write(files, paths, 1, CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            assertContents(segment, 0, new TextDocument[]{ document });
            for (String name : TextFiles.names(paths))
                files.delete(name);
            assertContents(segment, 1, new TextDocument[]{ document });
        }
    }

    @Test
    public void testDamagedFiles() throws Exception
    {
        TextBatch batch = batch(IntStream.range(0, 2000).mapToObj(row -> "x y" + row % 100 + " z" + row + (row % 2 == 0 ? " w" : "")));
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, batch.rows(), CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
        Random random = new Random(1);
        for (String name : TextFiles.names(paths))
        {
            byte[] bytes = files.bytes(name);
            for (int i = 0; i < 40; i++)
            {
                byte[] damaged;
                if (bytes.length == 0)
                {
                    damaged = new byte[]{ 1 };
                }
                else
                {
                    damaged = i % 4 == 0 ? Arrays.copyOf(bytes, random.nextInt(bytes.length)) : bytes.clone();
                    if (i % 4 != 0)
                        damaged[random.nextInt(damaged.length)] ^= (byte) (1 + random.nextInt(255));
                }
                files.replace(name, damaged);
                assertThatExceptionOfType(CorruptTextException.class).as(name).isThrownBy(() -> {
                    try (TextSegment segment = TextSegment.open(files, paths))
                    {
                        segment.validate(UNLIMITED);
                    }
                }).matches(e -> e.source() == -1);
            }
            files.replace(name, bytes);
        }
        TextSegment.open(files, paths).close();

        // made for other paths, or not finished
        for (TextPaths other : List.of(paths("whitespace", "a"), paths("standard", PATHS)))
            assertThatExceptionOfType(CorruptTextException.class).isThrownBy(() -> TextSegment.open(files, other)).withMessageContaining("other paths");
        files.delete(TextFiles.META);
        assertThatExceptionOfType(IOException.class).isThrownBy(() -> TextSegment.open(files, paths));
    }

    /**
     * Two filters can pass over all of them without a row that both have.
     */
    @Test
    public void testRowsOfRareWordsTakeSteps() throws Exception
    {
        int rows = 50_000;
        TextBatch batch = new TextBatch(paths);
        MemoryText memory = new MemoryText(paths);
        for (int row = 0; row < rows; row++)
        {
            // with the lists of four words the rows in memory are read in blocks
            TextDocument document = Texts.document(paths, "{\"a\": \"t" + row + (row < 100 ? " t_1 t_2 t_3 t_4" : "") + "\"}");
            batch.add(row, document);
            memory.add(document);
        }
        TextQuery query = paths.wordLike("t%", null, false, List.of("a"));
        try (TextSegment segment = write(rows, List.of(batch), List.of(row -> row)))
        {
            for (TextIndex index : List.of(segment, memory))
            {
                long[] spent = new long[1];
                SearchLimit limit = steps -> spent[0] += steps;
                RowIterator found = index == segment ? segment.rows(query, limit) : memory.rows(query, limit);
                long before = spent[0];
                assertThat(allRows(found)).hasSize(rows);
                assertThat(spent[0] - before).as(index.getClass().getSimpleName()).isGreaterThan(rows * 9L / 10 * SearchSteps.ENTRY_OF_SEVERAL);
            }
            assertThat(segment.blocksOfPatterns(query)).isGreaterThan(10);
            assertThat(segment.blocksOfPatterns(paths.wordLike("%", null, false, List.of("a")))).isZero();
        }
    }

    /**
     * The estimate reads the words before the rows are asked for.
     */
    @Test
    public void testEstimateOfDamagedWords() throws Exception
    {
        Random random = new Random(3);
        TextBatch batch = batch(IntStream.range(0, 5000).mapToObj(row -> "word" + row + " word" + row % 7));
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, batch.rows(), CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
        for (String name : List.of(TextFiles.WORDS, TextFiles.TREE))
        {
            byte[] bytes = files.bytes(name);
            int from = name.equals(TextFiles.TREE) ? 0 : TextWordsWriter.DATA_HEADER_BYTES;
            int length = bytes.length - from;
            int failures = 0;
            for (int i = 0; i < 300; i++)
            {
                byte[] damaged = bytes.clone();
                for (int j = 0; j < 20; j++)
                    damaged[from + random.nextInt(length)] = (byte) random.nextInt(256);
                files.replace(name, damaged);
                try (TextSegment segment = TextSegment.open(files, paths))
                {
                    try
                    {
                        for (String pattern : List.of("word%", "%1%", "w%2"))
                            segment.matches(paths.wordLike(pattern, null, false, List.of("a")), UNLIMITED).expectedRows(5000);
                    }
                    catch (CorruptTextException e)
                    {
                        failures++;
                    }
                    catch (AssertionError e)
                    {
                        // the trie has assertions of its own, which find some of the damage
                        assertThat(e.getStackTrace()[0].getClassName()).startsWith("org.apache.cassandra.io.tries");
                    }
                }
            }
            assertThat(failures).as(name).isPositive();
            files.replace(name, bytes);
        }
    }

    /**
     * Another part of the filter can give back memory after the rows didn't fit.
     */
    @Test
    public void testRowsFitAfterARefusal() throws Exception
    {
        int rows = 100_000;
        try (TextSegment segment = segment(IntStream.range(0, rows).mapToObj(row -> "t" + row)))
        {
            long[] most = new long[]{ rows / Byte.SIZE - 1 };
            long[] held = new long[1];
            TextMatches matches = segment.matches(paths.wordLike("t%", null, false, List.of("a")), limitOf(most, held));
            assertThatThrownBy(matches::rows).isInstanceOf(FilterTooLargeException.class);
            assertThat(held[0]).isZero();
            most[0] = 2 * most[0];
            assertThat(allRows(matches.rows())).hasSize(rows);
        }

        // some of the lists fit
        try (TextSegment segment = segment(IntStream.range(0, 10_000).mapToObj(row -> "t" + row % 10)))
        {
            long[] most = new long[]{ 3 * SearchLimit.BYTES_OF_AN_OPEN_LIST };
            long[] held = new long[1];
            TextMatches matches = segment.matches(paths.wordLike("t%", null, false, List.of("a")), limitOf(most, held));
            assertThat(matches.expectedRows(10_000)).isEqualTo(10_000);
            long before = held[0];
            assertThatThrownBy(matches::rows).isInstanceOf(FilterTooLargeException.class);
            assertThat(held[0]).isEqualTo(before);
            most[0] = 1 << 20;
            assertThat(allRows(matches.rows())).hasSize(10_000);
        }

        // the rows of the first word fit
        try (TextSegment segment = segment(IntStream.range(0, 10_000).mapToObj(row -> row < 26 ? "alph" + (char) ('a' + row) + " bet" + (char) ('a' + row) : "none")))
        {
            TextQuery query = paths.query("alphz betz", Map.of("a", 1f), Texts.options(true, 1, false));
            long[] most = new long[]{ 1 << 20 };
            long[] held = new long[1];
            assertThat(segment.matches(query, limitOf(most, held)).expectedRows(10_000)).isPositive();
            assertThat(held[0]).isPositive();
            most[0] = held[0];
            assertThatThrownBy(() -> segment.matches(query, limitOf(most, held)).expectedRows(10_000)).isInstanceOf(FilterTooLargeException.class);
            assertThat(held[0]).isZero();
        }
    }

    private static SearchLimit limitOf(long[] most, long[] held)
    {
        return new SearchLimit()
        {
            @Override
            public void spend(int steps)
            {
            }

            @Override
            public void hold(Object of, Object part, long bytes)
            {
                if (bytes > most[0])
                    throw new FilterTooLargeException(bytes + " bytes");
                held[0] = Math.max(held[0], bytes);
            }

            @Override
            public void releaseTo(Object of, Object part, long bytes)
            {
                held[0] = Math.min(held[0], bytes);
            }
        };
    }

    /**
     * The files are not read whole when they are opened, so a search can be the first to meet the damage. It must not end
     * with an exception that says nothing of it.
     */
    @Test
    public void testSearchOfDamagedLists() throws Exception
    {
        Random random = new Random(1);
        TextBatch batch = batch(IntStream.range(0, 3000).mapToObj(row -> "x" + Strings.repeat(" y", random.nextInt(5))));
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, batch.rows(), CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
        TextQuery query = query("x y", false, false);
        TextQuery phrase = paths.phrase("x y y", PATHS[0], 0).exact();
        RankedText ranked;
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            ranked = ranked(query, false, segment);
        }
        for (String name : List.of(TextFiles.ROWS, TextFiles.POSITIONS))
        {
            byte[] bytes = files.bytes(name);
            int payloadLen = bytes.length - TextWordsWriter.DATA_HEADER_BYTES;
            int failures = 0;
            for (int i = 0; i < 500; i++)
            {
                byte[] damaged = bytes.clone();
                for (int j = 0; j < 20; j++)
                    damaged[TextWordsWriter.DATA_HEADER_BYTES + random.nextInt(payloadLen)] = (byte) random.nextInt(256);
                files.replace(name, damaged);
                try (TextSegment segment = TextSegment.open(files, paths))
                {
                    try
                    {
                        segment.ranked(ranked, null, arrays).best(10, null, null, new WorstScore(), UNLIMITED);
                        allRows(segment.rows(query, UNLIMITED));
                        allRows(segment.rows(phrase, UNLIMITED));
                    }
                    catch (CorruptTextException e)
                    {
                        failures++;
                    }
                }
            }
            assertThat(failures).as(name).isPositive();
            files.replace(name, bytes);
        }
    }

    @Test
    public void testDamagedSourceIsReplaced() throws Exception
    {
        TextBatch first = batch(IntStream.range(0, 500).mapToObj(row -> "x" + row));
        TextBatch second = batch(IntStream.range(0, 500).mapToObj(row -> "x y" + row));
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, 500, CheckedSources.of(List.of(second), UNLIMITED), List.of(row -> row), UNLIMITED);
        byte[] damaged = files.bytes(TextFiles.ROWS);
        damaged[damaged.length / 2] ^= 1;
        files.replace(TextFiles.ROWS, damaged);

        List<RowMap> maps = List.of(row -> 2 * row, row -> 2 * row + 1);
        try (TextSegment source = TextSegment.open(files, paths))
        {
            assertThatExceptionOfType(CorruptTextException.class).isThrownBy(() -> write(1000, List.of(first, source), maps))
                                                                 .matches(e -> e.source() == 1);
        }
        try (TextSegment segment = write(1000, List.of(first, second), maps))
        {
            assertThat(allRows(segment.rows(query("x7 y7", false, false), UNLIMITED))).containsExactly(14, 15);
        }
    }

    /**
     * What reads all of a file mustn't take the space of what searches need.
     */
    @Test
    public void testWholeReads() throws Exception
    {
        TextBatch batch = batch(IntStream.range(0, 20_000).mapToObj(row -> "x y" + row % 300));
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, batch.rows(), CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
        try (TextSegment segment = TextSegment.open(files, paths))
        {
            files.forgetPages();
            segment.validate(UNLIMITED);
            write(batch.rows(), List.of(segment), List.of(row -> row)).close();
            for (String name : TextFiles.names(paths))
                assertThat(files.readBefore(name)).as(name).isZero();
        }
    }

    @Test
    public void testBatch()
    {
        TextBatch batch = batch(Stream.of("x", "y"));
        long bytes = batch.usedBytes();
        assertThat(bytes).isPositive();
        assertThatIllegalArgumentException().isThrownBy(() -> batch.add(1, null));
        batch.add(5, Texts.document(paths, "{\"a\": \"" + IntStream.range(0, 5000).mapToObj(i -> "z" + i).collect(Collectors.joining(" ")) + "\"}"));
        assertThat(batch.rows()).isEqualTo(6);
        assertThat(batch.usedBytes()).isGreaterThan(bytes + 5000 * 16);
        batch.words(0);
        assertThatIllegalStateException().isThrownBy(() -> batch.add(6, Texts.document(paths, "{\"a\": \"x\"}")));
    }

    private TextSegment write(int rows, List<TextSource> sources, List<RowMap> maps) throws IOException
    {
        return write(paths, rows, sources, maps);
    }

    private static TextSegment write(TextPaths paths, int rows, List<TextSource> sources, List<RowMap> maps) throws IOException
    {
        MemoryFiles files = new MemoryFiles();
        TextSegmentWriter.write(files, paths, rows, CheckedSources.of(sources, UNLIMITED), maps, UNLIMITED);
        assertThat(files.synced()).isEqualTo(TextFiles.names(paths));
        return TextSegment.open(files, paths);
    }

    private static void assertContents(TextSegment segment, int path, TextDocument[] rows) throws IOException
    {
        SortedMap<byte[], SortedMap<Integer, Integer>> expected = new TreeMap<>(Arrays::compareUnsigned);
        SortedMap<Integer, Byte> expectedLengths = new TreeMap<>();
        for (int row = 0; row < rows.length; row++)
        {
            TextDocument.Text text = rows[row] == null ? null : rows[row].text(path);
            if (text == null)
                continue;
            expectedLengths.put(row, text.encodedLength());
            for (int i = 0; i < text.size(); i++)
                expected.computeIfAbsent(text.word(i), word -> new TreeMap<>()).put(row, text.frequency(i));
        }

        SortedMap<Integer, Byte> lengths = new TreeMap<>();
        TextSource.Lengths values = segment.lengths(path);
        for (int row = values.next(); row != RowIterator.END; row = values.next())
            lengths.put(row, values.length());
        assertThat(lengths).isEqualTo(expectedLengths);
        assertThat(segment.documents(path)).isEqualTo(lengths.size());
        assertThat(segment.length(path)).isEqualTo(lengths.values().stream().mapToLong(TextDocument::decodedLength).sum());

        TextSource.SourceWords words = segment.words(path);
        Words list = segment.wordList(path);
        assertThat(list.seek(ByteBuffer.allocate(0))).isEqualTo(!expected.isEmpty());
        for (Map.Entry<byte[], SortedMap<Integer, Integer>> entry : expected.entrySet())
        {
            assertThat(words.next()).isEqualTo(new BytesRef(entry.getKey()));
            SortedMap<Integer, Integer> found = new TreeMap<>();
            TextSource.WordRows ofWord = words.rows();
            for (int row = ofWord.next(); row != RowIterator.END; row = ofWord.next())
            {
                found.put(row, ofWord.frequency());
                WordPositions positions = rows[row].text(path).positions();
                if (positions == null || row % 3 == 0)
                    continue;
                DataOutputBuffer bytes = new DataOutputBuffer();
                ofWord.writePositions(bytes);
                int word = indexOf(rows[row].text(path), entry.getKey());
                assertThat(bytes.toByteArray()).isEqualTo(Arrays.copyOfRange(positions.bytes, positions.offsets[word], positions.offsets[word + 1]));
            }
            assertThat(found).isEqualTo(entry.getValue());
            assertThat(segment.documents(path, entry.getKey())).isEqualTo(found.size());
            assertThat(ByteBufferUtil.getArray(list.word())).isEqualTo(entry.getKey());
            assertThat(list.documents()).isEqualTo(found.size());
            list.next();
        }
        assertThat(words.next()).isNull();
        assertThat(segment.documents(path, "x".getBytes(StandardCharsets.UTF_8))).isZero();
    }

    private static int indexOf(TextDocument.Text text, byte[] word)
    {
        return IntStream.range(0, text.size()).filter(i -> Arrays.equals(text.unsorted(i), word)).findFirst().orElseThrow();
    }

    private static List<Integer> boxed(int[] rows)
    {
        return IntStream.of(rows).boxed().collect(Collectors.toList());
    }

    private static List<Integer> allRows(RowIterator rows) throws IOException
    {
        List<Integer> all = new ArrayList<>();
        for (int row = rows.next(); row != RowIterator.END; row = rows.next())
            all.add(row);
        return all;
    }

    /**
     * Marks them for windows of any length, and takes some one by one between these.
     */
    private static List<Integer> markedRows(RowIterator rows, Random random) throws IOException
    {
        List<Integer> all = new ArrayList<>();
        int row = rows.next();
        while (row != RowIterator.END)
        {
            int first = row - random.nextInt(Math.min(row + 1, 70));
            int end = row + 1 + random.nextInt(1 << random.nextInt(18));
            long[] marks = new long[end - first + Long.SIZE - 1 >> 6];
            int next = rows.mark(marks, first, end, row);
            BitSet.valueOf(marks).stream().forEach(mark -> all.add(first + mark));
            row = next;
            while (row != RowIterator.END && random.nextBoolean())
            {
                all.add(row);
                // no other row is before the next one that was asked for
                row = random.nextBoolean() ? rows.next() : rows.advance(row + 1);
            }
        }
        return all;
    }

    /**
     * Skips over some.
     */
    private static List<Integer> rows(RowIterator rows, Random random) throws IOException
    {
        List<Integer> all = new ArrayList<>();
        for (int row = rows.next(); row != RowIterator.END; row = random.nextBoolean() ? rows.next() : rows.advance(row + 1 + random.nextInt(200)))
            all.add(row);
        return all;
    }

    private static List<Hit> hits(ScoredRows rows) throws IOException
    {
        List<Hit> hits = new ArrayList<>();
        while (rows.next())
            hits.add(new Hit(rows.row(), rows.score()));
        rows.close();
        return hits;
    }

    private static final class Hit implements Comparable<Hit>, After
    {
        private final int row;
        private final float score;

        private Hit(int row, float score)
        {
            this.row = row;
            this.score = score;
        }

        @Override
        public float score()
        {
            return score;
        }

        @Override
        public boolean isAfter(int other)
        {
            return other > row;
        }

        @Override
        public int compareTo(Hit other)
        {
            int order = Float.compare(other.score, score);
            return order == 0 ? Integer.compare(row, other.row) : order;
        }

        @Override
        public boolean equals(Object other)
        {
            return other instanceof Hit && compareTo((Hit) other) == 0;
        }

        @Override
        public int hashCode()
        {
            return row;
        }

        @Override
        public String toString()
        {
            return row + "=" + score + " (" + Integer.toHexString(Float.floatToIntBits(score)) + ')';
        }
    }

    /**
     * Fails when it is asked in another way than it has to be.
     */
    private static final class Filter implements RowFilter
    {
        private final int first;
        private final int end;
        private final int[] kept;
        /** With some that don't match. */
        private final int[] listed;
        private final long cost;
        private boolean isListed;
        private boolean isCheap = true;
        private Runnable onStart = () -> {};
        private int tested;
        private int starts;
        private int lastRow;

        private Filter(int first, int end, int[] kept)
        {
            this(first, end, kept, kept, kept.length);
        }

        private Filter(int first, int end, int[] kept, Random random)
        {
            this(first, end, kept,
                 IntStream.range(first, end).filter(row -> Arrays.binarySearch(kept, row) >= 0 || random.nextInt(4) == 0).toArray(),
                 random.nextInt(3) == 0 ? 0 : random.nextBoolean() ? Long.MAX_VALUE : random.nextInt(2 * (end - first) + 1));
        }

        private Filter(int first, int end, int[] kept, int[] listed, long cost)
        {
            this.first = first;
            this.end = end;
            this.kept = kept;
            this.listed = listed;
            this.cost = cost;
            restart();
        }

        private void restart()
        {
            starts++;
            isListed = false;
            lastRow = -1;
        }

        @Override
        public int firstRow()
        {
            return first;
        }

        @Override
        public int endRow()
        {
            return end;
        }

        @Override
        public long costOfRows()
        {
            return cost;
        }

        @Override
        public RowIterator rows()
        {
            assertThat(isListed).isFalse();
            assertThat(lastRow).isEqualTo(-1);
            assertThat(cost).isNotEqualTo(Long.MAX_VALUE);
            isListed = true;
            return new RowIterator()
            {
                private int next;

                @Override
                public int next()
                {
                    return next < listed.length ? listed[next++] : END;
                }

                @Override
                public int advance(int row)
                {
                    while (next < listed.length && listed[next] < row)
                        next++;
                    return next();
                }
            };
        }

        @Override
        public boolean isCheapToStartAgain()
        {
            return isCheap;
        }

        @Override
        public void startAgain()
        {
            onStart.run();
            restart();
        }

        @Override
        public boolean matches(int row)
        {
            tested++;
            assertThat(row).isBetween(Math.max(first, lastRow + 1), end - 1);
            lastRow = row;
            return Arrays.binarySearch(kept, row) >= 0;
        }

        @Override
        public String toString()
        {
            return kept.length + " rows from " + first + " to " + end;
        }
    }
}
