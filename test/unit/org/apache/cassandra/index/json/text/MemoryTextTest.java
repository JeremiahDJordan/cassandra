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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.ToIntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.Test;

import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.pattern.Expansions;
import org.apache.cassandra.index.json.pattern.Expansions.Expansion;
import org.apache.cassandra.index.json.pattern.StringPattern;
import org.apache.cassandra.index.json.pattern.Words;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.lucene.store.ByteArrayDataInput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.SmallFloat;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class MemoryTextTest
{
    private static final String[] PATHS = { "title", "body", "more.text" };
    private static final SearchLimit NO_LIMIT = steps -> {};

    private final Random random = new Random(42);
    private final TextPaths paths = new TextPaths(Arrays.stream(PATHS).map(MemoryTextTest::definition).collect(Collectors.toList()));
    private MemoryText text = new MemoryText(paths);
    /** By row and path the words, in the order of the text. */
    private final List<String[][]> texts = new ArrayList<>();

    private static TextPaths.Definition definition(String path)
    {
        TextPaths.Definition definition = new TextPaths.Definition(path, "whitespace", null);
        return path.equals("more.text") ? definition : definition.withPositions();
    }

    /**
     * @return where the text of the row has the word
     */
    private static List<Integer> positions(MemoryText.Rows rows) throws IOException
    {
        DataOutputBuffer bytes = new DataOutputBuffer();
        rows.writePositions(bytes);
        ByteArrayDataInput in = new ByteArrayDataInput(bytes.toByteArray());
        List<Integer> positions = new ArrayList<>();
        for (int last = 0; !in.eof(); positions.add(last))
            last += in.readVInt();
        int[] read = new int[rows.frequency()];
        rows.readPositions(read, 0);
        assertArrayEquals(positions.stream().mapToInt(i -> i).toArray(), read);
        return positions;
    }

    /**
     * @return the places of the word, where each word of the body is a string of its own
     */
    private List<Integer> expectedPositions(int row, int path, String word)
    {
        String[] words = texts.get(row)[path];
        return IntStream.range(0, words.length).filter(i -> words[i].equals(word)).map(i -> path == 0 ? i : 257 * i).boxed().collect(Collectors.toList());
    }

    private TextDocument document(String[][] words)
    {
        StringBuilder json = new StringBuilder("{\"title\": \"" + String.join(" ", words[0]) + "\", \"more\": {");
        if (words[2].length > 0)
            json.append("\"text\": \"").append(String.join(" ", words[2])).append('"');
        json.append("}, \"body\": [\"").append(String.join("\", 1, null, \"", words[1])).append("\"]}");
        try
        {
            return paths.document(DocumentParser.parse(ByteBufferUtil.bytes(json.toString()), 100, DocumentParser.UNLIMITED_VALUES).root());
        }
        catch (Exception e)
        {
            throw new AssertionError(e);
        }
    }

    private void add(String[]... words)
    {
        assertEquals(texts.size(), text.add(document(words)));
        texts.add(words);
    }

    /**
     * Some are in nearly all texts, some in one.
     */
    private String word()
    {
        int number = (int) Math.exp(random.nextDouble() * 8);
        return number == 7 ? "\uD834\uDD1E" : number == 8 ? "\u4E00".repeat(255) : number == 9 ? "\uFFEE" : 'é' + Integer.toString(number, 36);
    }

    private void addRows(int count)
    {
        for (int row = 0; row < count; row++)
        {
            String[][] words = new String[PATHS.length][];
            for (int path = 0; path < PATHS.length; path++)
            {
                words[path] = new String[random.nextInt(3) == 0 ? 0 : random.nextInt(path == 1 ? 60 : 8)];
                for (int i = 0; i < words[path].length; i++)
                    words[path][i] = i > 0 && random.nextInt(4) == 0 ? words[path][i - 1] : word();
            }
            // hundreds of times the same
            if (row % 300 == 5)
                words[1] = repeated("é1", 200 + row);
            add(words);
        }
    }

    private static String[] repeated(String word, int count)
    {
        String[] words = new String[count];
        Arrays.fill(words, word);
        return words;
    }

    private TreeMap<BytesRef, TreeMap<Integer, Integer>> expectedWords(int path, int rows)
    {
        TreeMap<BytesRef, TreeMap<Integer, Integer>> expected = new TreeMap<>();
        for (int row = 0; row < rows; row++)
        {
            for (String word : texts.get(row)[path])
                expected.computeIfAbsent(new BytesRef(word), w -> new TreeMap<>()).merge(row, 1, Integer::sum);
        }
        return expected;
    }

    @Test
    public void testAsSource() throws IOException
    {
        addRows(1000);
        text.words(0);
        text.add(null);
        texts.add(new String[PATHS.length][0]);
        // some words are sorted already, some not
        addRows(9001);
        assertSource();
    }

    private void assertSource() throws IOException
    {
        int rows = texts.size();
        assertEquals(rows, text.rows());
        for (int path = 0; path < PATHS.length; path++)
        {
            TextSource.SourceWords words = text.words(path);
            for (Map.Entry<BytesRef, TreeMap<Integer, Integer>> word : expectedWords(path, rows).entrySet())
            {
                assertEquals(word.getKey(), words.next());
                TextSource.WordRows found = words.rows();
                for (Map.Entry<Integer, Integer> entry : word.getValue().entrySet())
                {
                    assertEquals((int) entry.getKey(), found.next());
                    assertEquals((int) entry.getValue(), found.frequency());
                    // not for all rows, as a reader can leave some out
                    if (path < 2 && random.nextInt(3) > 0)
                        assertEquals(expectedPositions(entry.getKey(), path, word.getKey().utf8ToString()), positions((MemoryText.Rows) found));
                }
                assertEquals(RowIterator.END, found.next());
            }
            assertNull(words.next());

            TextSource.Lengths lengths = text.lengths(path);
            for (int row = 0; row < rows; row++)
            {
                if (texts.get(row)[path].length == 0)
                    continue;
                assertEquals(row, lengths.next());
                assertEquals(document(texts.get(row)).text(path).encodedLength(), lengths.length());
            }
            assertEquals(RowIterator.END, lengths.next());
        }
    }

    /**
     * Nothing of a document is there when it doesn't fit, and smaller ones are added after it.
     */
    @Test
    public void testDocumentWithoutSpace() throws IOException
    {
        text = new MemoryText(paths, 1 << 21);
        addRows(300);
        // some of them are there already
        String[] many = IntStream.range(0, 60_000).mapToObj(i -> 'é' + Integer.toString(i, 36)).toArray(String[]::new);
        long usedBytes = text.usedBytes();
        for (int i = 0; i < 3; i++)
        {
            assertThrows(IllegalStateException.class, () -> text.add(document(new String[][]{ { "é1" }, many, {} })));
            assertEquals(usedBytes, text.usedBytes());
            addRows(20);
            usedBytes = text.usedBytes();
        }
        assertSource();

        // until it is full
        assertThrows(IllegalStateException.class, () -> {
            while (true)
                addRows(1);
        });
        assertSource();
        assertTrue(text.usedBytes() > 1 << 18);

        // it fits where there is nothing else
        new MemoryText(paths, 1 << 22).add(document(new String[][]{ {}, many, {} }));
    }

    @Test
    public void testFewTextsTakeLittleMemory()
    {
        text = new MemoryText(paths);
        assertTrue(text.usedBytes() < 1 << 12);
        text.add(document(new String[][]{ { "red" }, { "red", "shoes" }, {} }));
        assertTrue(text.usedBytes() < 1 << 13);
    }

    @Test
    public void testNearlyFull() throws IOException
    {
        text = new MemoryText(paths, 1 << 22);
        assertFalse(text.isNearlyFull());
        while (!text.isNearlyFull())
            addRows(1);
        assertTrue(text.usedBytes() > 5 << 19);
        // there is space for some
        addRows(50);
        assertTrue(text.isNearlyFull());
        assertSource();
    }

    /**
     * Words are sorted by the number of their rows while others are written.
     */
    @Test
    public void testExpectedRowsStayTheSame()
    {
        add(new String[][]{ { "a" }, {}, {} });
        MemoryText.Rows found = text.rowsOf(0, new byte[]{ 'a' }, 1);
        add(new String[][]{ { "a" }, {}, {} });
        assertEquals(1, found.expectedRows());
        assertEquals(2, text.rowsOf(0, new byte[]{ 'a' }, 2).expectedRows());
    }

    @Test
    public void testAdvance() throws IOException
    {
        addRows(5000);
        for (Map.Entry<BytesRef, TreeMap<Integer, Integer>> word : expectedWords(1, 5000).entrySet())
        {
            for (int step : new int[]{ 1, 10, 100, 3000 })
            {
                MemoryText.Rows found = text.rowsOf(1, BytesRef.deepCopyOf(word.getKey()).bytes, 5000);
                int target = random.nextInt(step);
                while (true)
                {
                    Map.Entry<Integer, Integer> entry = word.getValue().ceilingEntry(target);
                    int row = found.advance(target);
                    if (entry == null)
                    {
                        assertEquals(RowIterator.END, row);
                        break;
                    }
                    assertEquals((int) entry.getKey(), row);
                    assertEquals((int) entry.getValue(), found.frequency());
                    if (random.nextInt(3) == 0)
                        assertEquals(expectedPositions(row, 1, word.getKey().utf8ToString()), positions(found));
                    target = row + 1 + random.nextInt(step);
                }
            }
        }
    }

    @Test
    public void testWordsForPatterns() throws IOException
    {
        addRows(500);
        TreeMap<BytesRef, TreeMap<Integer, Integer>> expected = expectedWords(2, 500);
        for (String from : List.of("", "a", "é1", "é9", "\uD834\uDD1E", "\uD834\uDD1Ea", "\uFFEE"))
        {
            Words words = text.wordList(2);
            boolean isThere = words.seek(ByteBuffer.wrap(from.getBytes(StandardCharsets.UTF_8)));
            for (Map.Entry<BytesRef, TreeMap<Integer, Integer>> word : expected.tailMap(new BytesRef(from)).entrySet())
            {
                assertTrue(isThere);
                assertEquals(word.getKey(), new BytesRef(ByteBufferUtil.getArray(words.word())));
                assertEquals(word.getValue().size(), words.documents());
                isThere = words.next();
            }
            assertFalse(isThere);
        }
    }

    /**
     * New words between the searches, from one row to many.
     */
    @Test
    public void testWordsBesideWrites() throws IOException
    {
        for (int i = 0; i < 200; i++)
        {
            addRows(random.nextInt(20) == 0 ? 300 : random.nextInt(4));
            int path = random.nextInt(PATHS.length);
            TreeMap<BytesRef, TreeMap<Integer, Integer>> expected = expectedWords(path, texts.size());
            String from = random.nextBoolean() ? "" : word();
            Words words = text.wordList(path);
            boolean isThere = words.seek(ByteBuffer.wrap(from.getBytes(StandardCharsets.UTF_8)));
            for (Map.Entry<BytesRef, TreeMap<Integer, Integer>> word : expected.tailMap(new BytesRef(from)).entrySet())
            {
                assertTrue(isThere);
                assertEquals(word.getKey(), new BytesRef(ByteBufferUtil.getArray(words.word())));
                assertEquals(word.getValue().size(), words.documents());
                isThere = words.next();
            }
            assertFalse(isThere);
        }
        assertSource();
    }

    /**
     * The best words for a pattern, with jumps over those that can't match.
     */
    @Test
    public void testExpansions() throws IOException
    {
        addRows(2000);
        TreeMap<BytesRef, TreeMap<Integer, Integer>> words = expectedWords(1, 2000);
        for (String start : List.of("", "é", "é1", "é2a", "\uD834\uDD1E", "x"))
            assertExpansions(words, StringPattern.startingWith(start), word -> word.startsWith(start) ? 0 : -1);
        for (String wanted : List.of("é1a", "é21", "é2a1", "1é2", "éa", "missing"))
            assertExpansions(words, StringPattern.fuzzy(wanted, 1, 0), word -> word.equals(wanted) ? 0 : wanted.length() > 2 && isOneEdit(wanted, word) ? 1 : -1);
    }

    private void assertExpansions(TreeMap<BytesRef, TreeMap<Integer, Integer>> words, StringPattern pattern, ToIntFunction<String> distance) throws IOException
    {
        List<Expansion> expected = new ArrayList<>();
        words.forEach((word, rows) -> {
            int edits = distance.applyAsInt(word.utf8ToString());
            if (edits >= 0)
                expected.add(new Expansion(BytesRef.deepCopyOf(word).bytes, edits, rows.size()));
        });
        expected.sort(Comparator.<Expansion>comparingInt(expansion -> expansion.distance).thenComparing(expansion -> -expansion.documents));
        for (int limit : new int[]{ 5, Integer.MAX_VALUE })
        {
            List<Expansion> found = Expansions.best(pattern, List.of(text.wordList(1)), limit);
            assertEquals(asStrings(expected.subList(0, Math.min(limit, expected.size()))), asStrings(found));
        }
    }

    private static List<String> asStrings(List<Expansion> expansions)
    {
        return expansions.stream()
                         .map(expansion -> new String(expansion.word, StandardCharsets.UTF_8) + ' ' + expansion.distance + ' ' + expansion.documents)
                         .collect(Collectors.toList());
    }

    /**
     * @return whether a character was added, removed or changed, or two neighbours swapped
     */
    private static boolean isOneEdit(String a, String b)
    {
        int start = 0;
        while (start < Math.min(a.length(), b.length()) && a.charAt(start) == b.charAt(start))
            start++;
        int end = 0;
        while (end < Math.min(a.length(), b.length()) - start && a.charAt(a.length() - 1 - end) == b.charAt(b.length() - 1 - end))
            end++;
        String ofA = a.substring(start, a.length() - end);
        String ofB = b.substring(start, b.length() - end);
        return Math.max(ofA.length(), ofB.length()) == 1 || ofA.length() == 2 && new StringBuilder(ofA).reverse().toString().equals(ofB);
    }

    private TextQuery.Options options(boolean isAll) throws InvalidTextQueryException
    {
        return options(isAll, false, 1);
    }

    private TextQuery.Options options(boolean isAll, boolean hasPrefix, int maxExpansions) throws InvalidTextQueryException
    {
        int way = random.nextInt(7);
        if (way == 4)
        {
            int minWords = 1 + random.nextInt(4);
            float share = random.nextInt(3) / 2f;
            return new TextQuery.Options(isAll, words -> minWords, 0, 0, false, hasPrefix, maxExpansions, false, share, share > 0 && random.nextBoolean());
        }
        return new TextQuery.Options(isAll, 0, 0, false, hasPrefix, maxExpansions, false, way == 1 || way == 6 ? 0.4f : way == 2 || way == 5 ? 1 : 0, way == 3 || way >= 5);
    }

    /**
     * @param hasStart whether the last word can be the start of a word
     */
    private TextQuery query(boolean hasStart) throws InvalidTextQueryException
    {
        Map<String, Float> weights = new HashMap<>();
        while (weights.isEmpty())
        {
            for (String path : PATHS)
            {
                if (random.nextBoolean())
                    weights.put(path, random.nextBoolean() ? 1 : 0.01f + 5 * random.nextFloat());
            }
        }
        String words = IntStream.range(0, 1 + random.nextInt(4)).mapToObj(i -> random.nextInt(20) == 0 ? "missing" : word()).collect(Collectors.joining(" "));
        if (!hasStart)
            return paths.query(words, weights, options(random.nextBoolean()));
        // hundreds of words begin with one of these
        String start = "é" + (random.nextBoolean() ? "1" : Integer.toString(random.nextInt(36), 36));
        return paths.query(random.nextBoolean() ? start : words + ' ' + start, weights, options(random.nextBoolean(), true, 1 + random.nextInt(200)));
    }

    private boolean matches(TextQuery query, int row)
    {
        int found = 0;
        for (TextQuery.Word word : query.words())
        {
            String expected = new String(word.terms().get(0), StandardCharsets.UTF_8);
            boolean isFound = false;
            for (int i = 0; i < query.pathCount(); i++)
                isFound |= Arrays.stream(texts.get(row)[query.path(i)]).anyMatch(other -> word.pattern() == null ? other.equals(expected) : other.startsWith(expected));
            found += isFound ? 1 : 0;
        }
        return query.isAll() ? found == query.words().size() : found >= query.minWords();
    }

    @Test
    public void testMatches() throws Exception
    {
        addRows(2000);
        for (int i = 0; i < 300; i++)
        {
            TextQuery query = query(random.nextBoolean());
            int[] expected = IntStream.range(0, 2000).filter(row -> matches(query, row)).toArray();
            RowIterator found = text.rows(query, NO_LIMIT);
            for (int row : expected)
                assertEquals(row, found.next());
            assertEquals(RowIterator.END, found.next());

            RowIterator skipping = text.rows(query, NO_LIMIT);
            int target = random.nextInt(2000);
            assertEquals(Arrays.stream(expected).filter(row -> row >= target).findFirst().orElse(RowIterator.END), skipping.advance(target));
        }
    }

    @Test
    public void testStatistics() throws Exception
    {
        addRows(2000);
        for (int i = 0; i < 100; i++)
        {
            TextQuery query = query(false);
            TextStatistics statistics = TextStatistics.of(query, List.of(text), NO_LIMIT);
            for (int path = 0; path < query.pathCount(); path++)
            {
                int place = query.path(path);
                assertEquals(texts.stream().filter(words -> words[place].length > 0).count(), statistics.documents(path));
                assertEquals(texts.stream().mapToLong(words -> SmallFloat.byte4ToInt(SmallFloat.intToByte4(words[place].length))).sum(), statistics.length(path));
                for (int word = 0; word < query.words().size(); word++)
                {
                    byte[] term = query.words().get(word).terms().get(0);
                    String expected = new String(term, StandardCharsets.UTF_8);
                    assertEquals(texts.stream().filter(words -> Arrays.asList(words[place]).contains(expected)).count(), statistics.terms(word).get(term)[path]);
                }
            }
        }
    }

    private static RowFilter filter(boolean[] accepted, int first, int end, long cost)
    {
        return new RowFilter()
        {
            private int last = -1;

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
                return new RowIterator()
                {
                    private int row = first - 1;

                    @Override
                    public int next()
                    {
                        return advance(row + 1);
                    }

                    @Override
                    public int advance(int target)
                    {
                        assertTrue(target > row);
                        // a third of the other rows is in the list too
                        for (row = target; row < end && !accepted[row] && row % 3 > 0; )
                            row++;
                        return row < end ? row : END;
                    }
                };
            }

            @Override
            public boolean matches(int row)
            {
                assertTrue(row >= last && row >= first && row < end);
                last = row;
                return accepted[row];
            }
        };
    }

    /**
     * The pages of random searches against the score of every document, with one worst score for two parts of the rows.
     */
    @Test
    public void testRanking() throws Exception
    {
        int rows = 3000;
        addRows(rows);
        // the order of the keys isn't that of the rows
        int[] places = new int[rows];
        for (int row = 0; row < rows; row++)
            places[row] = (int) (row * 7919L % rows);

        for (int i = 0; i < 1000; i++)
        {
            TextQuery query = query(random.nextBoolean());
            TextStatistics statistics = TextStatistics.of(query, List.of(text), NO_LIMIT);
            RankedText ranked = RankedText.of(query, statistics, false);
            TextScorer scorer = new TextScorer(ranked);
            boolean[] accepted = new boolean[rows];
            int first = random.nextInt(3) == 0 ? random.nextInt(rows) : 0;
            int end = random.nextInt(3) == 0 ? first + random.nextInt(rows - first + 1) : rows;
            int one = 1 + random.nextInt(random.nextBoolean() ? 3 : 200);
            for (int row = first; row < end; row++)
                accepted[row] = random.nextInt(one) == 0;
            long cost = random.nextInt(rows);
            boolean hasFilter = random.nextInt(4) > 0;

            Map<Integer, Float> scores = new HashMap<>();
            for (int row = 0; row < rows; row++)
            {
                float score = scorer.score(document(texts.get(row)));
                // of the words that begin with the last one only the best are looked for, and all words can be needed at one path
                if (query.words().stream().allMatch(word -> word.pattern() == null) && !query.isOfOnePath())
                    assertEquals(matches(query, row), !Float.isNaN(score));
                if (!Float.isNaN(score) && (!hasFilter || accepted[row]))
                    scores.put(row, score);
            }
            Comparator<Integer> order = Comparator.<Integer, Float>comparing(scores::get).reversed().thenComparing(row -> places[row]);
            List<Integer> expected = new ArrayList<>(scores.keySet());
            expected.sort(order);

            int limit = 1 + random.nextInt(50);
            RankedSegment segment = text.ranked(ranked, (left, right) -> Integer.compare(places[left], places[right]));
            After after = null;
            for (int from = 0; from == 0 || from < Math.min(expected.size(), 5 * limit); from += limit)
            {
                List<Integer> page = expected.subList(Math.min(from, expected.size()), Math.min(expected.size(), from + limit));
                WorstScore worst = new WorstScore();
                ScoredRows found = segment.best(limit, hasFilter ? filter(accepted, first, end, cost) : null, after, worst, NO_LIMIT);
                for (int row : page)
                {
                    assertTrue(found.next());
                    assertEquals(row, found.row());
                    assertEquals(Float.floatToIntBits(scores.get(row)), Float.floatToIntBits(found.score()));
                }
                assertFalse(found.next());
                if (page.size() < limit)
                    break;
                int last = page.get(page.size() - 1);
                float lastScore = scores.get(last);
                assertEquals(lastScore, worst.get(), 0);
                after = new After()
                {
                    @Override
                    public float score()
                    {
                        return lastScore;
                    }

                    @Override
                    public boolean isAfter(int row)
                    {
                        return places[row] > places[last];
                    }
                };
            }
        }
    }

    /**
     * A path that lacks a word that is needed adds nothing, also if it is the better one for the other word.
     */
    @Test
    public void testNeededWordsAtOnePath() throws Exception
    {
        assertOnlySecondRow("red shoes", 2, "{\"b\": \"shoes\"}", "{\"a\": \"red shoes\", \"b\": \"red red\"}");
        assertOnlySecondRow("red shoes hat cap", 3, "{\"b\": \"shoes\"}", "{\"a\": \"red shoes hat\", \"b\": \"cap hat\"}", "{\"b\": \"hat shoes\"}", "{\"b\": \"shoes\"}");
    }

    private static void assertOnlySecondRow(String text, int minWords, String... rows) throws Exception
    {
        TextPaths paths = Texts.paths("whitespace", "a", "b");
        MemoryText memory = new MemoryText(paths);
        for (String row : rows)
            memory.add(Texts.document(paths, row));
        TextQuery query = paths.query(text, Map.of("a", 1f, "b", 50f), new TextQuery.Options(false, words -> minWords, 0, 0, false, false, null, false, 0, true));
        RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(memory), NO_LIMIT), false);
        ScoredRows found = memory.ranked(ranked, Integer::compare).best(3, null, null, new WorstScore(), NO_LIMIT);
        assertTrue(found.next());
        assertEquals(1, found.row());
        assertEquals(new TextScorer(ranked).score(Texts.document(paths, rows[1])), found.score(), 0);
        assertFalse(found.next());
    }

    /**
     * A row that is written again has a new number and the same key. Of its versions with one score a page has the newest that
     * the filter lets through.
     */
    @Test
    public void testVersionsOfRows() throws Exception
    {
        for (int round = 0; round < 200; round++)
        {
            MemoryText versions = new MemoryText(paths);
            int keys = 1 + random.nextInt(60);
            int rows = keys * (1 + random.nextInt(30));
            int[] keyOf = new int[rows];
            String[][] current = new String[keys][];
            List<TextDocument> documents = new ArrayList<>();
            for (int row = 0; row < rows; row++)
            {
                keyOf[row] = random.nextInt(keys);
                // most writes leave the text as it is
                if (current[keyOf[row]] == null || random.nextInt(4) == 0)
                    current[keyOf[row]] = IntStream.range(0, 1 + random.nextInt(4)).mapToObj(i -> "v" + random.nextInt(3)).toArray(String[]::new);
                documents.add(document(new String[][]{ current[keyOf[row]], {}, {} }));
                versions.add(documents.get(row));
            }
            TextQuery query = paths.query("v0 v1", Map.of("title", 1f), options(random.nextBoolean()));
            RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(versions), NO_LIMIT), false);
            TextScorer scorer = new TextScorer(ranked);
            boolean[] accepted = new boolean[rows];
            for (int row = 0; row < rows; row++)
                accepted[row] = random.nextInt(3) > 0;
            boolean hasFilter = random.nextBoolean();
            long cost = random.nextBoolean() ? 0 : Long.MAX_VALUE;

            // the best score first, then the key, and of these the newest one
            TreeMap<Float, TreeMap<Integer, Integer>> expected = new TreeMap<>(Comparator.reverseOrder());
            for (int row = 0; row < rows; row++)
            {
                float score = scorer.score(documents.get(row));
                if (!Float.isNaN(score) && (!hasFilter || accepted[row]))
                    expected.computeIfAbsent(score, s -> new TreeMap<>()).put(keyOf[row], row);
            }
            List<String> all = new ArrayList<>();
            expected.forEach((score, newest) -> newest.forEach((key, row) -> all.add(score + " " + row)));

            int limit = 1 + random.nextInt(20);
            RankedSegment segment = versions.ranked(ranked, (left, right) -> Integer.compare(keyOf[left], keyOf[right]));
            List<String> pages = new ArrayList<>();
            After after = null;
            for (int size = limit; size == limit; )
            {
                WorstScore worst = new WorstScore();
                ScoredRows page = segment.best(limit, hasFilter ? filter(accepted, 0, rows, cost) : null, after, worst, NO_LIMIT);
                for (size = 0; page.next(); size++)
                {
                    pages.add(page.score() + " " + page.row());
                    after = after(page.score(), keyOf, keyOf[page.row()]);
                }
                if (size == limit)
                    assertEquals(after.score(), worst.get(), 0);
            }
            assertEquals(all, pages);
        }
    }

    private static After after(float score, int[] places, int place)
    {
        return new After()
        {
            @Override
            public float score()
            {
                return score;
            }

            @Override
            public boolean isAfter(int row)
            {
                return places[row] > place;
            }
        };
    }

    /**
     * Two words that no row has together, and lists with many rows between two that are looked at.
     */
    @Test
    public void testWorkIsSpentWhenNothingIsFound() throws Exception
    {
        int rows = 200_000;
        TextDocument[] documents = { document(new String[][]{ { "even" }, {}, {} }), document(new String[][]{ { "odd" }, {}, {} }) };
        for (int row = 0; row < rows; row++)
            text.add(documents[row % 2]);
        TextQuery query = paths.query("even odd", Map.of("title", 1f), options(true));
        RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(text), NO_LIMIT), false);

        assertSpent(limit -> assertFalse(text.ranked(ranked, Integer::compare).best(10, null, null, new WorstScore(), limit).next()), (long) rows * SearchSteps.RANKED_ENTRY);
        assertSpent(limit -> assertEquals(RowIterator.END, text.rows(query, limit).next()), (long) rows * SearchSteps.ENTRY_OF_SEVERAL);

        // the last row is the only one with the rare word, so the rows of the other one are passed over
        MemoryText passed = new MemoryText(paths);
        TextDocument often = document(new String[][]{ repeated("even", 200), {}, {} });
        for (int row = 0; row < rows; row++)
            passed.add(often);
        passed.add(document(new String[][]{ { "even", "odd" }, {}, {} }));
        long[] spent = new long[1];
        RowIterator found = passed.rows(query, steps -> spent[0] += steps);
        assertEquals(rows, found.next());
        assertEquals(RowIterator.END, found.next());
        assertTrue("" + spent[0], spent[0] > 2000 && spent[0] < rows / 10);
    }

    private interface Search
    {
        void run(SearchLimit limit) throws IOException;
    }

    /**
     * @param expected about the steps of the whole search
     */
    private static void assertSpent(Search search, long expected) throws IOException
    {
        long[] spent = new long[1];
        search.run(steps -> {
            assertTrue("" + steps, steps <= 1 << 16);
            spent[0] += steps;
        });
        assertTrue("" + spent[0], spent[0] >= expected / 2 && spent[0] <= 2 * expected);

        long limit = expected / 4;
        spent[0] = 0;
        SearchLimit stopping = steps -> {
            spent[0] += steps;
            if (spent[0] > limit)
                throw new IllegalStateException("stopped");
        };
        assertThrows(IllegalStateException.class, () -> search.run(stopping));
        assertTrue("" + spent[0], spent[0] <= limit + (1 << 16));
    }

    @Test
    public void testWorstScoreOfOthers() throws Exception
    {
        add(new String[]{ "a" }, new String[0], new String[0]);
        add(new String[]{ "a", "b", "c" }, new String[0], new String[0]);
        add(new String[]{ "a" }, new String[0], new String[0]);
        TextQuery query = paths.query("a", Map.of("title", 1f), options(true));
        RankedText ranked = RankedText.of(query, TextStatistics.of(query, List.of(text), NO_LIMIT), false);
        float best = new TextScorer(ranked).score(document(texts.get(0)));
        WorstScore worst = new WorstScore();
        worst.raise(best);
        ScoredRows found = text.ranked(ranked, Integer::compare).best(3, null, null, worst, NO_LIMIT);
        // the same score can still win by its key
        assertTrue(found.next());
        assertEquals(0, found.row());
        assertTrue(found.next());
        assertEquals(2, found.row());
        assertFalse(found.next());
    }

    /**
     * New words and rows come while a reader looks for some.
     */
    @Test
    public void testReadsBesideWrites() throws Exception
    {
        int rows = 50_000;
        Thread writer = new Thread(() -> {
            for (int row = 0; row < rows; row++)
            {
                text.add(document(new String[][]{ { "w" + row * 7919L % rows, "x" + row }, repeated("every", 1 + row % 20), {} }));
            }
        });
        writer.start();
        Random ofReader = new Random(1);
        for (int seen = 0; seen < rows; seen = text.rows())
        {
            if (seen == 0)
                continue;
            for (int i = 0; i < 20; i++)
            {
                int row = i == 0 ? seen - 1 : ofReader.nextInt(seen);
                byte[] word = ("w" + row * 7919L % rows).getBytes(StandardCharsets.UTF_8);
                assertEquals(row, text.rowsOf(0, word, seen).next());
                if (i > 0)
                    continue;
                Words words = text.wordList(0);
                assertTrue(words.seek(ByteBuffer.wrap(word)));
                assertArrayEquals(word, ByteBufferUtil.getArray(words.word()));
            }
            MemoryText.Rows found = text.rowsOf(1, "every".getBytes(StandardCharsets.UTF_8), seen);
            for (int row = Math.max(0, seen - 3000); row < seen; row++)
            {
                assertEquals(row, found.advance(row));
                assertEquals(1 + row % 20, found.frequency());
                List<Integer> positions = positions(found);
                assertEquals(1 + row % 20, positions.size());
                assertEquals(257 * (row % 20), (int) positions.get(row % 20));
            }
            assertEquals(RowIterator.END, found.next());
        }
        writer.join();
    }

    /**
     * Writers add the same new words at the same time, while the table of the words grows and others look for them.
     */
    @Test
    public void testWritersBesideEachOther() throws Exception
    {
        for (int newWords : new int[]{ 0, 1, 20 })
        {
            text = new MemoryText(paths);
            texts.clear();
            int writers = 4;
            int rowsOfWriter = 5000;
            String[][][] added = new String[writers * rowsOfWriter][][];
            CyclicBarrier start = new CyclicBarrier(writers + 2);
            AtomicBoolean isOver = new AtomicBoolean();
            ExecutorService threads = Executors.newFixedThreadPool(writers + 2);
            try
            {
                List<Future<?>> writes = new ArrayList<>();
                for (int i = 0; i < writers; i++)
                {
                    int writer = i;
                    writes.add(threads.submit(() -> {
                        Random ofWriter = new Random(writer);
                        start.await();
                        for (int n = 0; n < rowsOfWriter; n++)
                        {
                            List<String> body = new ArrayList<>();
                            for (int word = 0; word < newWords; word++)
                                body.add("n" + n + 'x' + word);
                            for (int word = 0; word < 5; word++)
                                body.add("o" + ofWriter.nextInt(50));
                            String[][] words = { { "w" + writer + 'x' + n % 100 }, body.toArray(new String[0]), {} };
                            int[] beforeVisible = { -1 };
                            int row = text.add(document(words), next -> {
                                assertEquals(next, text.rows());
                                beforeVisible[0] = next;
                            });
                            assertEquals(row, beforeVisible[0]);
                            assertNull(added[row]);
                            added[row] = words;
                            for (int path = 0; path < 2; path++)
                                assertEquals(row, text.rowsOf(path, words[path][0].getBytes(StandardCharsets.UTF_8), text.rows()).advance(row));
                        }
                        return null;
                    }));
                }
                List<Future<?>> searches = new ArrayList<>();
                for (int i = 0; i < 2; i++)
                {
                    searches.add(threads.submit(() -> {
                        start.await();
                        while (!isOver.get())
                        {
                            BytesRef last = null;
                            TextSource.SourceWords words = text.words(1);
                            for (BytesRef word = words.next(); word != null; word = words.next())
                            {
                                assertTrue(last == null || last.compareTo(word) < 0);
                                last = BytesRef.deepCopyOf(word);
                                assertTrue(words.rows().next() >= 0);
                            }
                        }
                        return null;
                    }));
                }
                for (Future<?> write : writes)
                    write.get(1, TimeUnit.MINUTES);
                isOver.set(true);
                for (Future<?> search : searches)
                    search.get(1, TimeUnit.MINUTES);
            }
            finally
            {
                isOver.set(true);
                threads.shutdownNow();
            }
            texts.addAll(Arrays.asList(added));
            assertSource();
        }
    }

    @Test
    public void testWordsBoundedByVisibleRows()
    {
        text = new MemoryText(paths);
        text.add(document(new String[][]{ { "mmm", "zzz" }, {}, {} }));
        int visibleRows = text.rows();
        text.add(document(new String[][]{ { "aaa", "nnn", "zzz" }, {}, {} }));

        for (byte[] from : new byte[][]{ new byte[0], "a".getBytes(StandardCharsets.UTF_8) })
        {
            MemoryText.SortedWords words = text.words(0, from, visibleRows);
            BytesRef first = words.next();
            assertNotNull(first);
            assertEquals("mmm", first.utf8ToString());
            MemoryText.Rows firstRows = words.rows();
            assertEquals(0, firstRows.next());
            assertEquals(RowIterator.END, firstRows.next());

            BytesRef second = words.next();
            assertNotNull(second);
            assertEquals("zzz", second.utf8ToString());
            MemoryText.Rows secondRows = words.rows();
            assertEquals(0, secondRows.next());
            assertEquals(RowIterator.END, secondRows.next());

            assertNull(words.next());
        }
    }

    @Test
    public void testSinglePathWideWord()
    {
        int maxWordBytes = 32 * 1024;
        MemoryText wideText = MemoryText.forSinglePath(maxWordBytes);
        byte[] longWord = new byte[maxWordBytes];
        Arrays.fill(longWord, (byte) 'x');
        WordCollector collector = new WordCollector();
        for (int i = 0; i < 3; i++)
            collector.add(0, longWord, 0, longWord.length);
        int assignedRow = wideText.addSinglePath(collector, r -> {});
        assertEquals(0, assignedRow);

        MemoryText.Rows found = wideText.rowsOf(0, longWord, wideText.rows());
        assertNotNull(found);
        assertEquals(0, found.next());
        assertEquals(3, found.frequency());
        assertEquals(RowIterator.END, found.next());

        MemoryText.SortedWords words = wideText.words(0, new byte[0], wideText.rows());
        BytesRef firstWord = words.next();
        assertNotNull(firstWord);
        assertEquals(longWord.length, firstWord.length);
        assertTrue(wideText.usedBytes() > longWord.length);
    }
}
