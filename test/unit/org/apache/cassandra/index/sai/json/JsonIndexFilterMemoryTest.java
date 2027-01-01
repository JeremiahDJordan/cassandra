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
package org.apache.cassandra.index.sai.json;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import com.google.common.hash.HashCode;
import com.google.common.hash.Hashing;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.FilteredKeys;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.search.ExpensiveSearch;
import org.apache.cassandra.index.json.search.FilterTooLargeException;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.text.FilterCache;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.ConditionEstimate;
import org.apache.cassandra.index.sai.disk.json.RowTests;
import org.apache.cassandra.index.sai.disk.json.SegmentCondition;
import org.apache.cassandra.index.sai.disk.json.SegmentFilter;
import org.apache.cassandra.index.sai.disk.json.SortedFields;
import org.apache.cassandra.index.sai.disk.json.SortedSearch;
import org.apache.cassandra.io.storage.StorageProvider;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Filters with many words, when these can hold little.
 */
public class JsonIndexFilterMemoryTest extends JsonCQLTester
{
    private static final int WORDS = 400;

    protected String index;

    /** A filter whose rows are kept holds nothing. */
    @BeforeClass
    public static void keepNoRows()
    {
        FilterCache.instance.setCapacity(0);
    }

    /** The coordinator needs a ring. */
    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    protected String indexClass()
    {
        return JsonIndex.class.getName();
    }

    protected int rows(String expression)
    {
        // as for a client, who gets another text than the node logs
        return executeSearch("SELECT id FROM %s WHERE expr(" + index + ", ?) LIMIT 1000", expression).size();
    }

    protected static String match(String text, boolean isPrefix)
    {
        return "\"title\": {\"$match\": {\"query\": \"" + text + "\", \"prefix\": " + isPrefix + "}}";
    }

    /**
     * @param bytes for each query that can run at the same time, if the files are mapped. Through the chunk cache the readers of a list hold chunks too.
     */
    protected static WithProperties withMemory(long bytes)
    {
        if (StorageProvider.instance.getClass() != StorageProvider.DefaultProvider.class)
            bytes = bytes * 4 / 3;
        long queries = DatabaseDescriptor.getConcurrentReaders() + FBUtilities.getAvailableProcessors();
        return new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, bytes * queries + "B");
    }

    @Test
    public void testFiltersOverTheirMemory() throws Throwable
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < WORDS; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"price\": " + i + ", \"title\": \"red blue green white black shoe" + i + "\"}");

        String[] orders = { "", ", \"sort\": {\"price\": 1}", ", \"sort\": {\"title\": \"red\"}" };
        beforeAndAfterFlush(() -> {
            for (String order : orders)
            {
                String wide = "{\"filter\": {" + match("sho", true) + '}' + order + '}';
                String few = "{\"filter\": {" + match("shoe39", true) + '}' + order + '}';
                assertThat(rows(wide)).as(order).isEqualTo(WORDS);
                try (WithProperties properties = withMemory(60_000))
                {
                    // what one query has held is free for the next one
                    for (int i = 0; i < 5; i++)
                        assertThat(rows(few)).as(order).isEqualTo(11);
                    assertThat(rows("{\"filter\": {" + match("shoe3", true) + '}' + order + '}')).isEqualTo(111);
                    assertThat(rows("{\"filter\": {\"title\": {\"$match\": {\"like\": \"%hoe39_\"}}}" + order + '}')).as(order).isEqualTo(10);
                    // no word is held
                    assertThat(rows("{\"filter\": {\"title\": {\"$match\": {\"like\": \"%\"}}}" + order + '}')).as(order).isEqualTo(WORDS);
                }
            }
        });

        for (String order : orders)
        {
            String wide = "{\"filter\": {" + match("sho", true) + '}' + order + '}';
            // the same rows, but not the same words
            String twice = "{\"filter\": {\"$and\": [{" + match("shoe3", true) + "}, {\"title\": {\"$match\": {\"like\": \"s_oe3%\"}}}]}" + order + '}';
            String few = "{\"filter\": {" + match("shoe39", true) + '}' + order + '}';
            assertThat(rows(twice)).as(order).isEqualTo(111);
            // the rows are held, and not the words
            try (WithProperties properties = withMemory(2000))
            {
                assertThat(rows(wide)).as(order).isEqualTo(WORDS);
            }
            try (WithProperties properties = withMemory(700))
            {
                assertThatThrownBy(() -> rows(wide)).as(order).isInstanceOf(ExpensiveSearch.class)
                                                    .hasMessageContaining("The words that begin with 'sho' at 'title' may be too many. Give more letters");
                assertThat(rows(few)).as(order).isEqualTo(11);

                // a ranked search tests rows by both parts, and closes one for the other. Else one part gives the rows, which would lose its place
                if (order.contains("title"))
                    assertThat(rows(twice)).as(order).isEqualTo(111);
                else
                    assertThatThrownBy(() -> rows(twice)).as(order).isInstanceOf(ExpensiveSearch.class);
                assertThat(rows(few)).as(order).isEqualTo(11);
            }
        }

        // two of the five fit, the one that gives the rows and one that tests them
        for (String order : orders)
        {
            String parts = "{\"filter\": {\"$and\": [" + Stream.of("red", "blue", "green", "white", "black").map(word -> '{' + match(word, false) + '}').collect(Collectors.joining(", ")) + "]}" + order + '}';
            try (WithProperties properties = withMemory(60_000))
            {
                assertThat(rows(parts)).as(order).isEqualTo(WORDS);
            }
        }
    }

    /**
     * A ranked search opens one SSTable after the other. A page without an order has all of them open.
     */
    @Test
    public void testFiltersInManySSTables()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        // each word has a list of its own
        int rows = 980;
        for (int i = 0; i < rows; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"red shoe1 shoe2 shoe3 shoe4 shoe5 shoe6\"}");
            if (i % 140 == 139)
                flush();
        }

        String unordered = "{\"filter\": {" + match("sho", true) + "}}";
        String ranked = "{\"filter\": {" + match("sho", true) + "}, \"sort\": {\"title\": \"red\"}}";
        assertThat(rows(unordered)).isEqualTo(rows);
        try (WithProperties properties = withMemory(30_000))
        {
            assertThat(rows(ranked)).isEqualTo(rows);
            assertThatThrownBy(() -> rows(unordered)).isInstanceOf(ExpensiveSearch.class);
        }
    }

    /**
     * The rows without the path of the sort are read in all SSTables together, unless they don't fit. Then each row is tested, which needs the lists of one SSTable after the other.
     */
    @Test
    public void testSortWhoseRowsDontFit() throws Exception
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        int sstables = 4;
        int rowsOfSSTable = 10_000;
        for (int i = 0; i < sstables * rowsOfSSTable; i++)
        {
            int place = i % rowsOfSSTable;
            // words with a list of their own, and many in one row each
            String title = place % 30 == 0 ? "shoe0 shoe1 shoe2 shoe3 shoe4 shoe5 shoe6 shoe7 shoe8 shoe9" : place % 20 == 1 ? "shoes" + i : "hat";
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"" + title + "\"}");
            if (place == rowsOfSSTable - 1)
                flush();
        }

        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex ofTable = (JsonIndex) table.indexManager.getIndexByName(index);
        JsonExpression expression = ofTable.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"filter\": {" + match("sho", true) + "}}"));
        JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        try (JsonIndexView view = group.view(DataRange.allData(table.getPartitioner()).keyRange()))
        {
            // the first one is read first, which can then give up its lists
            TreeMap<Long, SortedSearch.Input> byFirstToken = new TreeMap<>();
            for (JsonIndexView.Segment segment : view.segments())
                byFirstToken.put(segment.token(0), new SortedSearch.Input(segment.reader, segment, segment.token(0)));
            List<SortedSearch.Input> inputs = new ArrayList<>(byFirstToken.values());
            assertThat(inputs).hasSize(sstables);

            long[] most = new long[1];
            HeldBytes ofOne = new HeldBytes()
            {
                @Override
                public void hold(Object segment, Object part, long bytes)
                {
                    super.hold(segment, part, bytes);
                    most[0] = Math.max(most[0], super.sum());
                }

                @Override
                public long maxBytesOfOpenLists()
                {
                    return 0;
                }
            };
            rowsInOrder(inputs.subList(0, 1), expression, ofOne);
            List<String> expected = rowsInOrder(inputs, expression, PageLimit.ofFilter());
            assertThat(expected).hasSize(50);
            long queries = DatabaseDescriptor.getConcurrentReaders() + FBUtilities.getAvailableProcessors();
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, (most[0] + 1000) * queries + "B"))
            {
                assertThat(rowsInOrder(inputs, expression, PageLimit.ofFilter())).isEqualTo(expected);
            }
        }
    }

    private static List<String> rowsInOrder(List<SortedSearch.Input> inputs, JsonExpression expression, SearchLimit work) throws IOException
    {
        // few enough for a walk that tests each row
        SortedSearch search = new SortedSearch(inputs, "price", false, FilterConditions.of(expression.query().filter(), Set.of(), work), null, 50, work);
        return search.search().stream().map(hit -> hit.input + ":" + hit.row).collect(Collectors.toList());
    }

    /**
     * What is known of the first word is given up for the other part of the filter, also after the search for the second word has ended early.
     */
    @Test
    public void testPartsWithSeveralWords()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        String characters = "0123456789defghijklmnopqrstuvwxyz";
        for (int i = 0; i < 20_000; i++)
        {
            String title = i < 20 ? "red" : "hat";
            // each word in one row, with two other characters than the word of the search
            if (i < 1000)
            {
                String others = "" + characters.charAt(i % 33) + characters.charAt(i / 33);
                title += " a" + others + "aaa b" + others + "bbb";
                if (i < 900)
                    title += " c" + others + "ccc d" + others + "ddd";
            }
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"" + title + "\"}");
        }
        flush();

        String search = "{\"filter\": {\"$and\": [{\"title\": {\"$match\": {\"query\": \"%s\", \"matchCriteria\": \"all\", \"fuzzy\": {}}}}, " +
                        "{\"title\": {\"$match\": {\"query\": \"%s\", \"matchCriteria\": \"all\", \"fuzzy\": {}}}}]}, \"sort\": {\"title\": \"red\"}}";
        // the rows of two words fit
        try (WithProperties properties = withMemory(5400))
        {
            assertThat(rows(String.format(search, "aaaaaa", "cccccc"))).isEqualTo(20);
            assertThat(rows(String.format(search, "aaaaaa bbbbbb", "cccccc dddddd"))).isEqualTo(20);
        }
    }

    /**
     * All rows with an element in the range are held, unless another condition leaves only a few to compare.
     */
    @Test
    public void testRangeOfElements()
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + '\'');
        int rows = 20_000;
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"sku\": " + i + ", \"sizes\": [" + i + ", " + (i + 1) + "]}");
        flush();

        String wide = "\"sizes\": {\"$elemMatch\": {\"$gte\": 0}}";
        assertThat(rows("{\"filter\": {" + wide + "}}")).isEqualTo(1000);
        // over several blocks of keys
        assertThat(rows("{\"filter\": {\"sizes\": {\"$elemMatch\": {\"$gt\": 5000, \"$lt\": 5900}}}}")).isEqualTo(900);
        try (WithProperties properties = withMemory(1000))
        {
            assertThatThrownBy(() -> rows("{\"filter\": {" + wide + "}}")).isInstanceOf(ExpensiveSearch.class).hasMessageContaining("range at 'sizes'");
            assertThat(rows("{\"filter\": {" + wide + ", \"sku\": 7}}")).isEqualTo(1);
            assertThat(rows("{\"filter\": {" + wide + ", \"sku\": -1}}")).isZero();
            assertThat(rows("{\"filter\": {\"$not\": {" + wide + "}, \"sku\": 7}}")).isZero();
        }
    }

    private static final int FOUND = 500;
/**
     * A sort that walks through the values comes to all SSTables, also on later pages, and the lists of the filter fit in one or a few of them.
     */
    @Test
    public void testMoreSSTablesThanFit() throws Exception
    {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        int sstables = 30;
        int rows = 1200;
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < rows; i++)
        {
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{" + (price(i, rows) == null ? "" : "\"price\": " + price(i, rows) + ", ") + "\"title\": \"red shoe" + i % 7 + " size" + i % 11 + "\"}");
            if (i % (rows / sstables) == rows / sstables - 1)
                flush();
        }
        assertThat(getCurrentColumnFamilyStore().getLiveSSTables()).hasSize(sstables);

        for (int i = 0; i < 40; i++)
        {
            int shoe = random.nextInt(7);
            int size = random.nextInt(11);
            boolean isAny = random.nextBoolean();
            // one SSTable takes 27,000
            int bytes = 30_000 + random.nextInt(random.nextBoolean() ? 100_000 : 900_000);
            String filter = "{\"title\": {\"$match\": {\"query\": \"" + (isAny ? "red" : "shoe" + shoe + " size" + size) + "\", \"matchCriteria\": \"any\"}}}";
            List<Integer> matching = new ArrayList<>();
            for (int row = 0; row < rows; row++)
            {
                if (isAny || row % 7 == shoe || row % 11 == size)
                    matching.add(row);
            }
            String message = "seed " + seed + ", " + filter + ", " + bytes + " bytes";
            try (WithProperties properties = withMemory(bytes))
            {
                assertSorted(message, filter, matching, rows, random);
                assertRetained(message, filter, matching, rows, random);
            }
        }
    }

    private void assertSorted(String message, String filter, List<Integer> matching, int rows, Random random)
    {
        boolean isDescending = random.nextBoolean();
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        Comparator<Integer> byPrice = Comparator.comparing(row -> price(row, rows), Comparator.nullsFirst(Comparator.naturalOrder()));
        List<String> expected = matching.stream().sorted((isDescending ? byPrice.reversed() : byPrice).thenComparing(row -> key(table, row))).limit(FOUND).map(row -> "k" + row).collect(Collectors.toList());
        String query = "SELECT id FROM %s WHERE expr(" + index + ", '{\"filter\": " + filter + ", \"sort\": {\"price\": " + (isDescending ? -1 : 1) + "}}')";
        List<String> found = new ArrayList<>();
        for (UntypedResultSet.Row row : searchRows(query, 1 + random.nextInt(60)))
        {
            found.add(row.getString("id"));
            if (found.size() == FOUND)
                break;
        }
        assertThat(found).as(message).isEqualTo(expected);
    }

    /**
     * As a search for the nearest vectors does with its candidates.
     */
    private void assertRetained(String message, String filter, List<Integer> matching, int rows, Random random) throws IOException
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex ofTable = (JsonIndex) table.indexManager.getIndexByName(index);
        List<RowKey> candidates = random.ints(300, 0, rows).distinct().mapToObj(row -> RowKey.of(key(table, row))).sorted().collect(Collectors.toList());
        try (FilteredKeys keys = ofTable.filteredKeys(ofTable.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"filter\": " + filter + '}')),
                                                      List.of(DataRange.allData(table.getPartitioner()).keyRange()), FBUtilities.nowInSeconds(), new PageLimit(Long.MAX_VALUE, 0)))
        {
            List<RowKey> expected = new ArrayList<>(candidates);
            expected.retainAll(matching.stream().map(row -> RowKey.of(key(table, row))).collect(Collectors.toSet()));
            assertThat(keys.retain(candidates)).as(message).isEqualTo(expected);
        }
    }

    /**
     * What the filter holds, by segment and part.
     */
    private static class HeldBytes implements SearchLimit
    {
        private final Map<Object, Map<Object, Long>> held = new IdentityHashMap<>();

        @Override
        public void spend(int steps)
        {
        }

        @Override
        public void hold(Object segment, Object part, long bytes)
        {
            held.computeIfAbsent(segment, s -> new IdentityHashMap<>()).merge(part, bytes, Math::max);
        }

        @Override
        public boolean tryHold(Object segment, Object part, long bytes)
        {
            hold(segment, part, bytes);
            return true;
        }

        @Override
        public void release(Object segment)
        {
            held.remove(segment);
        }

        @Override
        public void releaseTo(Object segment, Object part, long bytes)
        {
            held.getOrDefault(segment, new IdentityHashMap<>()).computeIfPresent(part, (p, before) -> bytes == 0 ? null : (Long) Math.min(before, bytes));
        }

        private long sum()
        {
            return held.values().stream().flatMap(parts -> parts.values().stream()).mapToLong(Long::longValue).sum();
        }
    }

    private interface SegmentTest
    {
        void run(JsonIndexView.Segment segment, List<SegmentCondition> conditions) throws Exception;
    }

    private void onSegment(String filter, SearchLimit work, SegmentTest test) throws Exception
    {
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        JsonIndex ofTable = (JsonIndex) table.indexManager.getIndexByName(index);
        JsonExpression expression = ofTable.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"filter\": " + filter + '}'));
        JsonIndexGroup group = (JsonIndexGroup) table.indexManager.listIndexGroups().iterator().next();
        try (JsonIndexView view = group.view(DataRange.allData(table.getPartitioner()).keyRange()))
        {
            test.run(view.segments().get(0), FilterConditions.of(expression.query().filter(), Set.of(), work));
        }
    }

    private void createRowsOfOneSSTable(int rows)
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i, "{\"title\": \"red shoe" + i % 50 + "\", \"box\": " + i % 3 + ", \"size\": " + i % 5 + '}');
        flush();
    }

    /**
     * A filter that goes back in the rows collects them, and has no list open after that.
     */
    @Test
    public void testCollectedRowsOfWords() throws Exception
    {
        int rows = 4000;
        createRowsOfOneSSTable(rows);
        HeldBytes held = new HeldBytes();
        onSegment("{\"title\": {\"$match\": \"shoe7\"}}", held, (segment, conditions) -> {
            try (SegmentFilter filter = new SegmentFilter(segment.reader, segment, conditions, new int[]{ 0, rows }, held))
            {
                for (int round = 0; round < 3; round++)
                {
                    int matching = 0;
                    for (int row = 0; row < rows; row++)
                        matching += filter.matches(row) ? 1 : 0;
                    assertThat(matching).isEqualTo(rows / 50);
                }
                assertThat(held.sum()).isEqualTo((long) rows / 50 * Integer.BYTES);
            }
            assertThat(held.sum()).isZero();
        });
    }

    /**
     * The cache counts the rows that it keeps, and not also the search that has found them.
     */
    @Test
    public void testFilterWhoseRowsAreKept() throws Exception
    {
        int rows = 4000;
        createRowsOfOneSSTable(rows);
        HeldBytes held = new HeldBytes();
        FilterCache.instance.setCapacity(64 << 20);
        try
        {
            onSegment("{\"title\": {\"$match\": {\"query\": \"shoe7 shoe8\", \"matchCriteria\": \"any\"}}}", held, (segment, conditions) -> {
                for (int use = 0; use < 3; use++)
                {
                    conditions.forEach(SegmentCondition::use);
                    try (SegmentFilter filter = new SegmentFilter(segment.reader, segment, conditions, new int[]{ 0, rows }, held))
                    {
                        int matching = 0;
                        for (int row = 0; row < rows; row++)
                            matching += filter.matches(row) ? 1 : 0;
                        assertThat(matching).isEqualTo(rows / 25);
                        if (FilterCache.instance.size() > 0)
                            assertThat(held.sum()).as("use " + use).isZero();
                    }
                }
            });
            assertThat(FilterCache.instance.size()).isOne();
        }
        finally
        {
            FilterCache.instance.setCapacity(0);
        }
    }

    /**
     * The number of rows that a list of values matches is known without a look at the values, once the cache has the rows.
     */
    @Test
    public void testEstimateOfKeptRows() throws Exception
    {
        int rows = 4000;
        createRowsOfOneSSTable(rows);
        FilterCache.instance.setCapacity(64 << 20);
        try
        {
            HeldBytes held = new HeldBytes();
            onSegment("{\"size\": {\"$in\": [1, 3, 7]}}", held, (segment, conditions) -> {
                int[] steps = new int[1];
                assertThat(ConditionEstimate.rows(segment.reader, segment, conditions.get(0), more -> steps[0] += more)).isPositive();
                assertThat(steps[0]).isPositive();
                for (int use = 0; use < 2; use++)
                {
                    conditions.forEach(SegmentCondition::use);
                    new SegmentFilter(segment.reader, segment, conditions, new int[]{ 0, rows }, held).close();
                }
                steps[0] = 0;
                assertThat(ConditionEstimate.rows(segment.reader, segment, conditions.get(0), more -> steps[0] += more)).isEqualTo(rows * 2 / 5);
                assertThat(steps[0]).isZero();
            });
        }
        finally
        {
            FilterCache.instance.setCapacity(0);
        }
    }

    /**
     * The cache is full of rows that were used often, so it refuses those of the filter, and the search counts them itself.
     */
    @Test
    public void testFilterWhoseRowsAreRefused() throws Exception
    {
        int rows = 4000;
        createRowsOfOneSSTable(rows);
        HeldBytes held = new HeldBytes();
        FilterCache cache = FilterCache.instance;
        cache.setCapacity(64 << 10);
        try
        {
            long segmentOfOthers = FilterCache.nextSegment();
            List<HashCode> others = IntStream.range(0, 72).mapToObj(Hashing.sha256()::hashInt).collect(Collectors.toList());
            for (int use = 0; use < 20; use++)
            {
                for (HashCode other : others)
                {
                    if (cache.get(segmentOfOthers, other) == null)
                        cache.put(segmentOfOthers, other, () -> 500);
                }
            }
            onSegment("{\"title\": {\"$match\": {\"query\": \"shoe7 shoe8\", \"matchCriteria\": \"any\"}}}", held, (segment, conditions) -> {
                int refused = 0;
                for (int use = 0; use < 10; use++)
                {
                    conditions.forEach(SegmentCondition::use);
                    long misses = cache.metrics().misses();
                    try (SegmentFilter filter = new SegmentFilter(segment.reader, segment, conditions, new int[]{ 0, rows }, held))
                    {
                        int matching = 0;
                        for (int row = 0; row < rows; row++)
                            matching += filter.matches(row) ? 1 : 0;
                        assertThat(matching).isEqualTo(rows / 25);
                        // none of the others had to leave for them
                        if (cache.metrics().misses() == misses || !others.stream().allMatch(other -> cache.has(segmentOfOthers, other)))
                            continue;
                        refused++;
                        assertThat(held.sum()).isPositive();
                    }
                }
                assertThat(refused).isPositive();
            });
        }
        finally
        {
            cache.setCapacity(0);
        }
    }

    /**
     * The memory for the filter ends once. The rows are collected if that is before the walk or in the middle of it, and the search is refused if they are being collected.
     */
    @Test
    public void testSortWhoseFilterStopsFitting() throws Exception
    {
        int rows = 4000;
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title'}");
        ColumnFamilyStore table = getCurrentColumnFamilyStore();
        List<Integer> byToken = new ArrayList<>();
        for (int i = 0; i < rows; i++)
            byToken.add(i);
        byToken.sort(Comparator.comparing(i -> key(table, i)));
        // the rows of the page are in several batches, and the filter needs the words of the title for the third one
        for (int row = 0; row < rows; row++)
        {
            int i = byToken.get(row);
            execute("INSERT INTO %s (id, doc) VALUES (?, ?)", "k" + i,
                    "{\"title\": \"red shoe" + i % 50 + "\", \"g\": 1, \"n\": " + row + ", \"box\": " + row % 2 + ", \"size\": " + row % 300 + '}');
        }
        flush();
        String filter = "{\"$or\": [{\"box\": 1}, {\"size\": 2, \"title\": {\"$match\": {\"query\": \"red shoe1\", \"matchCriteria\": \"any\"}}}]}";
        List<Integer> expected = new ArrayList<>();
        for (int row = 0; expected.size() < 12; row++)
        {
            if (row % 2 == 1 || row % 300 == 2)
                expected.add(row);
        }
        for (String sort : new String[]{ "\"g\": 1, \"n\": 1", "\"none\": 1, \"n\": 1", "\"n\": 1" })
        {
            String path = sort.substring(1, sort.indexOf('"', 1));
            int[] calls = new int[1];
            int[] givenUp = new int[1];
            // how many tests the walk makes, and whether it finds the page
            int[] ofWalk = new int[1];
            boolean[] isFound = new boolean[1];
            for (int failing = 0; failing <= calls[0]; failing++)
            {
                int last = failing;
                int[] tested = { -1 };
                SortedSearch[] running = new SortedSearch[1];
                calls[0] = 0;
                HeldBytes held = new HeldBytes()
                {
                    @Override
                    public void hold(Object segment, Object part, long bytes)
                    {
                        if (++calls[0] == last)
                        {
                            tested[0] = running[0] == null ? 0 : running[0].tested();
                            throw new FilterTooLargeException("over the limit");
                        }
                        super.hold(segment, part, bytes);
                    }
                };
                onSegment(filter, held, (segment, conditions) -> {
                    SortedFields fields = new SortedFields(JsonTableModel.byFields(sort), (input, row) -> null, held);
                    List<SortedSearch.Input> inputs = List.of(new SortedSearch.Input(segment.reader, segment, segment.token(0)));
                    SortedSearch search = running[0] = new SortedSearch(inputs, path, false, conditions, null, 12, held);
                    try
                    {
                        assertThat(search.search(fields)).as("%s, %s", sort, last).extracting(hit -> hit.row).isEqualTo(expected);
                        if (tested[0] > 0)
                            givenUp[0]++;
                    }
                    catch (FilterTooLargeException e)
                    {
                        assertThat(!isFound[0] && tested[0] == ofWalk[0]).as("%s, %s", sort, last).isTrue();
                    }
                    if (last == 0)
                    {
                        ofWalk[0] = search.tested();
                        isFound[0] = search.collected() == 0;
                    }
                });
                assertThat(held.sum()).isZero();
            }
            assertThat(givenUp[0]).as(sort).isPositive();
        }
    }

    @Test
    public void testRowTestsThatCantBeOpened() throws Exception
    {
        createRowsOfOneSSTable(100);
        int[] parts = new int[1];
        HeldBytes held = new HeldBytes()
        {
            @Override
            public void hold(Object segment, Object part, long bytes)
            {
                super.hold(segment, part, bytes);
                if (super.held.get(segment).size() == 2)
                {
                    parts[0]++;
                    throw new IllegalStateException("enough");
                }
            }
        };
        // the rows of a range with a few values are collected at once
        onSegment("{\"$and\": [{\"box\": {\"$gte\": 1}}, {\"size\": {\"$gte\": 2}}]}", held, (segment, conditions) ->
            assertThatThrownBy(() -> new RowTests(segment.reader, segment, conditions, new int[]{ 0, 100 }, held)).isInstanceOf(IllegalStateException.class));
        assertThat(parts[0]).isEqualTo(1);
        assertThat(held.sum()).isZero();
    }

    private static DecoratedKey key(ColumnFamilyStore table, int row)
    {
        return table.decorateKey(ByteBufferUtil.bytes("k" + row));
    }

    /**
     * @return {@code null} for a document that lacks the path of the sort
     */
    private static Integer price(int row, int rows)
    {
        return row % 3 == 0 ? null : row * 7919 % rows;
    }
}
