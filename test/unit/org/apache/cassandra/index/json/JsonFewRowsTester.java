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

package org.apache.cassandra.index.json;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.annotation.Nullable;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.matcher.JsonMatcher;
import org.apache.cassandra.index.json.matcher.MatchedDocument;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.OpOrder;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Searches for the start of a word or a word with errors beside a filter that keeps few rows, whatever the class of the
 * index. All words that match count then. An index that takes such a filter for a wide one searches for the best words only,
 * and rows with others are missing without a sign.
 */
public abstract class JsonFewRowsTester extends JsonCQLTester
{
    /** Up to which all words have to count: rows that a filter keeps, and versions of them. */
    private static final int MAX_ROWS = 1000;
    private static final int MAX_ENTRIES = 10_000;

    /** They change how ranges and patterns are looked up. */
    private static final String[] OPTIONS = { "", ", 'pattern_paths': 'name, code'" };
    /** The most places that the few rows have. */
    private static final int PLACES = 2000;
    /** Of the few rows. The other ones are below and above them. */
    private static final int MIDDLE = 50_000;
    private static final long DAY = 86_400_000L;
    private static final long FIRST_DAY = 1_700_000_000_000L;
    private static final int VALUES = 40;
    /** That a list in a filter can have. */
    private static final int MAX_VALUES = 1000;
    private static final int WORDS = 20;
    private static final int SHELVES = 200;
    /** Of the other rows, so many that a list of the longest length has few of them. */
    private static final int PARTS = 10_000;
    /** Of different kinds, that are shown for each table. */
    private static final int MAX_FAILURES = 5;

    /** How a table is written. */
    private static final class State
    {
        private final int sstables;
        /** The rows that filters look for. */
        private final int few;
        private final int others;
        /** Of these, about how many have the same tenant. */
        private final int ofLargeTenant;
        /** Of each of the few rows, over all sstables; 0 if they are in memory only. */
        private final int versions;
        /** Of each of them since the last flush. */
        private final int versionsInMemory;
        /** How many of a hundred writes give the place of a row to another key. */
        private final int moved;
        /** How many of a hundred of the few rows are deleted at the end. */
        private final int deleted;
        private final boolean areDeletionsFlushed;

        private State(int sstables, int few, int others, int ofLargeTenant, int versions, int versionsInMemory, int moved, int deleted, boolean areDeletionsFlushed)
        {
            this.sstables = sstables;
            this.few = few;
            this.others = others;
            this.ofLargeTenant = ofLargeTenant;
            this.versions = versions;
            this.versionsInMemory = versionsInMemory;
            this.moved = moved;
            this.deleted = deleted;
            this.areDeletionsFlushed = areDeletionsFlushed;
        }

        @Override
        public String toString()
        {
            return sstables + " sstables, " + few + " few rows, " + others + " others of which " + ofLargeTenant + " have the large tenant, " + versions + " versions and " + versionsInMemory + " in memory, " +
                   moved + "% moved, " + deleted + "% deleted" + (areDeletionsFlushed ? " and flushed" : "");
        }
    }

    /** In parts that take about the same time. */
    private static final State[][] STATES =
    {
        {
            new State(1, 1000, 12_000, 0, 1, 0, 0, 5, false),
            new State(1, 1000, 12_000, 0, 1, 0, 0, 60, false),
            new State(1, 900, 11_000, 0, 1, 20, 0, 0, false),
            new State(1, 1900, 6_000, 0, 1, 7, 0, 80, false),
            new State(3, 200, 24_000, 0, 2, 0, 0, 5, false),
            new State(5, 600, 6_000, 0, 0, 3, 5, 5, false),
            new State(5, 1000, 6_000, 0, 5, 1, 30, 10, true),
            new State(5, 400, 6_000, 0, 20, 5, 10, 0, false),
            new State(60, 100, 12_000, 9_000, 1, 1, 0, 0, false),
        },
        {
            new State(60, 400, 6_000, 0, 20, 1, 5, 20, false),
            new State(60, 120, 3_000, 0, 1, 0, 0, 0, false),
            new State(60, 100, 6_000, 3_000, 1, 0, 0, 0, false),
        },
        {
            // some 15 rows of the tenant in each sstable, which is so few that a search leaves the other conditions to the documents
            new State(200, 100, 5_000, 3_000, 1, 0, 0, 0, false),
        },
        {
            new State(100, 300, 4_000, 0, 15, 2, 20, 10, true),
            new State(100, 900, 3_000, 0, 2, 0, 0, 30, false),
            // thousands of different strings in each sstable
            new State(5, 100, 30_000, 2_000, 1, 0, 0, 0, false),
        }
    };

    private static final class Version
    {
        private final DecoratedKey key;
        private final String id;
        private final MatchedDocument document;
        private final String word;
        /** For the filter that is looked at. */
        private boolean isMatching;

        private Version(DecoratedKey key, String id, MatchedDocument document, String word)
        {
            this.key = key;
            this.id = id;
            this.document = document;
            this.word = word;
        }
    }

    private enum Pattern
    {
        PREFIX("\"query\": \"zor\", \"prefix\": true"),
        FUZZY("\"query\": \"zorz\", \"fuzzy\": {\"maxEdits\": 1}");

        private final String json;

        Pattern(String json)
        {
            this.json = json;
        }

        private boolean matches(String word)
        {
            // no word has the z at its end, so a longer one has two edits
            return word.startsWith("zor") && (this == PREFIX || word.length() == 4);
        }
    }

    private static final WithProperties properties = new WithProperties();

    private Random random;
    private String index;
    private AbstractJsonIndex json;
    private State state;
    private int few;

    private final List<Version> all = new ArrayList<>();
    /** What each sstable has, by id. */
    private final List<Map<String, Version>> sstables = new ArrayList<>();
    /** The versions since the last flush, those that were replaced as well. */
    private final List<Version> inMemory = new ArrayList<>();
    private final Map<String, Version> memtable = new HashMap<>();
    private final Map<String, Version> live = new HashMap<>();

    /** Of a flush that waits, {@code null} if there is none. */
    private OpOrder.Group heldFlush;
    private Future<?> flush;

    private int searches;
    private int searchesOfFewRows;
    /** Those that have more entries than rows may be kept. */
    private int searchesOfManyVersions;
    private int failedSearches;
    private final List<String> failures = new ArrayList<>();
    /** Of the failures of a table that are shown: the filters without their values. */
    private final Set<String> kindsOfFailures = new HashSet<>();

    /** @return the class of the index, as after {@code USING} */
    protected abstract String indexClass();

    /** To run others than the usual seeds. */
    protected long firstSeed()
    {
        return 1;
    }

    /** @return how many filters are tried for each table */
    protected int filters()
    {
        return 10;
    }

    /** @return which of the tables are tried, from 1 to 4, as all of them take too long for one class */
    protected abstract int tables();

    @BeforeClass
    public static void setUpClass()
    {
        // Skip fsync because this suite flushes hundreds of times.
        properties.set(CassandraRelevantProperties.TEST_CASSANDRA_SKIP_SYNC, true)
                  .set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0)
                  .set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "1GiB");
        JsonCQLTester.setUpClass();
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    private void createTableWithIndex(String options)
    {
        createTable("CREATE TABLE %s " + JsonTableModel.COLUMNS);
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + indexClass() + "' WITH OPTIONS = {'text_paths': 'title', 'index_analyzer': 'whitespace'" + options + '}');
        json = (AbstractJsonIndex) getCurrentColumnFamilyStore().indexManager.getIndexByName(index);
        all.clear();
        sstables.clear();
        inMemory.clear();
        memtable.clear();
        live.clear();
    }

    private static String list(IntStream values, String before, String after)
    {
        return values.mapToObj(value -> before + value + after).collect(Collectors.joining(", ", "[", "]"));
    }

    private static String date(long day)
    {
        return "{\"$date\": " + (FIRST_DAY + DAY * day) + '}';
    }

    private static String name(String start, int rank)
    {
        return String.format("%s%05d", start, rank);
    }

    /**
     * @param rank the place of the row among the few ones, which decides on all of its values, or -1 for one of the others
     */
    private String document(int rank, String word)
    {
        String text;
        if (rank >= 0)
        {
            text = "\"tenant\": \"" + tenant(rank) + "\", \"kind\": \"k" + rank / 10 + "\", \"low\": " + rank + ", \"middle\": " + (MIDDLE + rank) +
                   ", \"day\": " + date(rank) + ", \"name\": \"" + name("z", rank) + "\", \"code\": \"" + name("a", rank) + "xyz\", \"status\": \"s" + rank % 3 + '"' +
                   (rank % 3 == 0 ? "" : ", \"labels\": [\"l" + rank % 7 + "\", \"l" + rank % 5 + "\"]") +
                   ", \"groups\": " + list(IntStream.range(0, VALUES / 2).map(i -> (rank + 2 * i) % VALUES), "\"g", "\"") +
                   ", \"numbers\": " + list(IntStream.range(0, VALUES / 2).map(i -> (rank + 2 * i) % VALUES), "", "") + ", \"mixed\": " + mixed(rank) +
                   ", \"left\": " + (rank % 2 == 0 || rank < 100) + ", \"right\": " + (rank % 2 == 1 || rank < 100) + (rank < 300 ? ", \"flag\": 1, \"only\": " + rank : "") +
                   ", \"place\": " + place(rank);
        }
        else
        {
            int other = random.nextInt(MIDDLE - PLACES);
            text = "\"tenant\": \"" + (random.nextInt(state.others) < state.ofLargeTenant ? "large" : "big") + "\", \"shelf\": \"s" + random.nextInt(SHELVES) +
                   "\", \"part\": \"p" + random.nextInt(PARTS) + "\", \"item\": " + random.nextInt(items()) + ", \"kind\": \"other\", \"low\": " + (PLACES + other) + ", \"middle\": " + (other + (other % 2 == 0 ? 0 : MIDDLE + PLACES)) +
                   ", \"day\": " + date(PLACES + other) + ", \"name\": \"" + name("a", other) + "\", \"code\": \"" + (other % 3 == 0 ? name("b", other) + "xyzw" : name("a", other) + "zyxw") +
                   "\"" + (other % 2 == 0 ? "" : ", \"labels\": [\"x" + other % 5 + "\", \"x" + other % 3 + "\"]") + ", \"status\": \"usual\", \"groups\": [\"h" + other % 50 +
                   "\"], \"numbers\": [" + (100 + other % 50) + "], \"mixed\": \"other\", \"left\": " + (other % 2 == 0) + ", \"right\": " + (other % 2 == 1) + ", \"common\": true" +
                   // at the same latitudes as the few
                   ", \"place\": {\"lat\": " + latitude(other % PLACES) + ", \"lon\": -20}";
        }
        return "{\"title\": \"red " + word + "\", \"half\": " + random.nextInt(2) + ", " + text + '}';
    }

    private static double latitude(int rank)
    {
        return rank * 90.0 / PLACES;
    }

    /**
     * @return a point in one of its forms, or an array of points
     */
    private static String place(int rank)
    {
        String pair = "{\"lat\": " + latitude(rank) + ", \"lon\": 20}";
        if (rank % 4 == 0)
            return "{\"type\": \"Point\", \"coordinates\": [20, " + latitude(rank) + "]}";
        return rank % 20 == 1 ? "[" + pair + ", {\"lat\": 95, \"lon\": 20}]" : pair;
    }

    /**
     * @return values of several types, each of ten rows
     */
    private static String mixed(int rank)
    {
        int ten = rank / 10;
        switch (ten % 5)
        {
            case 0:
                return Integer.toString(ten);
            case 1:
                return "{\"a\": " + ten + '}';
            case 2:
                return "[" + ten + ", {\"b\": 1}]";
            case 3:
                return "\"m" + ten + '"';
            default:
                return ten % 2 == 0 ? "null" : date(ten);
        }
    }

    private static String tenant(int rank)
    {
        return rank < 5 ? "t0" : rank < 100 ? "t1" : rank < 500 ? "t2" : "t3";
    }

    private void write(String id, int rank)
    {
        // one in twelve has no word that is searched for
        String word = random.nextInt(12) == 0 ? "blue" : "zor" + (char) ('a' + random.nextInt(WORDS)) + (random.nextInt(4) == 0 ? "x" : "") + (random.nextInt(8) == 0 ? "y" : "");
        String document = document(rank, word);
        execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, document);
        JsonValue.ObjectValue root = parse(document);
        Version version = new Version(currentTableMetadata().partitioner.decorateKey(ByteBufferUtil.bytes(id)), id, new MatchedDocument(root, json.textPaths()), word);
        all.add(version);
        inMemory.add(version);
        memtable.put(id, version);
        live.put(id, version);
    }

    private static JsonValue.ObjectValue parse(String document)
    {
        try
        {
            return DocumentParser.parse(ByteBufferUtil.bytes(document), 100, DocumentParser.UNLIMITED_VALUES).root();
        }
        catch (Exception e)
        {
            throw new AssertionError(document, e);
        }
    }

    private void delete(String id)
    {
        execute("DELETE FROM %s WHERE id = ?", id);
        memtable.remove(id);
        live.remove(id);
    }

    private void flushTable()
    {
        flush();
        sstables.add(new HashMap<>(memtable));
        inMemory.clear();
        memtable.clear();
    }

    /**
     * @return the ids of the few rows by their place
     */
    private String[] createRows(State state, String options)
    {
        createTableWithIndex(options);
        this.state = state;
        few = state.few;
        // the rank of a row for each write, -1 for the others
        List<Integer> writes = new ArrayList<>();
        for (int version = 0; version < Math.max(1, state.versions); version++)
        {
            List<Integer> ranks = IntStream.range(0, state.versions == 0 ? 0 : few).boxed().collect(Collectors.toList());
            for (int i = version; i < state.others; i += Math.max(1, state.versions))
                ranks.add(-1);
            Collections.shuffle(ranks, random);
            writes.addAll(ranks);
        }

        String[] keys = new String[few];
        int written = 0;
        for (int i = 0; i < state.sstables; i++)
        {
            int end = (int) ((long) writes.size() * (i + 1) / state.sstables);
            for (; written < end; written++)
                write(keys, writes.get(written), written, state.moved);
            if (i == state.sstables - 1 && state.areDeletionsFlushed)
                deleteRows(keys, state.deleted);
            flushTable();
        }
        boolean hasTwoMemtables = state.versionsInMemory > 1 && random.nextBoolean();
        for (int version = 0; version < state.versionsInMemory; version++)
        {
            if (hasTwoMemtables && version == state.versionsInMemory / 2)
                startFlush();
            for (int rank = 0; rank < few; rank++)
                write(keys, rank, written++, state.moved);
        }
        // others are in memory as well
        for (int i = 0; i < state.others / 20; i++)
            write(keys, -1, written++, 0);
        if (!state.areDeletionsFlushed)
            deleteRows(keys, state.deleted);
        return keys;
    }

    private void write(String[] keys, int rank, int number, int moved)
    {
        if (rank < 0)
        {
            write("other" + number, -1);
            return;
        }
        if (keys[rank] == null)
        {
            keys[rank] = "key" + number;
        }
        else if (random.nextInt(100) < moved)
        {
            // the old row doesn't match any more
            if (random.nextBoolean())
                delete(keys[rank]);
            else
                write(keys[rank], -1);
            keys[rank] = "key" + number;
        }
        write(keys[rank], rank);
    }

    /**
     * The memtable stays until {@link #endFlush}, beside the next one.
     */
    private void startFlush()
    {
        heldFlush = Keyspace.writeOrder.start();
        flush = getCurrentColumnFamilyStore().forceFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
    }

    private void endFlush()
    {
        if (heldFlush == null)
            return;
        heldFlush.close();
        heldFlush = null;
        FBUtilities.waitOnFuture(flush);
    }

    @After
    public void endHeldFlush()
    {
        endFlush();
    }

    private void deleteRows(String[] keys, int percent)
    {
        for (String key : keys)
        {
            if (random.nextInt(100) < percent)
                delete(key);
        }
    }

    /**
     * @return the first of so many of the few rows, and the end
     */
    private int[] part()
    {
        int size = Math.min(few, new int[]{ 1, 3, 20, 100, 400, MAX_ROWS }[random.nextInt(6)]);
        int first = random.nextInt(3) == 0 ? 0 : random.nextInt(few - size + 1);
        return new int[]{ first, first + size };
    }

    private String range(String path, String first, String end)
    {
        return "{\"" + path + "\": {\"$gte\": " + first + ", \"$lt\": " + end + "}}";
    }

    private static String quote(String text)
    {
        return '"' + text + '"';
    }

    /**
     * @return a filter of one kind that keeps some of the few rows
     */
    private String condition()
    {
        int[] part = part();
        int first = part[0];
        int end = part[1];
        switch (random.nextInt(31))
        {
            case 30:
                return "{\"place\": {\"$geoWithin\": {\"box\": {\"southwest\": {\"lat\": " + latitude(first) + ", \"lon\": 19}, \"northeast\": {\"lat\": " +
                       Math.min(90, latitude(end)) + ", \"lon\": 21}}}}}";
            case 0:
                return "{\"low\": " + first + '}';
            case 1:
                return "{\"kind\": \"k" + first / 10 + "\"}";
            case 2:
            case 3:
                return "{\"tenant\": \"" + tenant(random.nextInt(few)) + "\"}";
            case 4:
                return "{\"kind\": {\"$in\": " + list(IntStream.rangeClosed(first / 10, (end - 1) / 10), "\"k", "\"") + "}}";
            case 5:
                return "{\"low\": {\"$in\": " + list(IntStream.range(first, end), "", "") + "}}";
            case 6:
                return "{\"groups\": {\"$in\": " + list(IntStream.range(0, 1 + random.nextInt(VALUES)), "\"g", "\"") + "}}";
            case 7:
                return "{\"numbers\": {\"$in\": " + list(IntStream.range(0, 1 + random.nextInt(VALUES)), "", "") + "}}";
            case 8:
                return "{\"low\": {\"$lt\": " + end + "}}";
            case 9:
                return range("low", Integer.toString(first), Integer.toString(end));
            case 10:
                return range("middle", Integer.toString(MIDDLE + first), Integer.toString(MIDDLE + end));
            case 11:
                return random.nextBoolean() ? range("day", date(first), date(end)) : "{\"day\": {\"$lte\": " + date(end - 1) + "}}";
            case 12:
                return range("name", quote(name("z", first)), quote(name("z", end)));
            case 13:
                return "{\"name\": {\"$gte\": " + quote(name("z", first)) + "}}";
            case 14:
                return "{\"status\": {\"$ne\": \"usual\"}}";
            case 15:
                return "{\"status\": {\"$nin\": [\"usual\", \"s" + random.nextInt(4) + "\"]}}";
            case 16:
                return "{\"$not\": {\"low\": {\"$gte\": " + end + "}}}";
            case 17:
                return random.nextBoolean() ? "{\"flag\": {\"$exists\": true}}" : "{\"common\": {\"$exists\": false}}";
            case 18:
                return "{\"name\": {\"$like\": \"" + name("z", first).substring(0, 3 + random.nextInt(4)) + "%\"}}";
            case 19:
                return "{\"mixed\": {\"$in\": " + IntStream.rangeClosed(first / 10, (end - 1) / 10).mapToObj(ten -> mixed(10 * ten)).distinct().collect(Collectors.joining(", ", "[", "]")) + "}}";
            case 20:
                return "{\"left\": true, \"right\": true}";
            case 26:
                return "{\"code\": {\"$like\": \"" + new String[]{ "%xyz", "a%xyz%", "%1xyz", "a%2%yz" }[random.nextInt(4)] + "\"}}";
            case 27:
                return "{\"tenant\": \"" + tenant(random.nextInt(few)) + "\", \"labels\": {\"$nin\": [\"l" + random.nextInt(7) + "\", \"l" + random.nextInt(5) + "\", \"x1\"]}}";
            case 28:
                return someIds();
            case 21:
                // a path that no other row has
                return random.nextBoolean() ? range("only", Integer.toString(first), Integer.toString(end)) : "{\"only\": {\"$gte\": " + first % 300 + "}}";
            case 22:
                return "{\"groups\": {\"$nin\": " + list(IntStream.range(0, 50), "\"h", "\"") + "}}";
            case 23:
                return "{\"$not\": {\"numbers\": {\"$in\": " + list(IntStream.concat(IntStream.range(100, 150), IntStream.range(0, random.nextInt(3))), "", "") + "}}}";
            case 24:
                return sameRows();
            default:
                return "{\"name\": {\"$like\": \"%z%" + first % 10 + "\"}}";
        }
    }

    /**
     * @return a condition on the keys of some rows, few and others
     */
    private String someIds()
    {
        List<String> ids = new ArrayList<>(live.keySet());
        Collections.shuffle(ids, random);
        return "{\"_id\": {\"$in\": " + ids.subList(0, Math.min(ids.size(), 1 + random.nextInt(500))).stream().map(JsonFewRowsTester::quote).collect(Collectors.joining(", ", "[", "]")) + "}}";
    }

    /**
     * @return a group whose members keep the same rows, those of a tenant, or most of them if they are too many for a list
     */
    private String sameRows()
    {
        String tenant = tenant(random.nextInt(few));
        int[] ranks = IntStream.range(0, few).filter(rank -> tenant(rank).equals(tenant)).toArray();
        int first = ranks[0];
        int end = first + ranks.length;
        List<String> members = new ArrayList<>(List.of("{\"tenant\": \"" + tenant + "\"}", range("low", Integer.toString(first), Integer.toString(end)),
                                                       "{\"low\": {\"$in\": " + list(IntStream.range(first, Math.min(end, first + MAX_VALUES)), "", "") + "}}",
                                                       range("name", quote(name("z", first)), quote(name("z", end)))));
        Collections.shuffle(members, random);
        return "{\"$or\": [" + String.join(", ", members.subList(0, 2 + random.nextInt(3))) + "]}";
    }

    /**
     * @return one that keeps many rows, and few together with others
     */
    private String wideCondition()
    {
        int[] part = part();
        switch (random.nextInt(10))
        {
            case 8:
                return "{\"labels\": {\"$nin\": [\"l" + random.nextInt(7) + "\", \"x" + random.nextInt(5) + "\"]}}";
            case 9:
                return "{\"code\": {\"$like\": \"%xyz%\"}}";
            case 6:
                return "{\"groups\": {\"$nin\": [\"g" + random.nextInt(VALUES) + "\", \"h1\"]}}";
            case 7:
                return "{\"$not\": {\"numbers\": " + random.nextInt(VALUES) + "}}";
            case 0:
                return "{\"half\": " + random.nextInt(2) + '}';
            case 1:
                return "{\"middle\": {\"$gte\": " + (MIDDLE + part[0]) + "}}";
            case 2:
                return "{\"middle\": {\"$lt\": " + (MIDDLE + part[1]) + "}}";
            case 3:
                return "{\"tenant\": {\"$ne\": \"t1\"}}";
            case 4:
                return "{\"low\": {\"$gte\": " + part[0] + "}}";
            default:
                return "{\"flag\": {\"$exists\": false}}";
        }
    }

    /**
     * @return how many different items the other rows have, each some two rows of the large tenant
     */
    private int items()
    {
        return Math.max(1000, state.ofLargeTenant * 6 / 10);
    }

    private String someItems()
    {
        int first = random.nextInt(items() - 500);
        switch (random.nextInt(7))
        {
            case 4:
                return "{\"name\": {\"$like\": \"%" + random.nextInt(10) + "\"}}";
            case 5:
                return "{\"name\": {\"$like\": \"a" + (random.nextBoolean() ? "0" : "1") + random.nextInt(10) + "%\"}}";
            case 6:
                return someIds();
            case 0:
                return "{\"shelf\": {\"$in\": " + list(IntStream.range(0, 17).map(i -> (first + 3 * i) % SHELVES), "\"s", "\"") + "}}";
            case 1:
            case 2:
                return "{\"item\": {\"$in\": " + list(IntStream.range(first, first + (random.nextBoolean() ? 100 : 500)), "", "") + "}}";
            default:
                return range("item", Integer.toString(first), Integer.toString(first + 50 + random.nextInt(400)));
        }
    }

    /**
     * With many sstables it takes less to read all rows of the tenant than to look up all of these strings.
     */
    private String longListOfLargeTenant()
    {
        int first = random.nextInt(PARTS - MAX_VALUES);
        return "{\"$and\": [{\"tenant\": \"large\"}, {\"part\": {\"$in\": " + list(IntStream.range(first, first + MAX_VALUES - 100), "\"p", "\"") + "}}]}";
    }

    /**
     * @return a filter with a tenant of many rows of which the other condition keeps few
     */
    private String filterOfLargeTenant()
    {
        String condition;
        switch (random.nextInt(4))
        {
            case 0:
                condition = "{\"shelf\": \"s" + random.nextInt(SHELVES) + "\"}";
                break;
            case 1:
                condition = "{\"$or\": [" + someItems() + ", {\"shelf\": \"s" + random.nextInt(SHELVES) + "\"}]}";
                break;
            default:
                condition = someItems();
        }
        return "{\"$and\": [{\"tenant\": \"large\"}, " + condition + "]}";
    }

    /**
     * @param depth of groups within a group
     */
    private String filter(int depth)
    {
        if (depth == 0)
            return condition();
        switch (random.nextInt(12))
        {
            case 11:
                return "{\"$or\": [{\"$and\": [" + condition() + ", {\"title\": {\"$match\": {" + Pattern.values()[random.nextInt(2)].json + "}}}]}, " + condition() + "]}";
            case 10:
                // from 17 values on, and again from 64, an index can leave them to the documents
                int values = random.nextBoolean() ? 17 + random.nextInt(20) : Math.min(few, 64 + random.nextInt(400));
                int from = random.nextInt(few - values + 1);
                return "{\"$and\": [" + (random.nextBoolean() ? wideCondition() : condition()) + ", {\"low\": {\"$in\": " + list(IntStream.range(from, from + values), "", "") + "}}]}";
            case 0:
                return "{\"$or\": [" + filter(depth - 1) + ", " + condition() + "]}";
            case 1:
                return "{\"$and\": [" + filter(depth - 1) + ", " + condition() + "]}";
            case 2:
                return "{\"$and\": [" + wideCondition() + ", " + condition() + "]}";
            case 3:
                return "{\"$and\": [{\"middle\": {\"$gte\": " + MIDDLE + "}}, {\"middle\": {\"$lt\": " + (MIDDLE + part()[1]) + "}}, " + wideCondition() + "]}";
            case 4:
            case 5:
                return "{\"$and\": [{\"tenant\": \"" + tenant(random.nextInt(few)) + "\"}, " + condition() + "]}";
            default:
                return condition();
        }
    }

    private Set<String> select(String expression, @Nullable Version from, int pageSize)
    {
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : searchRows("SELECT id FROM %s WHERE expr(" + index + ", '" + expression.replace("%", "%%") + "')" + (from == null ? "" : " AND token(id) > token('" + from.id + "')") + " LIMIT " + MAX_ROWS, pageSize))
            ids.add(row.getString("id"));
        Set<String> different = new HashSet<>(ids);
        assertThat(different).as(expression).hasSize(ids.size());
        return different;
    }

    /**
     * @param matched the words of a condition of the filter itself, {@code null} without one
     */
    private void check(String where, String filter, Pattern searched, Pattern matched)
    {
        String withWords = matched == null ? filter : "{\"$and\": [" + filter + ", {\"title\": {\"$match\": {" + matched.json + "}}}]}";
        String expression = "{\"filter\": " + withWords +
                            (searched == null ? "" : ", \"sort\": {\"$search\": {" + searched.json + ", \"path\": \"title\", \"maxExpansions\": 2}}") + '}';
        // a part of the ring
        Version from = random.nextInt(8) == 0 && !live.isEmpty() ? all.get(random.nextInt(all.size())) : null;
        // the first search comes right after the last write, which can be in no segment yet
        Set<String> foundAtOnce = select(expression, from, MAX_ROWS);

        JsonExpression scan = json.customExpressionFor(currentTableMetadata(), ByteBufferUtil.bytes("{\"filter\": " + filter + '}'));
        JsonMatcher matcher = new JsonMatcher(scan.conditions(), json.textPaths());
        for (Version version : all)
            version.isMatching = (from == null || version.key.getToken().compareTo(from.key.getToken()) > 0) && (matched == null || matched.matches(version.word))
                                 && matcher.matchesParsed(version.key.getKey(), version.document);
        int rows = 0;
        Set<String> expected = new HashSet<>();
        for (Version version : live.values())
        {
            rows += version.isMatching ? 1 : 0;
            if (version.isMatching && (searched == null || searched.matches(version.word)))
                expected.add(version.id);
        }
        int entries = 0;
        for (Map<String, Version> sstable : sstables)
        {
            for (Version version : sstable.values())
                entries += version.isMatching ? 1 : 0;
        }
        Set<String> keys = new HashSet<>();
        for (Version version : inMemory)
        {
            if (version.isMatching)
                keys.add(version.id);
        }
        entries += keys.size();

        boolean areFew = rows <= MAX_ROWS && entries <= MAX_ENTRIES;
        searches++;
        searchesOfFewRows += areFew ? 1 : 0;
        searchesOfManyVersions += areFew && entries > MAX_ROWS ? 1 : 0;
        for (int pageSize : new int[]{ MAX_ROWS, Math.max(7, rows / (2 + random.nextInt(3))) })
        {
            Set<String> found = pageSize == MAX_ROWS ? foundAtOnce : select(expression, from, pageSize);
            boolean isComplete = found.size() == Math.min(MAX_ROWS, expected.size());
            if (isComplete && expected.containsAll(found))
                continue;
            failedSearches++;
            String kind = searched + " " + matched + ' ' + filter.replaceAll("\\[[^\\[\\]{}]*]", "[]").replaceAll("[0-9]+", "0");
            if (kindsOfFailures.size() < MAX_FAILURES && kindsOfFailures.add(kind))
            {
                String failure = String.format("%s: %s rows found of %s, the filter keeps %s with %s entries of which %s are in memory, pages of %s%s: %s",
                                           where, found.size(), expected.size(), rows, entries, keys.size(), pageSize, from == null ? "" : " after " + from.id, expression);
                failures.add(failure);
                // the class can be ended before all tables have been tried
                logger.error("Rows are missing or wrong, {}", failure);
            }
            return;
        }
    }

    private void checkFilters(String where)
    {
        for (int i = 0; i < filters(); i++)
        {
            String filter = state.ofLargeTenant == 0 || i % 3 == 0 ? filter(2) : i == 1 ? longListOfLargeTenant() : filterOfLargeTenant();
            for (Pattern searched : Pattern.values())
                check(where, filter, searched, null);
            Pattern matched = Pattern.values()[random.nextInt(2)];
            check(where, filter, random.nextBoolean() ? null : Pattern.values()[random.nextInt(2)], matched);
        }
    }

    @Test
    public void testAllWordsOfFewRows()
    {
        State[] states = STATES[tables() - 1];
        for (int i = 0; i < states.length; i++)
        {
            long seed = firstSeed() + 100 * tables() + i;
            random = new Random(seed);
            // the first numbers of small seeds are nearly the same, so they would choose the same options
            String options = OPTIONS[(tables() + i) % OPTIONS.length];
            String where = "seed " + seed + ", " + states[i] + options;
            long start = System.nanoTime();
            createRows(states[i], options);
            long written = System.nanoTime();
            kindsOfFailures.clear();
            checkFilters(where + (heldFlush == null ? "" : ", in two memtables"));
            endFlush();
            logger.info("{}: {} ms to write, {} to search; {} searches until now, {} of few rows, {} of these with more versions", where, (written - start) / 1_000_000,
                        (System.nanoTime() - written) / 1_000_000, searches, searchesOfFewRows, searchesOfManyVersions);
        }
        assertThat(failures).as("%s of %s searches failed, some of each table", failedSearches, searches).isEmpty();
        // most have to be of the kind that this is about
        assertThat(searchesOfFewRows).isGreaterThan(searches / 2);
        // the third table has one version of each row
        assertThat(tables() == 3 || searchesOfManyVersions > 0).isTrue();
    }

    /**
     * More rows than a filter may keep, of which some are written without what it asks for right before each search.
     */
    @Test
    public void testRowsThatHaveJustLeftTheFilter()
    {
        Assume.assumeTrue(tables() == 1);
        int leaving = 150;
        for (int sstables : new int[]{ 1, 60 })
        {
            long seed = firstSeed() + 100 + sstables;
            random = new Random(seed);
            State state = new State(sstables, MAX_ROWS + 100, 6_000, 0, 1, 0, 0, 0, false);
            String[] keys = createRows(state, "");
            kindsOfFailures.clear();
            for (String filter : new String[]{ "{\"low\": {\"$lt\": " + few + "}}", "{\"status\": {\"$ne\": \"usual\"}}", "{\"common\": {\"$exists\": false}}",
                                               range("name", quote(name("z", 0)), quote(name("z", few))) })
            {
                for (Pattern searched : Pattern.values())
                {
                    int first = random.nextInt(few - leaving);
                    for (int rank = first; rank < first + leaving; rank++)
                        write(keys[rank], -1);
                    check("seed " + seed + ", " + state + ", " + leaving + " have just left", filter, searched, null);
                    for (int rank = first; rank < first + leaving; rank++)
                        write(keys[rank], rank);
                }
            }
        }
        assertThat(failures).as("%s of %s searches failed, some of each table", failedSearches, searches).isEmpty();
        assertThat(searchesOfFewRows).isEqualTo(searches);
    }
}
